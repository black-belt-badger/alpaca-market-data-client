{-# LANGUAGE OverloadedStrings #-}

-- | Internal per-account scheduler. The public API never exposes a clock
-- override or a way to send an arbitrary request.
module Alpaca.Client.History.Pacing
  ( HistoryBudget, makeBudget, Clock (..), systemClock
  , readRateLimit, Observe, paced
  ) where

import Control.Concurrent (MVar, newMVar, putMVar, takeMVar, threadDelay)
import Control.Exception (finally, mask, mask_, onException)
import Control.Monad (unless)
import qualified Data.ByteString.Char8 as BS
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.Maybe (mapMaybe)
import Data.Sequence (Seq, ViewR (..))
import qualified Data.Sequence as Seq
import Data.Time (defaultTimeLocale, parseTimeM)
import Data.Time.Clock.POSIX (getPOSIXTime, utcTimeToPOSIXSeconds)
import GHC.Clock (getMonotonicTimeNSec)
import Network.HTTP.Types (HeaderName, ResponseHeaders)

import Alpaca.Client.History.Types (RateLimit (..))

-- Prefer the tighter value if a field occurs more than once.
readRateLimit :: ResponseHeaders -> RateLimit
readRateLimit headers = RateLimit
  (choose minimum (numbers "X-RateLimit-Limit" headers))
  (choose minimum (numbers "X-RateLimit-Remaining" headers))
  (choose maximum (numbers "X-RateLimit-Reset" headers))

choose :: ([Integer] -> Integer) -> [Integer] -> Maybe Integer
choose _ [] = Nothing
choose select xs = Just (select xs)

numbers :: HeaderName -> ResponseHeaders -> [Integer]
numbers name = mapMaybe decimal . values name

values :: HeaderName -> ResponseHeaders -> [BS.ByteString]
values name headers = [trim v | (k, v) <- headers, k == name]
  where
    trim = BS.dropWhileEnd space . BS.dropWhile space
    space c = c == ' ' || c == '\t'

decimal :: BS.ByteString -> Maybe Integer
decimal raw
  | BS.length raw <= 20 && BS.all (\c -> c >= '0' && c <= '9') raw =
      fst <$> BS.readInteger raw
  | otherwise = Nothing

-- Only sample civil time when translating a response into a monotonic wait.
data Clock = Clock
  { monotonicNanos :: IO Integer
  , unixSeconds :: IO Integer
  , sleepNanos :: Integer -> IO ()
  }

second, minute :: Integer
second = 1000000000
minute = 60 * second

systemClock :: Clock
systemClock = Clock (toInteger <$> getMonotonicTimeNSec) (floor <$> getPOSIXTime)
  (\ns -> threadDelay (fromInteger ((min minute ns + 999) `div` 1000)))

-- | Share one budget across all history readers using the same account.
data HistoryBudget = HistoryBudget Clock (MVar Schedule)

data Schedule = Schedule
  { perMinute :: !Int
  , recent :: !(Seq Integer)
  , allowance :: !(Maybe Allowance)
  }

data Allowance = Allowance !Integer !Integer -- remaining, monotonic expiry

makeBudget :: Clock -> Int -> IO HistoryBudget
makeBudget clock rpm = HistoryBudget clock <$> newMVar (Schedule rpm Seq.empty Nothing)

type Observe = Int -> ResponseHeaders -> IO ()

-- Hold admission until final headers, so even the very next caller sees
-- feedback. Body reads can overlap. Timestamp at handoff, conservatively
-- accounting for time spent connecting before the actual GET went out.
paced :: HistoryBudget -> (Observe -> IO a) -> IO a
paced (HistoryBudget clock gate) send = mask $ \restore -> do
  released <- newIORef False
  previous <- takeMVar gate
  ready <- restore (waitForTurn clock previous) `onException` putMVar gate previous
  let release feedback = mask_ $ do
        done <- readIORef released
        unless done $ do
          now <- monotonicNanos clock
          let charged = charge now ready
          next <- case feedback of
            Nothing -> pure charged
            Just (status, headers) -> do
              wall <- unixSeconds clock
              pure (observe now wall status headers charged)
          putMVar gate $! next
          writeIORef released True
  -- A failed or cancelled attempt still costs a slot. Cancellation while
  -- waiting above restores the previous schedule unchanged.
  restore (send (\status headers -> release (Just (status, headers))))
    `finally` release Nothing

waitForTurn :: Clock -> Schedule -> IO Schedule
waitForTurn clock schedule = do
  now <- monotonicNanos clock
  let times = Seq.dropWhileL (<= now - minute) (recent schedule)
      rpm = perMinute schedule
      -- Round up, and check the whole rolling minute as well. Earlier
      -- requests might have started under a higher limit.
      gap = (minute + toInteger rpm - 1) `div` toInteger rpm
      spaced = case Seq.viewr times of
        EmptyR -> now
        _ :> lastTime -> lastTime + gap
      rolling = case Seq.lookup (Seq.length times - rpm) times of
        Just prior -> prior + minute
        Nothing -> now
      available = case allowance schedule of
        Just (Allowance 0 end) -> end
        _ -> now
      delay = maximum [spaced, rolling, available] - now
  if delay > 0
    then sleepNanos clock delay >> waitForTurn clock schedule
    else pure schedule {recent = times}

charge :: Integer -> Schedule -> Schedule
charge now schedule = schedule
  { recent = recent schedule Seq.|> now
  , allowance = case allowance schedule of
      Just (Allowance n end) | now < end -> Just (Allowance (n - 1) end)
      _ -> Nothing
  }

observe :: Integer -> Integer -> Int -> ResponseHeaders -> Schedule -> Schedule
observe now wall status headers schedule = schedule
  { perMinute = fromInteger (foldr min (toInteger (perMinute schedule)) positiveLimits)
  , allowance = case remaining of
      Nothing -> case (allowance schedule, reset) of
        (Just (Allowance n expiry), Just seconds) ->
          Just (Allowance n (max expiry (now + seconds * second)))
        _ -> allowance schedule
      Just n -> Just $ case allowance schedule of
        Nothing -> Allowance n end
        Just (Allowance old expiry) -> Allowance (min old n) (max expiry end)
  }
  where
    quota = readRateLimit headers
    -- A temporary zero allowance must not hide a lower positive ceiling.
    positiveLimits = filter (> 0) (numbers "X-RateLimit-Limit" headers)
    remaining
      | status == 429 || requestsPerMinute quota == Just 0 || retry > 0 = Just 0
      | otherwise = requestsRemaining quota
    -- Server Date and Reset use the same clock, even on a skewed host.
    -- Filter before choosing the longest delay so that a bogus duplicate
    -- cannot override a usable deadline.
    origins = case mapMaybe httpDate (values "Date" headers) of
      [] -> [wall]
      dates -> dates
    usable n = n > 0 && n <= 86400
    delays epoch = filter usable (map (epoch -) origins)
    reset = choose maximum (concatMap delays (numbers "X-RateLimit-Reset" headers))
    retry
      | status == 429 || status == 503 =
          maximum (0 : concatMap retrySeconds (values "Retry-After" headers))
      | otherwise = 0
    retrySeconds raw = case decimal raw of
      Just seconds -> [seconds | usable seconds]
      Nothing -> maybe [] delays (httpDate raw)
    end = now + max (maybe 60 id reset) retry * second

httpDate :: BS.ByteString -> Maybe Integer
httpDate raw | BS.length raw /= 29 = Nothing
httpDate raw = do
  utc <- parseTimeM False defaultTimeLocale "%a, %d %b %Y %H:%M:%S GMT" (BS.unpack raw)
  pure (floor (utcTimeToPOSIXSeconds utc))
