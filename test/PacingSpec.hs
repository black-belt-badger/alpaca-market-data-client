{-# LANGUAGE OverloadedStrings #-}

module PacingSpec (spec) where

import Control.Concurrent (newEmptyMVar, putMVar, takeMVar)
import Control.Concurrent.Async (cancel, mapConcurrently, wait, withAsync)
import Control.Monad (forM_, replicateM, when)
import Data.IORef (atomicModifyIORef', modifyIORef', newIORef, readIORef, writeIORef)
import Data.List (sort)
import Network.HTTP.Types (ResponseHeaders)
import System.Timeout (timeout)
import Test.Hspec

import Alpaca.Client.History.Pacing
import Alpaca.Client.History.Pages
import Alpaca.Client.History.Types
import Alpaca.MarketData.Common (MarketQuery (..), Timeframe (..), defaultHistory)
import Alpaca.MarketData.CorporateActions (defaultActionQuery)
import Alpaca.MarketData.Crypto (CryptoLocation (Us))
import Alpaca.MarketData.EventContracts (defaultEvents)
import Alpaca.MarketData.News (NewsContent (..))
import Alpaca.MarketData.Options (defaultSnapshotQuery)
import Alpaca.MarketData.Stocks (StockFeed (Iex), defaultStockHistory)

second :: Integer
second = 1000000000

fakeClock :: IO Clock
fakeClock = do
  time <- newIORef 0
  let advance ns = atomicModifyIORef' time (\t -> (t + ns, ()))
  pure $ Clock (readIORef time) ((1700000000 +) . (`div` second) <$> readIORef time) advance

attempt :: Clock -> HistoryBudget -> Int -> ResponseHeaders -> IO Integer
attempt clock budget status headers = paced budget $ \observe -> do
  start <- monotonicNanos clock
  observe status headers
  pure start

depleted :: ResponseHeaders
depleted = [("X-RateLimit-Remaining","0"), ("X-RateLimit-Reset","1700000012")]

within :: IO () -> IO ()
within action = timeout 5000000 action `shouldReturn` Just ()

spec :: Spec
spec = describe "shared historical request budget" $ do
  it "spaces concurrent bursts across rolling minutes, even with early wakeups" $ within $ do
    real <- fakeClock
    let clock = real {sleepNanos = \n -> sleepNanos real ((n + 1) `div` 2)}
    budget <- makeBudget clock 180
    starts <- sort <$> mapConcurrently (const (attempt clock budget 200 [])) [1..365 :: Int]
    take 1 starts `shouldBe` [0]
    and (zipWith (\a b -> b - a >= 333333334) starts (drop 1 starts)) `shouldBe` True
    and (zipWith (\a b -> b - a >= 60 * second) starts (drop 180 starts)) `shouldBe` True

  it "shares exact boundary slots across both families and all continuation pages" $ within $ do
    clock <- fakeClock
    budget <- makeBudget clock 3
    starts <- newIORef []
    let query symbol = MarketQuery [symbol] Nothing Nothing Nothing Nothing Nothing
        stock = StockBars (query "AAPL") Day [] (Just Iex)
        crypto = CryptoBars Us (query "BTC/USD") Day
        fetch req = do
          first <- newIORef True
          let send :: Transport
              send _ observe = do
                t <- monotonicNanos clock
                modifyIORef' starts (t:)
                more <- readIORef first
                writeIORef first False
                observe 200 []
                pure $ Right $ HistoryReply 200 [] $ if more
                  then "{\"bars\":{},\"next_page_token\":\"more\"}"
                  else "{\"bars\":{},\"next_page_token\":null}"
          fmap length <$> fetchPages budget send 5 req
    mapConcurrently fetch [stock, crypto, stock] `shouldReturn` replicate 3 (Right 2)
    reverse <$> readIORef starts `shouldReturn` map (* second) [0,20..100]

  it "waits for successful-page feedback before continuing, then stops at a 429" $ do
    clock <- fakeClock
    budget <- makeBudget clock 60
    starts <- newIORef []
    let send :: Transport
        send _ observe = do
          t <- monotonicNanos clock
          modifyIORef' starts (t:)
          let reply@(HistoryReply status headers _) = if t == 0
                then HistoryReply 200 depleted "{\"bars\":{},\"next_page_token\":\"more\"}"
                else HistoryReply 429 [("X-RateLimit-Reset","1700000020")] "ignored"
          observe status headers
          pure (Right reply)
        request = CryptoBars Us (MarketQuery ["BTC/USD"] Nothing Nothing Nothing Nothing Nothing) Day
    fetchPages budget send 0 request `shouldReturn` Left (InvalidHistoryRequest "page count must be positive")
    fetchPages budget send 5 request `shouldReturn` Left (RateLimited (RateLimit Nothing Nothing (Just 1700000020)))
    readIORef starts `shouldReturn` [12 * second, 0]
    attempt clock budget 200 [] `shouldReturn` (20 * second)

  it "shares turns and cooldowns across metadata, stock pages and legacy bars" $ within $ do
    clock <- fakeClock
    budget <- makeBudget clock 60
    starts <- newIORef []
    let send :: Transport
        send _ observe = do
          t <- monotonicNanos clock
          modifyIORef' starts (t:)
          let reply@(HistoryReply status headers _) = case t `div` second of
                0 -> HistoryReply 200 depleted "{}"
                12 -> HistoryReply 200 [] "{\"quotes\":{},\"next_page_token\":\"more\"}"
                13 -> HistoryReply 429 [("X-RateLimit-Reset","1700000030")] ""
                _ -> HistoryReply 200 [] "{\"bars\":{},\"next_page_token\":null}"
          observe status headers
          pure (Right reply)
        stock = fetchStockCall budget send
        query = MarketQuery ["AAPL"] Nothing Nothing Nothing Nothing Nothing
    stock (GetStockQuotes 0 ["AAPL"] defaultStockHistory)
      `shouldReturn` Left (InvalidHistoryRequest "page count must be positive")
    fmap (const ()) <$> stock (GetStockMetaExchanges Nothing) `shouldReturn` Right ()
    stock (GetStockQuotes 2 ["AAPL"] defaultStockHistory)
      `shouldReturn` Left (RateLimited (RateLimit Nothing Nothing (Just 1700000030)))
    fmap length <$> fetchPages budget send 1 (StockBars query Day [] (Just Iex)) `shouldReturn` Right 1
    reverse <$> readIORef starts `shouldReturn` map (* second) [0,12,13,30]

  it "shares successful and throttled Basic pages with stock and legacy calls" $ within $ do
    clock <- fakeClock
    budget <- makeBudget clock 60
    starts <- newIORef []
    let send :: Transport
        send _ observe = do
          t <- monotonicNanos clock
          modifyIORef' starts (t:)
          let reply@(HistoryReply status headers _) = case div t second of
                0 -> HistoryReply 200 [] "{\"quotes\":{},\"next_page_token\":null}"
                1 -> HistoryReply 200 depleted "{\"snapshots\":{},\"next_page_token\":\"more\"}"
                12 -> HistoryReply 200 [] "{\"snapshots\":{},\"next_page_token\":null}"
                13 -> HistoryReply 200 [] "{\"news\":[],\"next_page_token\":null}"
                14 -> HistoryReply 429 [("X-RateLimit-Reset","1700000030")] "ignored"
                30 -> HistoryReply 200 [] "{}"
                _ -> HistoryReply 200 [] "{\"bars\":{},\"next_page_token\":null}"
          observe status headers
          pure (Right reply)
        basic = fetchBasicCall budget send
        query = MarketQuery ["AAPL"] Nothing Nothing Nothing Nothing Nothing
    basic (GetMostActives Nothing (Just 0)) `shouldReturn` Left (InvalidHistoryRequest "top must be 1..100")
    fmap length <$> basic (GetCryptoQuotes 1 Us (defaultHistory ["SUN/USD"])) `shouldReturn` Right 1
    fmap length <$> basic (GetOptionSnapshots 2 ["SUN260220P00005000"] defaultSnapshotQuery)
      `shouldReturn` Right 2
    fmap length <$> basic (GetNews 3 (defaultHistory []) (NewsContent Nothing Nothing)) `shouldReturn` Right 1
    basic (GetMostActives Nothing Nothing)
      `shouldReturn` Left (RateLimited (RateLimit Nothing Nothing (Just 1700000030)))
    fmap (const ()) <$> fetchStockCall budget send (GetStockMetaExchanges Nothing) `shouldReturn` Right ()
    fmap length <$> fetchPages budget send 1 (StockBars query Day [] (Just Iex)) `shouldReturn` Right 1
    reverse <$> readIORef starts `shouldReturn` map (* second) [0,1,12,13,14,30,31]

  it "shares event and action continuation feedback with existing REST calls" $ do
    clock <- fakeClock
    budget <- makeBudget clock 60
    starts <- newIORef []
    let send :: Transport
        send _ observe = do
          t <- monotonicNanos clock
          modifyIORef' starts (t:)
          let reply@(HistoryReply status headers _) = case t `div` second of
                0 -> HistoryReply 200 depleted "{\"events\":[],\"next_page_token\":\"more\"}"
                12 -> HistoryReply 200 [] "{\"events\":[],\"next_page_token\":null}"
                13 -> HistoryReply 200 [] "{\"corporate_actions\":{},\"next_page_token\":\"more\"}"
                14 -> HistoryReply 429 [("X-RateLimit-Reset","1700000030")] "ignored"
                _ -> HistoryReply 200 [] "{}"
          observe status headers
          pure (Right reply)
        event = fetchEventCall budget send
    event (GetCorporateActions 0 defaultActionQuery)
      `shouldReturn` Left (InvalidHistoryRequest "page count must be positive")
    fmap length <$> event (ListEventContractEvents 2 defaultEvents) `shouldReturn` Right 2
    event (GetCorporateActions 2 defaultActionQuery)
      `shouldReturn` Left (RateLimited (RateLimit Nothing Nothing (Just 1700000030)))
    fmap (const ()) <$> fetchBasicCall budget send GetOptionMetaExchanges `shouldReturn` Right ()
    reverse <$> readIORef starts `shouldReturn` map (* second) [0,12,13,14,30]

  it "accounts for earlier starts when a success or error tightens the rolling limit" $
    forM_ [200, 400, 401, 403, 429, 500] $ \status -> do
      clock <- fakeClock
      budget <- makeBudget clock 60
      let start = attempt clock budget
      replicateM 2 (start 200 []) `shouldReturn` [0, second]
      start status [("x-ratelimit-limit","2"), ("X-RateLimit-Reset","1700000006")]
        `shouldReturn` (2 * second)
      start 200 [("X-RateLimit-Limit","200")] `shouldReturn` (61 * second)
      start 200 [] `shouldReturn` (91 * second)

  it "debits a partial remaining allowance across missing and more generous reports" $ do
    clock <- fakeClock
    budget <- makeBudget clock 60
    let start = attempt clock budget 200
    start [("X-RateLimit-Remaining","2"), ("X-RateLimit-Reset","1700000055")] `shouldReturn` 0
    start [] `shouldReturn` second
    start [("X-RateLimit-Remaining","9"), ("X-RateLimit-Reset","1700000005")]
      `shouldReturn` (2 * second)
    start [] `shouldReturn` (55 * second)
    start [] `shouldReturn` (56 * second)

  it "keeps a later reset even if other fields are missing or malformed" $ do
    clock <- fakeClock
    budget <- makeBudget clock 60
    let start = attempt clock budget 200
    start [("X-RateLimit-Remaining","1"), ("X-RateLimit-Reset","1700000008")] `shouldReturn` 0
    start [("X-RateLimit-Remaining","invalid"), ("X-RateLimit-Limit","-1"),
           ("Date","bad date"), ("X-RateLimit-Reset","1700000030")] `shouldReturn` second
    start [] `shouldReturn` (30 * second)

  it "keeps the longest usable delay despite conflicting reset and Date fields" $
    forM_ [[("X-RateLimit-Reset","99999999999999999999")],
           [("Date","Thu, 01 Jan 1970 00:00:00 GMT"), ("Date","Tue, 14 Nov 2023 22:13:20 GMT")]] $ \extra -> do
      clock <- fakeClock
      budget <- makeBudget clock 120
      attempt clock budget 429 (("X-RateLimit-Reset","1700000090"):extra) `shouldReturn` 0
      attempt clock budget 200 [] `shouldReturn` (90 * second)

  it "applies a temporary zero limit and a tighter positive ceiling independently" $ do
    clock <- fakeClock
    budget <- makeBudget clock 120
    attempt clock budget 200 [("X-RateLimit-Limit","0"), ("x-ratelimit-limit","1"),
                              ("X-RateLimit-Reset","1700000005")] `shouldReturn` 0
    attempt clock budget 200 [] `shouldReturn` (60 * second)

  it "uses a conservative minute for absent, malformed, past, zero or implausible resets" $
    forM_ [[], [("X-RateLimit-Reset","")], [("X-RateLimit-Reset","-1")],
           [("X-RateLimit-Reset","1700000020x")], [("X-RateLimit-Reset","1699999999")],
           [("X-RateLimit-Reset","1700000000")], [("X-RateLimit-Reset","99999999999999999999")]] $ \headers ->
      forM_ [(429, []), (403, [("X-RateLimit-Remaining","0")]), (200, [("X-RateLimit-Limit","0")])] $ \(status, extra) -> do
        clock <- fakeClock
        budget <- makeBudget clock 60
        attempt clock budget status (headers ++ extra) `shouldReturn` 0
        attempt clock budget 200 [] `shouldReturn` (60 * second)

  it "uses server Date for clock skew and keeps the deadline monotonic across wall jumps" $
    forM_ [0, 2000000000] $ \skew -> do
      real <- fakeClock
      wall <- newIORef skew
      let clock = real {unixSeconds = readIORef wall}
      budget <- makeBudget clock 60
      attempt clock budget 200 (("Date","Tue, 14 Nov 2023 22:13:20 GMT"):depleted) `shouldReturn` 0
      writeIORef wall 3000000000
      attempt clock budget 200 [] `shouldReturn` (12 * second)

  it "respects a later Retry-After even when the remaining count is positive" $
    forM_ ["80", "Tue, 14 Nov 2023 22:14:40 GMT"] $ \retry -> do
      clock <- fakeClock
      budget <- makeBudget clock 60
      attempt clock budget 429 [("Retry-After",retry), ("X-RateLimit-Remaining","3"),
                                 ("X-RateLimit-Reset","1700000005")] `shouldReturn` 0
      attempt clock budget 200 [] `shouldReturn` (80 * second)

  it "does not reserve abandoned turns while asleep or queued" $ within $ do
    real <- fakeClock
    sleeping <- newEmptyMVar
    queued <- newEmptyMVar
    hold <- newEmptyMVar
    first <- newIORef True
    let clock = real {sleepNanos = \ns -> do
          pause <- atomicModifyIORef' first (\b -> (False,b))
          when pause (putMVar sleeping ns >> takeMVar hold)
          sleepNanos real ns}
    budget <- makeBudget clock 60
    attempt clock budget 429 depleted `shouldReturn` 0
    let start = attempt clock budget 200 []
    withAsync start $ \waiting -> do
      takeMVar sleeping `shouldReturn` (12 * second)
      withAsync (putMVar queued () >> start) $ \blocked -> takeMVar queued >> cancel blocked
      cancel waiting
    start `shouldReturn` (12 * second)

  it "charges failed and cancelled attempts, releases at headers and retains feedback" $ within $ do
    clock <- fakeClock
    budget <- makeBudget clock 60
    entered <- newEmptyMVar
    body <- newEmptyMVar
    let block = putMVar entered () >> takeMVar body
    withAsync (paced budget (const block)) $ \sending -> takeMVar entered >> cancel sending
    let start = attempt clock budget 200 []
    start `shouldReturn` second
    paced budget (const (ioError (userError "failure"))) `shouldThrow` anyIOException
    start `shouldReturn` (3 * second)
    withAsync (paced budget (\observe -> observe 200 depleted >> block)) $ \reading -> do
      takeMVar entered
      withAsync start $ \next -> wait next `shouldReturn` (12 * second)
      cancel reading
    start `shouldReturn` (13 * second)
