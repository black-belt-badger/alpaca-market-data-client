{-# LANGUAGE OverloadedStrings #-}

-- An installed-package consumer. No access to Client implementation modules.
module Main (main) where

import Alpaca.Client
import Alpaca.MarketData.CorporateActions
import Alpaca.Streaming.CorporateActions
import Control.Concurrent (rtsSupportsBoundThreads, threadDelay)
import Control.Monad (unless, when)
import qualified Data.ByteString as BS
import Data.List (elemIndex, isPrefixOf)
import qualified Data.Text as Text
import Data.Time (UTCTime (..), fromGregorian)
import System.Environment (getArgs)
import System.Timeout (timeout)

at :: UTCTime
at = UTCTime (fromGregorian 2024 2 3) 0.123456789

cursor :: Int -> EventId
cursor i = either (error . show) id (parseEventId (Text.justifyRight 26 '0' (Text.pack (show i))))

-- Never print raw cursors or payloads. Compare the synthetic event sequence.
index :: Maybe EventId -> Int
index Nothing = 0
index (Just eid) = maybe (error "unrecognized event") (+1) (elemIndex eid (map cursor [1..16]))

selection :: String -> Subscription
selection scenario = case scenario of
  "variants" -> window {streamTypes = [minBound..maxBound], streamRegion = Just AllRegions}
  "time" -> window
  _ | "chunk-" `isPrefixOf` scenario -> window
  "since" -> filters {streamReplay = Since at Nothing}
  "ids" -> filters {streamReplay = SinceId (cursor 3) (Just (cursor 4)), lastEventId = Just (cursor 1)}
  "saved" -> filters {streamReplay = SinceId (cursor 1) Nothing}
  "live" -> filters
  "us" -> liveActions {streamRegion = Just US}
  _ -> liveActions
  where
    filters = liveActions {streamTypes = [RedemptionType,PartialCallType],streamRegion = Just NonUS}
    window = filters {streamReplay = Since at (Just at)}

listen :: String -> ActionNotice -> IO StreamControl
listen scenario notice = case notice of
  ActionOpened _ -> do
    putStrLn "opened"
    pure (if scenario == "quiet" then Stop else Continue)
  ActionGap reason saved -> do
    putStrLn ("gap " ++ show reason ++ " " ++ show (index saved))
    pure (if scenario == "gap-stop" then Stop else Continue)
  ActionReceived event -> do
    let n = index (Just (eventId event))
    unless (emittedAt event == at && actionIdText (actionId (eventAction event))
            == "00000000-0000-4000-8000-000000000001") (fail "wrong timestamp or action")
    putStrLn (unwords [show n, Text.unpack (eventTypeText (eventType event)), show (mutation event)])
    when (scenario == "callback" && n == 2) (fail "private callback")
    when (scenario == "slow") (threadDelay 3000000)
    pure (if scenario == "stop" || scenario == "us" ||
             (scenario `elem` ["since","live","saved"] && n == 4) then Stop else Continue)

main :: IO ()
main = do
  credentials <- either (const (fail "invalid test tokens")) pure (mkCredentials "test-id" "test-secret")
  args <- getArgs
  client <- case args of
    [name] | name `elem` ["proxy-budget", "bad-proxy-budget"] -> do
      Right budget <- newHistoryBudget 1
      newActionClientWithBudget budget credentials
    _ -> newActionClient credentials
  case args of
    [] -> offline client
    [name] | name `elem` ["bad-proxy", "bad-proxy-budget"] -> badProxy client
    [scenario] -> do
      let noRetry = scenario `elem` ["gap","cut","timeout"] || "chunk-" `isPrefixOf` scenario
          retries = if noRetry then 0 else 1
          saved = if scenario == "saved" then Just (cursor 2) else Nothing
          call = streamCorporateActions client (selection scenario) saved retries (listen scenario)
          report result = putStrLn (show (index (actionCheckpoint result)) ++ " " ++ show (actionOutcome result))
          cancel = timeout 700000 call >>= maybe (putStrLn "cancelled") report
      case scenario of
        "cancel" -> cancel
        "slow" -> cancel
        "opening" -> cancel
        "backoff" -> cancel
        "quota" -> call >>= report >> call >>= report
        "waiting" -> call >>= report >> cancel
        _ -> call >>= report
      getLine >>= \line -> unless (line == "closed") (fail "missing peer confirmation")
    _ -> fail "unexpected arguments"

badProxy :: ActionClient -> IO ()
badProxy client = do
  let check saved retries expected = do
        result <- streamCorporateActions client liveActions saved retries (const (fail "unexpected callback"))
        unless (result == ActionResult saved (Left expected)) (fail (show result))
        print result
      failure = if rtsSupportsBoundThreads then ActionTransportError else ActionRequiresThreadedRuntime
  check Nothing 6 InvalidActionRequest
  -- Neither call may spend a turn, even on a budget of one open per minute.
  check Nothing 5 failure
  check (Just (cursor 2)) 5 failure

offline :: ActionClient -> IO ()
offline client = do
  let invalid sub n expected = do
        result <- streamCorporateActions client sub Nothing n (const (fail "unexpected callback"))
        unless (result == ActionResult Nothing (Left expected)) (fail (show result))
  invalid (selection "time") {lastEventId = Just (cursor 1)} 0 InvalidActionRequest
  invalid liveActions 6 InvalidActionRequest
  unless rtsSupportsBoundThreads $
    invalid liveActions 1 ActionRequiresThreadedRuntime
  let bytes = "data:{\"event_id\":\"00000000000000000000000001\",\"action\":\"update\",\"region\":\"non_us\","
        <> "\"at\":\"2024-02-03T00:00:00.123456789Z\",\"event_type\":\"redemption_corporateaction_event\","
        <> "\"ca\":{\"id\":\"00000000-0000-4000-8000-000000000001\",\"process_date\":\"2024-02-02\","
        <> "\"symbol\":\"A\",\"cusip\":\"101\",\"rate\":\"1.000\"}}\r\n\r\n"
      -- Generate more than the test heap lazily. Keeping the original
      -- reply around for a possible retry would retain all consumed chunks.
      beat n = ":" <> BS.replicate (4096 + n `mod` 997) 120 <> "\n\n"
      chunks = map beat [1..16384] ++ map BS.singleton (BS.unpack bytes)
      replay = ActionReply 200 [("Content-Type","text/event-stream")] chunks
  result <- replayCorporateActions at [replay] (selection "time") Nothing 1 (listen "time")
  unless (result == ActionResult (Just (cursor 1)) (Right ())) (fail (show result))
