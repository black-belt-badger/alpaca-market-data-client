{-# LANGUAGE OverloadedStrings #-}

module ActionSpec (spec) where

import Control.Concurrent (threadDelay)
import Control.Exception (AsyncException (ThreadKilled), throwIO)
import Control.Monad (forM_, when)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Text.Encoding (encodeUtf8)
import Data.Time (UTCTime (..), addUTCTime, fromGregorian)
import System.Timeout (timeout)
import Test.Hspec

import Alpaca.Client
import Alpaca.Decimal (decimalText)
import Alpaca.MarketData.CorporateActions
import Alpaca.Streaming.CorporateActions

now :: UTCTime
now = UTCTime (fromGregorian 2025 4 8) 0.123456789

cursor :: Text -> EventId
cursor suffix = either (error . show) id (parseEventId ("0000000001000000000000000" <> suffix))

first, second, third :: EventId
first = cursor "1"
second = cursor "2"
third = cursor "3"

row :: EventId -> Text -> ByteString
row eid operation = encodeUtf8 $
  "{\"event_id\":\"" <> eventIdText eid <> "\",\"at\":\"2025-04-08T00:00:00.123456789Z\","
  <> "\"action\":\"" <> operation <> "\",\"region\":\"us\",\"event_type\":\"redemption_corporateaction_event\","
  <> "\"ca\":{\"id\":\"11110000-0000-4000-8000-000000000001\",\"process_date\":\"2025-04-07\","
  <> "\"symbol\":\"Łódź\",\"cusip\":\"1\",\"rate\":\"1.000000000000000010\"}}"

record :: ByteString -> ByteString
record body = "data:" <> body <> "\n\n"

one, two, three :: ByteString
one = row first "insert"
two = row second "update"
three = row third "delete"

reply :: [ByteString] -> ActionReply
reply = ActionReply 200 [("content-type","Text/Event-Stream; charset=utf-8")]

window :: Subscription
window = liveActions { streamReplay = Since now (Just now) }

run :: Subscription -> Maybe EventId -> Int -> [ActionReply] -> IO (ActionResult, [ActionNotice])
run sub saved retries replies = do
  seen <- newIORef []
  result <- replayCorporateActions now replies sub saved retries $ \notice ->
    modifyIORef' seen (notice :) >> pure Continue
  notices <- reverse <$> readIORef seen
  pure (result, notices)

received :: [ActionNotice] -> [EventId]
received notices = [eventId event | ActionReceived event <- notices]

spec :: Spec
spec = describe "corporate action SSE" $ do
  it "preserves nanoseconds and decimals through every split, CRLF, BOM and multiline data" $ do
    let bytes = "\xef\xbb\xbf: beat\r\nid: transport\rretry: 1\n\nevent: ca\r\ndata:[\rdata: "
          <> one <> ",\ndata:" <> two <> "]\r\n\r\n: hi\r\rdata:" <> three <> "\r\r"
        check chunks = do
          (result, notices) <- run window Nothing 0 [reply chunks]
          result `shouldBe` ActionResult (Just third) (Right ())
          received notices `shouldBe` [first,second,third]
          let events = [event | ActionReceived event <- notices]
          map mutation events `shouldBe` [Insert,Update,Delete]
          map emittedAt events `shouldBe` replicate 3 now
          case map (actionDetails . eventAction) events of
            Redemption asset amount _ : _ -> do
              securitySymbol asset `shouldBe` "Łódź"
              decimalText amount `shouldBe` "1.000000000000000010"
            _ -> expectationFailure "wrong payload"
    check (map BS.singleton (BS.unpack bytes))
    forM_ [0..BS.length bytes] $ \i -> check [BS.take i bytes, BS.empty, BS.drop i bytes]
  it "distinguishes inclusive wire bounds, overriding header and processed checkpoint" $ do
    let ids = liveActions {streamReplay = SinceId third (Just second), lastEventId = Just first}
        body = [reply [record one, record two]]
    (result, notices) <- run ids Nothing 0 body
    result `shouldBe` ActionResult (Just second) (Right ())
    received notices `shouldBe` [first,second]
    forM_ [ids, ids {lastEventId = Nothing}, window] $ \sub -> do
      (resumed, next) <- run sub (Just first) 0 body
      resumed `shouldBe` result
      received next `shouldBe` [second]
    (equal, boundary) <- run liveActions {streamReplay = SinceId first (Just first)} Nothing 0
      [reply [record one, error "read beyond until_id"]]
    equal `shouldBe` ActionResult (Just first) (Right ())
    received boundary `shouldBe` [first]
  it "keeps the previous checkpoint on partial input and deduplicates replay by emission ID" $ do
    let interrupted = record (row first "update") <> "id: bogus\ndata: " <> BS.take 9 two
        overlap = record ("[" <> one <> "," <> two <> "," <> two <> "," <> one <> "," <> three <> "]")
    forM_ [window, liveActions {streamReplay = SinceId first (Just third)}] $ \sub -> do
      (result, notices) <- run sub Nothing 1 [reply [interrupted], reply [overlap]]
      result `shouldBe` ActionResult (Just third) (Right ())
      received notices `shouldBe` [first,second,third]
      [mutation event | ActionReceived event <- notices] `shouldBe` [Update,Update,Delete]
      [notice | notice@ActionGap{} <- notices] `shouldBe` [ActionGap ActionTruncated (Just first)]
  it "rejects invalid bounds, mixed cursors, large targets and invalid budgets before callbacks" $ do
    let future = either (error . show) id (parseEventId "7ZZZZZZZZZZZZZZZZZZZZZZZZZ")
        invalid sub count = run sub Nothing count [] `shouldReturn`
          (ActionResult Nothing (Left InvalidActionRequest), [])
    forM_ [Since now (Just (addUTCTime 1 now)), Since now (Just (addUTCTime (-1) now)),
           SinceId third (Just first), SinceId first (Just future)] $ \bounds ->
      invalid liveActions {streamReplay = bounds} 0
    invalid window {lastEventId = Just first} 0
    invalid liveActions {streamTypes = replicate 3000 RedemptionType} 0
    mapM_ (invalid liveActions) [-1,6]
    run liveActions {streamReplay = Since now Nothing, lastEventId = Just first} (Just first) 1 []
      `shouldReturn` (ActionResult (Just first) (Left InvalidActionRequest), [])
  it "checks the selection before advancing" $
    forM_ [window {streamTypes = [CashDividendType]}, window {streamRegion = Just NonUS},
           liveActions {streamReplay = SinceId second Nothing},
           liveActions {streamReplay = SinceId first (Just first)},
           liveActions {streamReplay = Since (addUTCTime (-2) now) (Just (addUTCTime (-1) now))}]
      $ \sub -> do
        let body = if streamReplay sub == SinceId first (Just first) then two else one
        (result, notices) <- run sub Nothing 1 [reply [record body]]
        result `shouldBe` ActionResult Nothing (Left ActionSelectionMismatch)
        received notices `shouldBe` []
  it "keeps the timestamp lower bound after switching to an ID header" $ do
    let sub = liveActions {streamReplay = Since (addUTCTime 0.000000001 now) Nothing}
    (result, notices) <- run sub (Just first) 1 [reply [record two]]
    result `shouldBe` ActionResult (Just first) (Left ActionSelectionMismatch)
    received notices `shouldBe` []
  it "never retries status, media type, encoding, framing or payload failures" $ do
    let reject response reason = run liveActions (Just first) 5 [response, reply [record two]]
          `shouldReturn` (ActionResult (Just first) (Left reason), [])
        ct = ("Content-Type", "text/event-stream")
    forM_ [204,301,400,401,403,404,500,503] $ \code ->
      reject (ActionReply code [ct] [error "read error body"]) (ActionStatus code)
    reject (ActionReply 429 [("X-RateLimit-Reset","123")] []) $
      ActionRateLimited (RateLimit Nothing Nothing (Just 123))
    forM_ [[],[ct,ct],[("Content-Type","text/event-streaming")],[("Content-Type","\xff")]] $ \headers ->
      reject (ActionReply 200 headers []) ActionContentType
    reject (ActionReply 200 [ct, ("Content-Encoding","gzip")] []) ActionEncoding
    forM_ [(record "\xff",ActionInvalidUTF8),("bad:\xff\n\n",ActionInvalidUTF8),
           (record "private",ActionMalformedEvent),
           (record ("[" <> two <> ",{}]"),ActionMalformedEvent)] $ \(bad,reason) -> do
      (result, notices) <- run liveActions Nothing 5 [reply [record one <> bad, error "read ahead"]]
      result `shouldBe` ActionResult (Just first) (Left reason)
      received notices `shouldBe` [first]
      length notices `shouldBe` 2
      show result `shouldNotContain` Text.unpack (eventIdText first)
      show notices `shouldNotContain` "1.000000000000000010"
  it "bounds unterminated lines and entire blocks, independently of read sizes" $ do
    let limit = 1024 * 1024
        exact = ":" <> BS.replicate (limit - 2) 32 <> "\r\n\r\n"
        large = BS.replicate (limit + 1) 97
    forM_ [[], ["\xef\xbb\xbf"], ["\xef\xbb\xbf\r\n"], ["\xef","\xbb","\xbf","\r","\n"]] $ \prefix -> do
      (result, _) <- run window Nothing 0 [reply (prefix ++ [exact <> exact <> record one])]
      result `shouldBe` ActionResult (Just first) (Right ())
    forM_ [[large], [BS.take limit large,"x"], replicate 1025 (":" <> BS.replicate 1022 32 <> "\n"),
           replicate 1025 ("data:" <> BS.replicate 1018 32 <> "\r\n")] $ \chunks -> do
      (failure, _) <- run window Nothing 1 [reply (chunks ++ [error "late refusal"])]
      failure `shouldBe` ActionResult Nothing (Left ActionRecordTooLarge)
  it "charges the whole reconnect budget and reports even the last gap" $ do
    (result, notices) <- run liveActions Nothing 5 (repeat (reply [record one]))
    result `shouldBe` ActionResult (Just first) (Left ActionDisconnected)
    received notices `shouldBe` [first]
    [reason | ActionGap reason _ <- notices] `shouldBe` replicate 6 ActionDisconnected
    forM_ ["data:", "data: {}\n", "event: change"] $ \cut -> do
      (failure, gaps) <- run window Nothing 0 [reply [cut]]
      failure `shouldBe` ActionResult Nothing (Left ActionTruncated)
      last gaps `shouldBe` ActionGap ActionTruncated Nothing
  it "finishes bounded replay after a complete event type without pending data" $ do
    (result, notices) <- run window Nothing 0 [reply [record one, "event: footer\r\n"]]
    result `shouldBe` ActionResult (Just first) (Right ())
    received notices `shouldBe` [first]
    [reason | ActionGap reason _ <- notices] `shouldBe` []
  it "commits Stop, drops unread data and leaves no pending reconnect" $ do
    let bytes = record ("[" <> one <> "," <> two <> "]") <> BS.replicate 1048577 97
    replayCorporateActions now [reply [bytes, error "read after stop"]] liveActions Nothing 1
      (\notice -> case notice of
        ActionOpened _ -> pure Continue
        ActionReceived event | eventId event == first -> pure Stop
        _ -> error "unexpected callback")
      `shouldReturn` ActionResult (Just first) (Right ())
    replayCorporateActions now [] liveActions Nothing 5 (const (pure Stop))
      `shouldReturn` ActionResult Nothing (Right ())
  it "redacts callback failures without committing, retrying or swallowing cancellation" $ do
    let batch = record ("[" <> one <> "," <> two <> "," <> three <> "]")
        call action = replayCorporateActions now [reply [batch]] liveActions Nothing 1 $ \notice -> do
          case notice of
            ActionReceived event -> when (eventId event == second) action
            _ -> pure ()
          pure Continue
    call (fail "private") `shouldReturn` ActionResult (Just first) (Left ActionCallbackFailed)
    call (throwIO ThreadKilled) `shouldThrow` (== ThreadKilled)
    timeout 50000 (call (threadDelay 1000000)) `shouldReturn` Nothing
    replayCorporateActions now [] liveActions (Just first) 5 (const (pure (error "bad gap")))
      `shouldReturn` ActionResult (Just first) (Left ActionCallbackFailed)
