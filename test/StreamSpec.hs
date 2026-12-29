{-# LANGUAGE OverloadedStrings #-}

module StreamSpec (spec) where

import qualified Data.ByteString as BS
import Data.IORef (modifyIORef', newIORef, readIORef)
import qualified Data.Text as Text
import Test.Hspec

import Alpaca.Client.Stream
import Alpaca.Streaming.Events (barSymbol, barTradeCount, barVolume, barVwap)
import Alpaca.Streaming.MarketData (StreamChannel (..))
import Alpaca.Streaming.Options (optionQuoteTime, optionTradeTime)
import qualified Alpaca.Streaming.WebSocket as B

welcome, authenticated, subscribed, bar, rejected :: BS.ByteString
welcome = "[{\"T\":\"success\",\"msg\":\"connected\"}]"
authenticated = "[{\"T\":\"success\",\"msg\":\"authenticated\"}]"
subscribed = "[{\"T\":\"subscription\",\"bars\":[\"AAPL\"],\"trades\":[]}]"
bar = "[{\"T\":\"b\",\"S\":\"AAPL\",\"o\":4,\"h\":5,\"l\":2,\"c\":3,\"v\":7,\"t\":\"2026-01-05T15:00:00Z\"}]"
rejected = "[{\"T\":\"error\",\"code\":409,\"msg\":\"sensitive provider text\"}]"

ready :: [BS.ByteString]
ready = [welcome, authenticated, subscribed]

spec :: Spec
spec = do
  minuteBarsSpec
  marketDataSpec
  extendedMarketDataSpec

minuteBarsSpec :: Spec
minuteBarsSpec = describe "minute bar WebSocket session" $ do
  it "reconnects, authenticates and confirms a fresh subscription before delivering a batched bar" $ do
    events <- newIORef []
    let batch = BS.init subscribed <> "," <> BS.tail bar
        record event = do
          modifyIORef' events (event :)
          pure $ case event of
            MinuteBarReceived _ -> Stop
            _ -> Continue
    replayStream [ready, [welcome, authenticated, batch, rejected]] StockIex ["AAPL"] 1 record
      `shouldReturn` Right ()
    history <- reverse <$> readIORef events
    case history of
      [Subscribed, PossibleGap, Subscribed, MinuteBarReceived value] ->
        barSymbol value `shouldBe` "AAPL"
      _ -> expectationFailure (show history)

  it "preserves nullable legacy minute-bar fields while typed sessions stay strict" $ do
    let withFields fields = BS.init (BS.init bar) <> fields <> "}]"
        nullable = withFields ",\"n\":null,\"vw\":null"
        malformed = withFields ",\"n\":null,\"vw\":\"invalid\""
        receiveBar (MinuteBarReceived value) = do
          barTradeCount value `shouldBe` Nothing
          barVwap value `shouldBe` Nothing
          pure Stop
        receiveBar _ = pure Continue
        legacy frame = replayStream [ready ++ [frame]] StockIex ["AAPL"] 0 receiveBar
    legacy nullable `shouldReturn` Right ()
    legacy malformed `shouldReturn` Left InvalidStreamFrame
    replayMarketData [ready ++ [nullable]] StockIex [(Bars, ["AAPL"])] 0
      (\_ _ -> pure KeepSubscriptions) `shouldReturn` Left InvalidStreamFrame

  it "discards previous acknowledgments on disconnect" $ do
    let replay = [ready, [welcome, authenticated, bar]]
    replayStream replay StockIex ["AAPL"] 1 (const (pure Continue))
      `shouldReturn` Left UnexpectedStreamMessage

  it "keeps fractional volume on crypto-US bars" $ do
    let ack = "[{\"T\":\"subscription\",\"bars\":[\"BTC/USD\"]}]"
        crypto = "[{\"T\":\"b\",\"S\":\"BTC/USD\",\"o\":4,\"h\":5,\"l\":2,\"c\":3,\"v\":0.0007,\"t\":\"2026-01-05T15:00:00Z\"}]"
        consume Subscribed = pure Continue
        consume (MinuteBarReceived value) = do
          barVolume value `shouldBe` 0.0007
          pure Stop
        consume PossibleGap = expectationFailure "unexpected disconnect" >> pure Stop
    replayStream [[welcome, authenticated, ack, crypto]] CryptoUs ["BTC/USD"] 0 consume
      `shouldReturn` Right ()

  it "keeps authentication and subscription errors typed and terminal" $ do
    let badKey = "[{\"T\":\"error\",\"code\":402,\"msg\":\"sensitive provider text\"}]"
        failOnEvent _ = fail "unauthorized stream emitted an event"
    replayStream [[welcome, badKey], ready] StockIex ["AAPL"] 1 failOnEvent
      `shouldReturn` Left (StreamRejected InvalidCredentials)
    replayStream [[welcome, authenticated, rejected], ready] StockIex ["AAPL"] 1 failOnEvent
      `shouldReturn` Left (StreamRejected InsufficientEntitlement)

  it "rejects a partial acknowledgment, a foreign symbol and a malformed frame" $ do
    let replay frames symbols = replayStream [frames] StockIex symbols 0 (const (pure Continue))
        wrong = "[{\"T\":\"subscription\",\"bars\":[\"MSFT\"]}]"
    replay ready ["AAPL", "MSFT"] `shouldReturn` Left SubscriptionMismatch
    replay [welcome, authenticated, wrong, bar] ["MSFT"] `shouldReturn` Left SubscriptionMismatch
    replay (ready ++ ["{}"]) ["AAPL"] `shouldReturn` Left InvalidStreamFrame
    replay [authenticated] ["AAPL"] `shouldReturn` Left UnexpectedStreamMessage

  it "bounds reconnects and reports every possible gap" $ do
    events <- newIORef []
    let record event = modifyIORef' events (event :) >> pure Continue
    replayStream (repeat ready) StockIex ["AAPL"] 1 record
      `shouldReturn` Left StreamDisconnected
    (reverse <$> readIORef events) `shouldReturn` [Subscribed, PossibleGap, Subscribed, PossibleGap]

  it "supports the test feed and allows early stop before reading the next frame" $ do
    let ack = "[{\"T\":\"subscription\",\"bars\":[\"FAKEPACA\"]}]"
    replayStream [[welcome, authenticated, ack, rejected]] StreamTest ["FAKEPACA"] 0
      (const (pure Stop)) `shouldReturn` Right ()

  it "rejects invalid subscriptions and budgets before opening a session" $ do
    let run feed symbols count = replayStream [] feed symbols count (const (pure Continue))
    run StockSip ["AAPL"] 0 `shouldReturn` Left InvalidStreamRequest
    run StockIex ["*"] 0 `shouldReturn` Left InvalidStreamRequest
    run StockIex [] 0 `shouldReturn` Left InvalidStreamRequest
    run StockIex ["S" <> Text.pack (show n) | n <- [1..31 :: Int]] 0
      `shouldReturn` Left InvalidStreamRequest
    run StreamTest ["OTHER"] 0 `shouldReturn` Left InvalidStreamRequest
    run StockIex ["AAPL"] 6 `shouldReturn` Left InvalidStreamRequest

  it "propagates callback failures without reconnecting" $
    replayStream [ready] StockIex ["AAPL"] 1 (const (ioError (userError "listener")))
      `shouldThrow` anyIOException

marketDataSpec :: Spec
marketDataSpec = describe "Basic market data WebSocket session" $ do
  it "accepts 30 distinct stock symbols across channels and rejects invalid intent before callbacks" $ do
    let symbols = [Text.pack ("STOCK" ++ show n) | n <- [1 .. 30 :: Int]]
        run feed channels = replayMarketData [[welcome, authenticated]] feed channels 0
          (\event _ -> case event of
            B.Authenticated -> pure StopSubscriptions
            _ -> fail "unexpected event")
    run StockOvernight [(Bars, symbols), (Trades, symbols)] `shouldReturn` Right ()
    run StockIex [(Bars, symbols), (Trades, ["EXTRA"])] `shouldReturn` Left InvalidStreamRequest
    run StockIex [(Trades, ["*"])] `shouldReturn` Left InvalidStreamRequest
    run CryptoEu1 [(Orderbooks, ["*"])] `shouldReturn` Right ()
    run CryptoUs1 [(Imbalances, ["BTC/USD"])] `shouldReturn` Left InvalidStreamRequest
    run StreamTest [(Quotes, ["AAPL"])] `shouldReturn` Left InvalidStreamRequest
    run StockSip [(Bars, ["AAPL"])] `shouldReturn` Left InvalidStreamRequest
    run StockBoats [(Quotes, ["AAPL"])] `shouldReturn` Left InvalidStreamRequest

  it "honors changed intent during an outstanding command and can clear all subscriptions" $ do
    let empty = "[{\"T\":\"subscription\"}]"
        msft = "[{\"T\":\"subscription\",\"bars\":[\"MSFT\"]}]"
        frames = [welcome, authenticated, bar, subscribed, empty, msft]
    events <- newIORef []
    let listen event _ = do
          modifyIORef' events (event :)
          pure $ case event of
            B.DataEvent B.Unsolicited _ _ -> ReplaceSubscriptions [(Bars, ["MSFT"])]
            _ -> KeepSubscriptions
    replayMarketData [frames] StockDelayedSip [(Bars, ["AAPL"])] 0 listen
      `shouldReturn` Left StreamDisconnected
    history <- reverse <$> readIORef events
    case history of
      [B.Authenticated, B.DataEvent B.Unsolicited _ _, B.Acknowledged,
        B.Acknowledged, B.Acknowledged, B.PossibleGap] -> pure ()
      _ -> expectationFailure (show history)
    let clear event _ = case event of
          B.Acknowledged -> pure (ReplaceSubscriptions [])
          B.PossibleGap -> pure StopSubscriptions
          _ -> pure KeepSubscriptions
    replayMarketData [ready ++ [empty]] StockDelayedSip [(Bars, ["AAPL"])] 0 clear
      `shouldReturn` Right ()

  it "preserves a rejected update hold across a disconnect until an explicit decision" $ do
    let limited = "[{\"T\":\"error\",\"code\":405,\"msg\":\"private\"}]"
        replay = [ [welcome, authenticated, limited], [welcome, authenticated, bar] ]
    events <- newIORef []
    let record event _ = do
          modifyIORef' events (event :)
          pure KeepSubscriptions
    replayMarketData replay StockIex [(Bars, ["AAPL"])] 1 record
      `shouldReturn` Left StreamDisconnected
    history <- reverse <$> readIORef events
    case history of
      [B.Authenticated, B.UpdateRejected SymbolLimitExceeded, B.PossibleGap,
        B.Authenticated, B.DataEvent B.Unsolicited _ _, B.PossibleGap] -> pure ()
      _ -> expectationFailure (show history)

  it "delivers duplicates across a fresh acknowledgement and reports the final gap" $ do
    notices <- newIORef []
    let listen event _ = do
          case event of
            B.DataEvent B.Matched _ _ -> modifyIORef' notices ("bar" :)
            B.Acknowledged -> modifyIORef' notices ("ack" :)
            B.PossibleGap -> modifyIORef' notices ("gap" :)
            _ -> pure ()
          pure KeepSubscriptions
    replayMarketData (repeat (ready ++ [bar])) StockIex [(Bars, ["AAPL"])] 1 listen
      `shouldReturn` Left StreamDisconnected
    (reverse <$> readIORef notices) `shouldReturn` (["ack", "bar", "gap", "ack", "bar", "gap"] :: [String])

  it "checks the exact text limit and validates entire data batches before dispatch" $ do
    let padded = bar <> BS.replicate (1024 * 1024 - BS.length bar) 32
        malformed = BS.init bar <> ",{\"T\":\"b\",\"S\":\"AAPL\"}]"
        listen event _ = case event of
          B.Authenticated -> pure KeepSubscriptions
          B.Acknowledged -> pure KeepSubscriptions
          B.DataEvent B.Matched _ _ -> pure StopSubscriptions
          _ -> fail "unexpected event"
        run frame = replayMarketData [ready ++ [frame]] StockIex [(Bars, ["AAPL"])] 0 listen
    run padded `shouldReturn` Right ()
    run (padded <> " ") `shouldReturn` Left InvalidStreamFrame
    run malformed `shouldReturn` Left InvalidStreamFrame

extendedMarketDataSpec :: Spec
extendedMarketDataSpec = describe "indicative options, news and Kalshi replay" $ do
  it "applies feed-specific channel and symbol limits before a callback" $ do
    let symbols = [Text.pack ("OPT" ++ show n) | n <- [1 .. 201 :: Int]]
        run feed channels frames = replayMarketData [frames] feed channels 0
          (\event _ -> case event of
            B.Authenticated -> pure StopSubscriptions
            _ -> fail "unexpected event")
    run OptionIndicative [(Quotes, take 200 symbols), (Trades, symbols)] optionLogin
      `shouldReturn` Right ()
    run OptionIndicative [(Quotes, symbols)] [] `shouldReturn` Left InvalidStreamRequest
    run OptionIndicative [(Quotes, ["*"])] [] `shouldReturn` Left InvalidStreamRequest
    run OptionIndicative [(Trades, ["*"])] optionLogin `shouldReturn` Right ()
    run OptionOpra [(Trades, ["OPT"])] [] `shouldReturn` Left InvalidStreamRequest
    run StreamNews [(Trades, ["XYZ"])] [] `shouldReturn` Left InvalidStreamRequest
    run StreamKalshi [(Bars, ["XYZ"])] [] `shouldReturn` Left InvalidStreamRequest
    let replace event _ = case event of
          B.Authenticated -> pure (ReplaceSubscriptions [(Quotes, symbols)])
          _ -> fail "unexpected event"
    replayMarketData [optionLogin] OptionIndicative [] 0 replace
      `shouldReturn` Left InvalidStreamRequest

  it "replays binary timestamps and distinguishes malformed bytes from a partial snapshot" $ do
    let ack = "\x91\x83\xa1T\xacsubscription\xa6quotes\x91\xa3OPT\xa6trades\x91\xa3OPT"
        partial = "\x91\x82\xa1T\xacsubscription\xa6quotes\x91\xa3OPT"
        -- Timestamp64 packs 123456789 nanoseconds above the epoch seconds.
        trade = "\x87\xa1T\xa1t\xa1S\xa3OPT\xa1t\xd7\xff\x1d\x6f\x34\x54\x00\x00\x00\x00"
          <> "\xa1p\x03\xa1s\x02\xa1x\xa1X\xa1\&c\xa1\&A"
        quote = "\x8a\xa1T\xa1q\xa1S\xa3OPT\xa1t\xbe\&1970-01-01T00:00:00.123456789Z"
          <> "\xa2\&bx\xa1X\xa2\&bp\x03\xa2\&bs\x02\xa2\&ax\xa1X\xa2\&ap\x04\xa2\&as\x05\xa1\&c\xa1\&A"
        choices = [(Quotes, ["OPT"]), (Trades, ["OPT"])]
        run frames listener = replayMarketData [optionLogin ++ frames] OptionIndicative choices 0 listener
    observed <- newIORef []
    let listen event _ = case event of
          B.Authenticated -> pure KeepSubscriptions
          B.Acknowledged -> pure KeepSubscriptions
          B.DataEvent B.Matched (B.OptionTradeData tick) _ ->
            modifyIORef' observed (optionTradeTime tick :) >> pure KeepSubscriptions
          B.DataEvent B.Matched (B.OptionQuoteData tick) _ ->
            modifyIORef' observed (optionQuoteTime tick :) >> pure StopSubscriptions
          _ -> fail "unexpected option event"
    run [ack, "\x92" <> trade <> quote] listen `shouldReturn` Right ()
    (map show <$> readIORef observed) `shouldReturn` replicate 2 "1970-01-01 00:00:00.123456789 UTC"
    run [partial] listen `shouldReturn` Left SubscriptionMismatch
    run [ack, "\x92" <> trade <> "\x81\xa1T\xa1q"] listen `shouldReturn` Left InvalidStreamFrame
    (length <$> readIORef observed) `shouldReturn` 2
    run [ack, "\x91" <> trade <> "\x00"] listen `shouldReturn` Left InvalidStreamFrame
    run [subscribed] listen `shouldReturn` Left InvalidStreamFrame

  it "bounds complete binary messages at one MiB" $ do
    let prefix = "\x91\x82\xa1T\xa3new\xa1x\xdb"  -- str32 follows the extra key.
        dataLength = 1024 * 1024 - BS.length prefix - 4
        message lastByte padding = prefix <> BS.pack [0, 15, 255, lastByte]
          <> BS.replicate (dataLength + padding) 65
        listen event _ = case event of
          B.Authenticated -> pure KeepSubscriptions
          B.UnknownEvent "new" _ -> pure StopSubscriptions
          _ -> fail "unexpected event"
        run frame = replayMarketData [optionLogin ++ [frame]] OptionIndicative [] 0 listen
    run (message 241 0) `shouldReturn` Right ()
    run (message 242 1) `shouldReturn` Left InvalidStreamFrame

  it "reports the last gap after exhausting the option reconnect budget" $ do
    let ack = "\x91\x82\xa1T\xacsubscription\xa6quotes\x91\xa3OPT"
    events <- newIORef []
    let listen event _ = modifyIORef' events (event :) >> pure KeepSubscriptions
    replayMarketData (repeat (optionLogin ++ [ack])) OptionIndicative [(Quotes, ["OPT"])] 1 listen
      `shouldReturn` Left StreamDisconnected
    (reverse <$> readIORef events) `shouldReturn`
      concat (replicate 2 [B.Authenticated, B.Acknowledged, B.PossibleGap])

  it "delivers symbol-less news under a wildcard" $ do
    let snapshot = "[{\"T\":\"subscription\",\"news\":[\"*\"]}]"
        article = "[{\"T\":\"n\",\"id\":42,\"headline\":\"Synthetic\",\"source\":\"test\","
          <> "\"created_at\":\"2026-03-02T15:00:00Z\",\"updated_at\":\"2026-03-02T15:00:01Z\"}]"
        listen event _ = case event of
          B.Authenticated -> pure KeepSubscriptions
          B.Acknowledged -> pure KeepSubscriptions
          B.DataEvent B.Matched (B.Article _) _ -> pure StopSubscriptions
          _ -> fail "unexpected news event"
    replayMarketData [[welcome, authenticated, snapshot, article]] StreamNews [(News, ["*"])] 0 listen
      `shouldReturn` Right ()

-- Each synthetic control is a one-element array containing a two-key map.
optionLogin :: [BS.ByteString]
optionLogin = ["\x91\x82\xa1T\xa7success\xa3msg\xa9\&connected",
               "\x91\x82\xa1T\xa7success\xa3msg\xad\&authenticated"]
