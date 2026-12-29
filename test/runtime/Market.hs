{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Alpaca.Client
import Alpaca.MarketData.EventContracts (TakerSide (No))
import qualified Alpaca.Streaming.Events as E
import Alpaca.Streaming.MarketData (StreamChannel (..))
import qualified Alpaca.Streaming.News as N
import qualified Alpaca.Streaming.Options as O
import Alpaca.Streaming.Session (SubscriptionState, acknowledgedSubscriptions)
import qualified Alpaca.Streaming.WebSocket as B
import Control.Concurrent (forkIO, myThreadId, rtsSupportsBoundThreads, threadDelay)
import Control.Exception (AsyncException (ThreadKilled), throwTo, try)
import Control.Monad (unless, void, when)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef, writeIORef)
import Data.List (isPrefixOf)
import qualified Data.Map.Strict as Map
import qualified Data.Set as Set
import Data.Text (Text)
import Data.Time (UTCTime)
import System.Environment (getArgs)

main :: IO ()
main = do
  credentials <- either (const (fail "test credentials")) pure
    (mkCredentials "synthetic" "synthetic")
  args <- getArgs
  case args of
    [] -> offline credentials
    [feedName, scenario] -> do
      (feed, symbol, channels, expected) <- market feedName
      let run target budget = streamMarketData credentials feed target budget
          selection = [(channel, [symbol]) | channel <- channels]
      case scenario of
        "matrix" -> do
          remaining <- newIORef ("unsolicited" : expected ++ ["future"])
          book <- newIORef Nothing
          result <- run selection 0 $ \event _ ->
            case event of
              B.Authenticated -> putStrLn "auth" >> pure KeepSubscriptions
              B.Acknowledged -> putStrLn "ack" >> pure KeepSubscriptions
              _ -> do
                name <- case event of
                  B.UnknownEvent "new" _ -> pure "future"
                  B.DataEvent B.Unsolicited _ _ -> pure "unsolicited"
                  B.DataEvent B.Matched payload _ -> describePayload book payload
                  _ -> fail "unexpected matrix event"
                pending <- atomicModifyIORef' remaining $ \names -> case names of
                  expectedName : rest | expectedName == name -> (rest, Just rest)
                  _ -> (names, Nothing)
                case pending of
                  Nothing -> fail ("unexpected " ++ name)
                  Just rest -> putStrLn name >>
                    pure (if null rest then StopSubscriptions else KeepSubscriptions)
          print result
          readIORef remaining >>= \rest -> unless (null rest) (fail "incomplete matrix")
        "update" -> trackUpdates (run [(Trades, ["AAPL"]), (Bars, ["AAPL"])] 1)
        "options-reconnect" -> do
          acks <- newIORef (0 :: Int)
          let next = [(Quotes, ["OPT-NEXT"]), (Trades, [symbol])]
          result <- run selection 1 $ \event state -> case event of
            B.Authenticated -> putStrLn "auth" >> pure KeepSubscriptions
            B.Acknowledged -> do
              first <- atomicModifyIORef' acks (\n -> (n + 1, n == 0))
              let snapshot = Map.fromList [("quotes", Set.singleton (if first then symbol else "OPT-NEXT")),
                                           ("trades", Set.singleton symbol)]
              unless (acknowledgedSubscriptions state == snapshot) (fail "incomplete option snapshot")
              if first
                then putStrLn "ack-old" >> pure (ReplaceSubscriptions next)
                else putStrLn "ack-restored" >> pure StopSubscriptions
            B.PossibleGap -> do
              unless (Map.null (acknowledgedSubscriptions state)) (fail "stale option snapshot")
              putStrLn "gap"
              pure KeepSubscriptions
            _ -> fail "unexpected option recovery event"
          print result
        _ | "drop-" `isPrefixOf` scenario -> do
          acks <- newIORef (0 :: Int)
          let budget = if "drop-tls-" `isPrefixOf` scenario then 2 else 1
          result <- run [(Bars, ["AAPL"])] budget $ \event state -> case event of
            B.Authenticated -> putStrLn "auth" >> pure KeepSubscriptions
            B.Acknowledged -> do
              first <- atomicModifyIORef' acks (\n -> (n + 1, n == 0))
              let active = Map.lookup "bars" (acknowledgedSubscriptions state)
              if first && active == Just (Set.singleton "AAPL")
                then putStrLn "ack-old" >> pure (ReplaceSubscriptions [(Bars, ["MSFT"])])
                else if not first && active == Just (Set.singleton "MSFT")
                  then putStrLn "ack-restored" >> pure StopSubscriptions
                  else fail "unexpected snapshot after transport drop"
            B.PossibleGap -> putStrLn "gap" >> pure KeepSubscriptions
            _ -> fail "unexpected drop event"
          print result
        "cancel" -> do
          caller <- myThreadId
          let target = if feed == StockIex then [(Bars, [symbol])] else selection
          cancelled <- try $ run target 2 $ \event _ -> case event of
            B.Acknowledged -> do
              busy <- if feed == StockIex
                then streamBars credentials feed [symbol] 0 (const (fail "competing callback"))
                else run target 0 (\_ _ -> fail "competing callback")
              unless (busy == Left StreamAlreadyRunning) (fail "second live call entered")
              void (forkIO (threadDelay 300000 >> throwTo caller ThreadKilled))
              pure KeepSubscriptions
            B.Authenticated -> pure KeepSubscriptions
            _ -> fail "callback after cancellation"
          case cancelled of
            Left ThreadKilled -> putStrLn "cancelled and released"
            _ -> fail "cancellation did not propagate"
          run target 0 (\event _ -> pure $ if event == B.Acknowledged
            then StopSubscriptions else KeepSubscriptions) >>= print
        _ -> run (if feed == StockIex then [(Bars, [symbol])] else selection) 1 (\event _ -> case event of
               B.Authenticated -> pure KeepSubscriptions
               B.PossibleGap -> putStrLn "gap" >> pure StopSubscriptions
               _ -> fail "unexpected callback on failing connection") >>= print
      getLine >>= \line -> unless (line == "closed") (fail "missing peer confirmation")
    _ -> fail "unexpected arguments"

offline :: Credentials -> IO ()
offline credentials = do
  let run feed channels = streamMarketData credentials feed channels 0
        (\_ _ -> fail "unexpected live callback")
  run OptionIndicative [(Quotes, ["*"])] >>= \result ->
    unless (result == Left InvalidStreamRequest) (fail "option limit validation")
  run OptionOpra [(Quotes, ["XYZ"])] >>= \result ->
    unless (result == Left InvalidStreamRequest) (fail "scope validation")
  unless rtsSupportsBoundThreads $
    mapM_ (\(feed, channels) -> run feed channels >>= \result ->
      unless (result == Left StreamRequiresThreadedRuntime) (fail "runtime validation")
      ) [(StockDelayedSip, [(Trades, ["AAPL"])]), (OptionIndicative, [(Quotes, ["OPT"])]),
         (StreamNews, [(News, ["*"])]), (StreamKalshi, [(Trades, ["Case-2.A"])])]
  let frames = ["[{\"T\":\"success\",\"msg\":\"connected\"}]",
                "[{\"T\":\"success\",\"msg\":\"authenticated\"}]",
                "[{\"T\":\"subscription\",\"trades\":[\"AAPL\"]}]"]
  replayMarketData [frames] StockDelayedSip [(Trades, ["AAPL"])] 0
    (\event _ -> case event of
      B.Authenticated -> pure KeepSubscriptions
      B.Acknowledged -> pure StopSubscriptions
      _ -> fail "unexpected replay event") >>= print
  let binary = ["\x91\x82\xa1T\xa7success\xa3msg\xa9\&connected",
                "\x91\x82\xa1T\xa7success\xa3msg\xad\&authenticated",
                "\x91\x82\xa1T\xacsubscription\xa6quotes\x91\xa3OPT"]
  replayMarketData [binary] OptionIndicative [(Quotes, ["OPT"])] 0
    (\event _ -> case event of
      B.Authenticated -> pure KeepSubscriptions
      B.Acknowledged -> pure StopSubscriptions
      _ -> fail "unexpected binary replay event") >>= print

market :: String -> IO (StreamFeed, Text, [StreamChannel], [String])
market feed = case feed of
  "iex" -> stock StockIex
  "delayed" -> stock StockDelayedSip
  "overnight" -> stock StockOvernight
  "us" -> crypto CryptoUs
  "us-1" -> crypto CryptoUs1
  "eu-1" -> crypto CryptoEu1
  "test" -> pure (StreamTest, "FAKEPACA", [Trades, Quotes, Bars],
    ["stock-trade", "stock-quote", "minute", "correction", "cancel", "trade-error"])
  "options" -> pure (OptionIndicative, "OPT", [Trades, Quotes],
    ["option-trade", "option-quote", "option-quote", "option-whole-second"])
  "news" -> pure (StreamNews, "AAPL", [News], ["news", "revision"])
  "kalshi" -> pure (StreamKalshi, "Case-2.A", [Trades, Quotes],
    ["kalshi-trade", "kalshi-quote", "unsolicited"])
  _ -> fail "invalid market fixture"
  where
    stock f = pure (f, "AAPL", [Trades, Quotes, Bars, DailyBars, UpdatedBars, Statuses, Lulds, Imbalances],
      ["stock-trade", "stock-quote", "minute", "daily", "updated", "status", "luld",
       "imbalance", "correction", "cancel", "trade-error"])
    crypto f = pure (f, "BTC/USD", [Trades, Quotes, Bars, DailyBars, UpdatedBars, Orderbooks],
      ["crypto-trade", "crypto-quote", "minute", "daily", "updated", "reset", "delta"])

describePayload :: IORef (Maybe E.Orderbook) -> B.Payload -> IO String
describePayload book payload = case payload of
  B.Market marketPayload -> describe book marketPayload
  B.OptionTradeData tick
    | O.optionTradePrice tick == 3.125 && O.optionTradeTime tick == stamp -> pure "option-trade"
  B.OptionQuoteData tick
    | O.optionQuoteAskSize tick == 5 && O.optionQuoteTime tick == stamp -> pure "option-quote"
    | O.optionQuoteAskSize tick == 5 && O.optionQuoteTime tick == read "2026-03-02 15:00:00 UTC" ->
        pure "option-whole-second"
  B.Article article
    | N.streamingNewsId article == 42 && N.streamingNewsCreatedAt article == stamp
      && N.streamingNewsSymbols article == ["MSFT", "AAPL"] ->
        case N.streamingNewsContent article of
          Just "" | N.streamingNewsUpdatedAt article == stamp -> pure "news"
          Just "<p>Synthetic</p>"
            | N.streamingNewsUpdatedAt article == read "2026-03-02 15:00:01.123456789 UTC" ->
                pure "revision"
          _ -> fail "unexpected news revision"
  _ -> fail "unexpected feed payload"

stamp :: UTCTime
stamp = read "2026-03-02 15:00:00.123456789 UTC"

describe :: IORef (Maybe E.Orderbook) -> E.MarketPayload -> IO String
describe book payload = case payload of
  E.StockTradeEvent trade | E.stockTradeId trade == 71 && E.stockTradeTime trade == stamp ->
    pure "stock-trade"
  E.StockQuoteEvent quote | E.stockQuoteBidSize quote == 2 -> pure "stock-quote"
  E.CryptoTradeEvent trade | E.cryptoTradeSize trade == 0.125 && E.cryptoTradeTime trade == stamp ->
    pure "crypto-trade"
  E.CryptoQuoteEvent quote | E.cryptoQuoteBidSize quote == 0.125 -> pure "crypto-quote"
  E.StockBarEvent kind bar | E.barVolume bar == 7 -> pure (barKind kind)
  E.CryptoBarEvent kind bar | E.barVolume bar == 0.125 && E.barTradeCount bar == Just 0 ->
    pure (barKind kind)
  E.StockStatusEvent status | E.statusCode status == "H" -> pure "status"
  E.StockLuldEvent luld | E.luldLower luld == 3 -> pure "luld"
  E.StockImbalanceEvent imbalance | E.imbalancePrice imbalance == 3.125 -> pure "imbalance"
  E.StockCorrectionEvent correction
    | E.correctionOriginalId correction == 71 && E.correctionCorrectedId correction == 72 ->
        pure "correction"
  E.StockCancelErrorEvent cancel | E.cancelTradeId cancel == 72 -> case E.cancelAction cancel of
    "C" -> pure "cancel"
    "E" -> pure "trade-error"
    _ -> fail "bad trade action"
  E.CryptoOrderbookEvent update -> do
    previous <- readIORef book
    next <- either (const (fail "order book update")) pure (E.applyOrderbook previous update)
    writeIORef book (Just next)
    case previous of
      Nothing | E.bookBids next == Map.fromList [(3, 0.125), (2, 0.25)] -> pure "reset"
      Just _ | E.bookBids next == Map.singleton 2 0.5 -> pure "delta"
      _ -> fail "unexpected book levels"
  E.KalshiTradeEvent trade
    | E.kalshiYesPrice trade == 0.735 && E.kalshiTradeSize trade == 0.625
      && E.kalshiTradeTime trade == stamp && E.kalshiTakerSide trade == No ->
        pure "kalshi-trade"
  E.KalshiQuoteEvent quote
    | map (\level -> (E.outcomePrice level, E.outcomeSize level))
          [E.kalshiYesBid quote, E.kalshiYesAsk quote, E.kalshiNoBid quote, E.kalshiNoAsk quote]
        == [(0, 0), (0.735, 2.625), (0.265, 2.625), (0.28, 1.125)] -> pure "kalshi-quote"
  _ -> fail "unexpected typed payload"
  where
    barKind E.MinuteBar = "minute"
    barKind E.DailyBar = "daily"
    barKind E.UpdatedBar = "updated"

trackUpdates :: ((B.SessionEvent -> SubscriptionState -> IO SubscriptionControl)
                 -> IO (Either StreamFailure ())) -> IO ()
trackUpdates run = do
  acknowledgements <- newIORef (0 :: Int)
  result <- run $ \event state -> case event of
    B.Authenticated -> putStrLn "auth" >> pure KeepSubscriptions
    B.Acknowledged -> do
      count <- atomicModifyIORef' acknowledgements (\n -> (n + 1, n))
      case count of
        0 -> checkTrades state ["AAPL"] >> putStrLn "ack-old" >>
          pure (ReplaceSubscriptions [(Trades, ["MSFT"]), (Bars, ["AAPL"])])
        1 -> checkTrades state [] >> putStrLn "ack-removal" >> pure KeepSubscriptions
        2 -> checkTrades state ["NVDA"] >> putStrLn "ack-new" >> pure KeepSubscriptions
        3 -> checkTrades state ["NVDA"] >> putStrLn "ack-restored" >> pure StopSubscriptions
        _ -> fail "extra acknowledgement"
    B.DataEvent B.Matched (B.Market (E.StockTradeEvent trade)) _
      | E.stockTradeSymbol trade == "AAPL" -> putStrLn "old trade" >> pure KeepSubscriptions
    B.UpdateRejected SymbolLimitExceeded -> checkTrades state [] >> putStrLn "limit" >>
      pure (ReplaceSubscriptions [(Trades, ["NVDA"]), (Bars, ["AAPL"])])
    B.PossibleGap -> do
      unless (Map.null (acknowledgedSubscriptions state)) (fail "stale snapshot after gap")
      putStrLn "gap"
      pure KeepSubscriptions
    _ -> fail "unexpected update event"
  print result
  where
    checkTrades state symbols = do
      let snapshot = acknowledgedSubscriptions state
          actual = Map.findWithDefault Set.empty "trades" snapshot
      unless (actual == Set.fromList symbols) (fail "bad confirmed trades")
      when (Map.lookup "bars" snapshot /= Just (Set.singleton "AAPL")) (fail "lost bars")
