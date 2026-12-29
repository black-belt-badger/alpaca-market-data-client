{-# LANGUAGE OverloadedStrings #-}

-- A downstream executable. Only the test linker redirects name resolution.
module Main (main) where

import Alpaca.Client
import Alpaca.Streaming.Events (barSymbol)
import Control.Concurrent (rtsSupportsBoundThreads)
import Control.Monad (forM_, unless)
import System.Environment (getArgs)
import System.IO.Error (tryIOError)

main :: IO ()
main = do
  putStrLn (if rtsSupportsBoundThreads then "threaded" else "default")
  credentials <- either (const (fail "invalid test tokens")) pure
    (mkCredentials "synthetic" "synthetic")
  args <- getArgs
  case args of
    [] -> offline credentials
    [market, scenario] -> do
      (feed, symbol) <- case market of
        "stock" -> pure (StockIex, "AAPL")
        "crypto" -> pure (CryptoUs, "BTC/USD")
        "test" -> pure (StreamTest, "FAKEPACA")
        _ -> fail "unknown market"
      let listener Subscribed = do
            putStrLn "Subscribed"
            case scenario of
              "ack" -> pure Stop
              "throw" -> ioError (userError "listener")
              _ -> pure Continue
          listener (MinuteBarReceived bar) = do
            unless (barSymbol bar == symbol) (fail "wrong bar")
            putStrLn "bar"
            pure Stop
          listener PossibleGap = fail "unexpected gap"
      result <- tryIOError (streamBars credentials feed [symbol] 2 listener)
      case result of
        Left err | err == userError "listener" -> putStrLn "listener exception"
        Left err -> ioError err
        Right outcome -> print outcome
      -- Keep the process alive until the peer has observed socket teardown.
      getLine >>= \line -> unless (line == "closed") (fail "missing peer confirmation")
    _ -> fail "unexpected arguments"

offline :: Credentials -> IO ()
offline credentials = do
  let noEvent _ = fail "unexpected callback"
      check feed symbols budget expected = do
        result <- streamBars credentials feed symbols budget noEvent
        unless (result == Left expected) (fail (show result))
  forM_ [ (StockSip, ["AAPL"], 0), (StockIex, [], 0), (CryptoUs, ["*"], 0)
        , (StockIex, ["AAPL", "AAPL"], 0), (StreamTest, ["bad symbol"], 1)
        , (StockIex, ["AAPL"], -1), (StockIex, ["AAPL"], 6)
        ] $ \(feed, symbols, budget) -> check feed symbols budget InvalidStreamRequest
  unless rtsSupportsBoundThreads $ do
    check StockIex ["AAPL"] 0 StreamRequiresThreadedRuntime
    forM_ [(StockIex, "AAPL"), (CryptoUs, "BTC/USD"), (StreamTest, "FAKEPACA")] $
      \(feed, symbol) -> check feed [symbol] 2 StreamRequiresThreadedRuntime
  let frames = [ "[{\"T\":\"success\",\"msg\":\"connected\"}]"
               , "[{\"T\":\"success\",\"msg\":\"authenticated\"}]"
               , "[{\"T\":\"subscription\",\"bars\":[\"AAPL\"]}]"
               , "[{\"T\":\"b\",\"S\":\"AAPL\",\"t\":\"2026-03-02T15:00:00Z\",\"o\":3,\"h\":5,\"l\":2,\"c\":4,\"v\":7}]"
               ]
      replay listener = replayStream [frames] StockIex ["AAPL"] 2 listener
  replay (\event -> print event >> pure Stop) >>= print
  replay (\event -> case event of
    Subscribed -> putStrLn "Subscribed" >> pure Continue
    MinuteBarReceived _ -> putStrLn "bar" >> pure Stop
    PossibleGap -> fail "unexpected gap") >>= print
