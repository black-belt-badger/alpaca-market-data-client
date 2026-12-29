{-# LANGUAGE OverloadedStrings #-}

-- Separately linked consumer. Print only counts and public diagnostics.
module Main (main) where

import Alpaca.Client
import Alpaca.MarketData.Common
import Alpaca.MarketData.Crypto (CryptoLocation (Us))
import Alpaca.MarketData.Stocks (StockAdjustment (Split), StockFeed (Iex))
import Basic (runBasic)
import Data.List (stripPrefix)
import Events (runEvent)
import Stocks (runStock)
import System.Environment (getArgs)
import System.Timeout (timeout)

main :: IO ()
main = do
  [market, scenario] <- getArgs
  credentials <- either (const (fail "invalid test pair")) pure (mkCredentials "test-id" "test-secret")
  case (stripPrefix "Basic/" market, stripPrefix "Event/" market) of
    (Just operation, _) -> runBasic credentials operation scenario
    (_, Just operation) -> runEvent credentials operation scenario
    _ | market == "crypto" || market == "stock" -> bars credentials market scenario
      | otherwise -> runStock credentials market scenario

bars :: Credentials -> String -> String -> IO ()
bars credentials market scenario = do
  let query symbols = MarketQuery symbols Nothing Nothing (Just 1) (Just Asc) Nothing
      (auth, request) = case market of
        "stock" -> (Just credentials, StockBars (query ["AAPL","MSFT"]) Day [Split] (Just Iex))
        _ -> (Nothing, CryptoBars Us (query ["BTC/USD"]) Day)
      fetch client = fmap length <$> fetchBars client 3 request
  case scenario of
    "shared" -> do
      Right budget <- newHistoryBudget 120
      first <- newHistoryClientWithBudget budget auth
      second <- newHistoryClientWithBudget budget auth
      fetch first >>= print
      fetch second >>= print
    "cancel" -> do
      client <- newHistoryClient auth
      timeout 1000000 (fetch client) >>= print
      fetch client >>= print
    _ -> newHistoryClient auth >>= fetch >>= print
