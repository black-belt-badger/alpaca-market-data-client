{-# LANGUAGE OverloadedStrings #-}

-- Separately linked with only public modules. Log no data or cursor values.
module Basic (runBasic) where

import Data.Maybe (isJust)
import qualified Data.Text as Text
import Data.Time (UTCTime (..), fromGregorian)
import System.Timeout (timeout)

import Alpaca.Client
import Alpaca.MarketData.Common
import Alpaca.MarketData.Crypto
import Alpaca.MarketData.News
import Alpaca.MarketData.Options
import Alpaca.MarketData.Screener
import Alpaca.Models (PageToken (..))

runBasic :: Credentials -> String -> String -> IO ()
runBasic credentials operation scenario = do
  let auth = if scenario == "anonymous" then Nothing else Just credentials
  client <- newHistoryClient auth
  let minimal = scenario == "minimal"
      small = scenario == "small"
      cap = if scenario == "cap" then 1 else 3
      loc = case scenario of
        "us-1" -> Us1
        "eu-1" -> Eu1
        "us-2" -> Us2
        "bs-1" -> Bs1
        _ -> Us
      pairs = ["SUN/USD","ICE/EUR"]
      contracts
        | scenario == "one" = ["SUN260220P00005000"]
        | scenario == "hundred" = [Text.pack ("C" ++ show n) | n <- [1..100 :: Int]]
        | otherwise = ["SUN260220P00005000","SUN260220C00005000"]
      day = fromGregorian 2026 2 3
      since = Just (DateOnly day)
      untilTime = Just (AtUTC (UTCTime day 3600.123456789))
      token = Just (PageToken "start+/=%&")
      history ss limit
        | minimal = defaultHistory ss
        | small = (defaultHistory ss) {historyLimit = Just 1, historySort = Just Asc}
        | otherwise = HistoryQuery ss since untilTime (Just limit) (Just Desc) token
      frame = case scenario of
        "small" -> Minutes 1
        "minutes" -> Minutes 59
        "hour" -> Hours 1
        "day" -> Day
        "week" -> Week
        "month" -> Months 1
        "year" -> Months 12
        _ -> Hours 23
      feed
        | minimal = Nothing
        | scenario == "opra" = Just Opra
        | otherwise = Just Indicative
      snapshots
        | minimal = defaultSnapshotQuery
        | small = SnapshotQuery feed since (Just 1) Nothing
        | otherwise = SnapshotQuery feed untilTime (Just 1000) token
      filters
        | minimal = defaultChainFilters
        | small = defaultChainFilters {chainType = Just Call}
        | otherwise = ChainFilters (Just Put) (Just 4.25) (Just 5.5)
            (Just (fromGregorian 2026 2 20)) (Just day) (Just (fromGregorian 2026 3 1)) (Just "R&/+")
      chain n query = GetOptionChain n "A/Ł%?#" query filters
      content
        | minimal = NewsContent Nothing Nothing
        | small = NewsContent (Just False) (Just True)
        | scenario == "include" = NewsContent (Just True) Nothing
        | scenario == "exclude" = NewsContent Nothing (Just False)
        | scenario == "no-include" = NewsContent (Just False) Nothing
        | scenario == "only-content" = NewsContent Nothing (Just True)
        | scenario == "both" = NewsContent (Just True) (Just True)
        | scenario == "neither" = NewsContent (Just False) (Just False)
        | otherwise = NewsContent (Just True) (Just False)
      news = GetNews cap (history (if minimal then [] else ["SUN","ICE"]) 50) content
      once call = fmap (const ()) <$> fetchBasic client call >>= print
      pages cursor call = fmap (map (isJust . cursor)) <$> fetchBasic client call >>= print
  case operation of
    "CryptoBars" -> pages cryptoPageToken (GetCryptoBars cap loc (history pairs 10000) frame)
    "CryptoQuotes" -> pages cryptoPageToken (GetCryptoQuotes cap loc (history pairs 10000))
    "CryptoTrades" -> pages cryptoPageToken (GetCryptoTrades cap loc (history pairs 10000))
    "CryptoLatestBars" -> once (GetCryptoLatestBars loc pairs)
    "CryptoLatestOrderbooks" -> once (GetCryptoLatestOrderbooks loc pairs)
    "CryptoLatestQuotes" -> once (GetCryptoLatestQuotes loc pairs)
    "CryptoLatestTrades" -> once (GetCryptoLatestTrades loc pairs)
    "CryptoSnapshots" -> once (GetCryptoSnapshots loc pairs)
    "optionBars" -> pages optionPageToken (GetOptionBars cap (history contracts 10000) frame)
    "OptionTrades" -> pages optionPageToken (GetOptionTrades cap (history contracts 10000))
    "OptionLatestQuotes" -> once (GetOptionLatestQuotes contracts feed)
    "OptionLatestTrades" -> once (GetOptionLatestTrades contracts feed)
    "OptionSnapshots" -> pages optionNextToken (GetOptionSnapshots cap contracts snapshots)
    "OptionChain" -> pages optionNextToken (chain cap snapshots)
    "OptionMetaConditions" -> once (GetOptionMetaConditions (if minimal then OptionTradeTick else OptionQuoteTick))
    "OptionMetaExchanges" -> once GetOptionMetaExchanges
    "News" -> pages nextNewsToken news
    "MostActives"
      | minimal -> once (GetMostActives Nothing Nothing)
      | small -> once (GetMostActives (Just ByVolume) (Just 1))
      | otherwise -> once (GetMostActives (Just ByTrades) (Just 100))
    "Movers"
      | minimal -> once (GetMovers Stocks Nothing)
      | small -> once (GetMovers Stocks (Just 1))
      | otherwise -> once (GetMovers Crypto (Just 50))
    "Resume" -> do
      Right [page] <- fetchBasic client (chain 1 snapshots)
      Just resumed <- pure (nextSnapshotPage page snapshots)
      pages optionNextToken (chain 1 resumed)
    "Invalid" -> once (GetOptionLatestTrades (replicate 101 "SUN") feed)
    "Cancel" -> do
      timeout 1000000 (fetchBasic client news) >>= print
      pages nextNewsToken news
    "Budget" -> do
      Right budget <- newHistoryBudget 120
      first <- newHistoryClientWithBudget budget auth
      second <- newHistoryClientWithBudget budget auth
      fetchBasic first GetOptionMetaExchanges >>= print
      timeout 100000 (fetchBasic second news) >>= print
      fmap (const ()) <$> fetchStock second (GetStockMetaExchanges Nothing) >>= print
    _ -> fail "unknown Basic operation"
