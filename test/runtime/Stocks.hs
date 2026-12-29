{-# LANGUAGE OverloadedStrings #-}

-- An external consumer. The Python peer supplies all wire expectations.
module Stocks (runStock) where

import Alpaca.Client
import Alpaca.MarketData.Common (Sort (Desc), Timeframe (Hours))
import Alpaca.MarketData.Stocks
import Alpaca.Models (PageToken (..))
import Control.Concurrent (forkIO, newEmptyMVar, putMVar, takeMVar)
import Data.Time (UTCTime (..), fromGregorian)
import System.Timeout (timeout)

runStock :: Credentials -> String -> String -> IO ()
runStock credentials operation scenario = do
  let auth = Just credentials
  client <- newHistoryClient auth
  let minimal = scenario == "minimal"
      symbol = "KI/P"
      symbols = [symbol, "NEW"]
      day = fromGregorian 2020 3 2
      history feed
        | minimal = defaultStockHistory
        | otherwise = StockHistory (Just (OnDate day))
            (Just (AtTime (UTCTime day 3600.123456789))) (Just 10000)
            (Just Desc) (Just (PageToken "start+/=%")) (Just NoMapping) (Just feed) (Just "EUR")
      modes = if minimal then [] else [Split, Dividend, SpinOff]
      options feed
        | minimal = defaultLatestOptions
        | otherwise = LatestOptions (Just feed) (Just "CAD")
      pages call = fmap length <$> fetchStock client call >>= print
      once call = fmap (const ()) <$> fetchStock client call >>= print
      trades = GetStockTrades 3 symbols (history Iex)
      venues = GetStockMetaExchanges (if minimal then Nothing else Just (Latest Iex))
  case operation of
    "StockAuctions" -> pages (GetStockAuctions 3 symbols (history Sip))
    "StockAuctionSingle" -> pages (GetStockAuctionSingle 3 symbol (history Sip))
    "StockBars" -> pages (GetStockBars 3 symbols (history Boats) (Hours 1) modes)
    "StockBarSingle" -> pages (GetStockBarSingle 3 symbol (history Iex) (Hours 1) modes)
    "StockQuotes" -> pages (GetStockQuotes 3 symbols (history Iex))
    "StockQuoteSingle" -> pages (GetStockQuoteSingle 3 symbol (history Sip))
    "StockTrades" -> pages trades
    "StockTradeSingle" -> pages (GetStockTradeSingle 3 symbol (history Boats))
    "StockLatestBars" -> once (GetStockLatestBars symbols (options (Latest Iex)))
    "StockLatestBarSingle" -> once (GetStockLatestBarSingle symbol (options (Latest Iex)))
    "StockLatestQuotes" -> once (GetStockLatestQuotes symbols (options DelayedSip))
    "StockLatestQuoteSingle" -> once (GetStockLatestQuoteSingle symbol (options Overnight))
    "StockLatestTrades" -> once (GetStockLatestTrades symbols (options Overnight))
    "StockLatestTradeSingle" -> once (GetStockLatestTradeSingle symbol (options DelayedSip))
    "StockSnapshots" -> once (GetStockSnapshots symbols (options DelayedSip))
    "StockSnapshotSingle" -> once (GetStockSnapshotSingle symbol (options (Latest Iex)))
    "StockMetaConditions" -> once (if minimal then GetStockMetaConditions TradeTick TapeA
                                  else GetStockMetaConditions QuoteTick TapeC)
    "StockMetaExchanges" -> once venues
    "RecentSIP" -> once (GetStockLatestTrades symbols (options (Latest Sip)))
    "InvalidAuction" -> pages (GetStockAuctions 1 symbols (history Iex))
    "MissingAuth" -> do
      anonymous <- newHistoryClient Nothing
      fmap length <$> fetchStock anonymous trades >>= print
    "Resume" -> do
      let filters = defaultStockHistory { stockAsOf = Just (AsOf day), stockLimit = Just 1
                                        , stockFeed = Just Iex }
      result <- fetchStock client (GetStockTrades 1 symbols filters)
      case result of
        Right [page] | Just next <- nextStockPage (pageToken page) filters ->
          pages (GetStockTrades 1 symbols next)
        _ -> fail "expected a resumable trade page"
    "CancelBody" -> do
      timeout 1000000 (fetchStock client venues) >>= print
      once venues
    "SharedBudget" -> do
      Right budget <- newHistoryBudget 120
      first <- newHistoryClientWithBudget budget auth
      second <- newHistoryClientWithBudget budget auth
      -- A quota response on one pool must also block another pool.
      fetchStock first venues >>= print
      timeout 100000 (fetchStock second trades) >>= print
      fmap length <$> fetchStock second trades >>= print
    "Concurrent" -> do
      done <- newEmptyMVar
      let fetch = fmap (const ()) <$> fetchStock client venues >>= putMVar done
      _ <- forkIO fetch
      _ <- forkIO fetch
      takeMVar done >>= print
      takeMVar done >>= print
    _ -> fail "unknown stock operation"
