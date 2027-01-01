{-# LANGUAGE GADTs #-}

-- | REST requests, replay inputs and typed results. These types are
-- also available from "Alpaca.Client.History" and "Alpaca.Client".
module Alpaca.Client.History.Types
  ( HistoryRequest (..), StockCall (..), BasicCall (..), EventCall (..)
  , HistoryError (..), RateLimit (..), HistoryReply (..)
  ) where

import Data.ByteString (ByteString)
import Data.Text (Text)
import Network.HTTP.Types (ResponseHeaders)

import Alpaca.MarketData.Common (HistoryQuery, MarketQuery, Timeframe)
import Alpaca.MarketData.CorporateActions (ActionPage, ActionQuery)
import Alpaca.MarketData.Crypto
  ( CryptoBar, CryptoLatest, CryptoLocation, CryptoPage, CryptoQuote
  , CryptoSnapshot, CryptoTrade, Orderbook )
import Alpaca.MarketData.EventContracts
  ( CatalogPage, CatalogQuery, Categories, Contract, ContractFilters, Event
  , EventBar, EventFilters, EventHistory, EventLatest, EventPage, EventQuote
  , EventSnapshot, EventTrade, Exchange, Series, SeriesFilters )
import Alpaca.MarketData.News (NewsContent, NewsPage)
import Alpaca.MarketData.Options
  ( ChainFilters, OptionBar, OptionConditions, OptionExchanges, OptionFeed
  , OptionLatest, OptionPage, OptionQuote, OptionSnapshots, OptionTick
  , OptionTrade, SnapshotQuery )
import Alpaca.MarketData.Screener (MarketType, MostActives, Movers, Ranking)
import Alpaca.MarketData.Stocks
  ( DailyAuctions, LatestFeed, LatestOptions, LatestStock, LatestStocks
  , SingleStockPage, StockAdjustment, StockBar, StockConditions, StockExchanges
  , StockFeed, StockHistory, StockPage, StockQuote, StockSnapshot, StockSnapshots
  , StockTrade, Tape, TickType )

-- | All filters, including feed and adjustments, apply to every page.
data HistoryRequest
  = StockBars MarketQuery Timeframe [StockAdjustment] (Maybe StockFeed)
    -- ^ US equities by query and interval. Empty adjustments and 'Nothing'
    -- omit those filters. The provider chooses the default feed and checks access.
  | CryptoBars CryptoLocation MarketQuery Timeframe
    -- ^ Crypto bars at a venue, with the supplied query and interval.
    -- Public history can be read without credentials.
  deriving (Eq)

-- | Hide query values, including opaque page tokens.
instance Show HistoryRequest where
  show StockBars {} = "StockBars <redacted>"
  show CryptoBars {} = "CryptoBars <redacted>"

-- | A US stock GET and its result type. Use with @fetchStock@ or
-- @replayStock@ in "Alpaca.Client.History". Import "Alpaca.MarketData.Stocks"
-- for filters and response fields. History takes a positive maximum number
-- of pages first. The optional limit in 'StockHistory' counts observations
-- across all symbols on each page. Latest, snapshot and metadata calls
-- take one turn and return one result.
data StockCall a where
  -- | Daily opening and closing auctions by symbol. SIP only.
  GetStockAuctions :: Int -> [Text] -> StockHistory -> StockCall [StockPage DailyAuctions]
  -- | Auction days for one symbol. SIP only.
  GetStockAuctionSingle :: Int -> Text -> StockHistory -> StockCall [SingleStockPage DailyAuctions]
  -- | Stock-specific bars with currency and mapping. An empty list
  -- omits adjustment. Otherwise the modes share one query key.
  GetStockBars :: Int -> [Text] -> StockHistory -> Timeframe -> [StockAdjustment]
               -> StockCall [StockPage StockBar]
  -- | A flat bar array per page with the returned symbol.
  GetStockBarSingle :: Int -> Text -> StockHistory -> Timeframe -> [StockAdjustment]
                    -> StockCall [SingleStockPage StockBar]
  -- | Bid and ask quotes grouped by symbol.
  GetStockQuotes :: Int -> [Text] -> StockHistory -> StockCall [StockPage StockQuote]
  -- | Quotes for one symbol with ordered condition flags.
  GetStockQuoteSingle :: Int -> Text -> StockHistory -> StockCall [SingleStockPage StockQuote]
  -- | Prints grouped by symbol, including trade updates.
  GetStockTrades :: Int -> [Text] -> StockHistory -> StockCall [StockPage StockTrade]
  -- | Prints and trade updates for one symbol.
  GetStockTradeSingle :: Int -> Text -> StockHistory -> StockCall [SingleStockPage StockTrade]
  -- | Most recent minute bar for each available symbol.
  GetStockLatestBars :: [Text] -> LatestOptions -> StockCall (LatestStocks StockBar)
  -- | Most recent minute bar for one symbol.
  GetStockLatestBarSingle :: Text -> LatestOptions -> StockCall (LatestStock StockBar)
  -- | Most recent quote for each available symbol.
  GetStockLatestQuotes :: [Text] -> LatestOptions -> StockCall (LatestStocks StockQuote)
  -- | Most recent quote for one symbol.
  GetStockLatestQuoteSingle :: Text -> LatestOptions -> StockCall (LatestStock StockQuote)
  -- | Most recent eligible trade for each available symbol.
  GetStockLatestTrades :: [Text] -> LatestOptions -> StockCall (LatestStocks StockTrade)
  -- | Most recent eligible trade for one symbol.
  GetStockLatestTradeSingle :: Text -> LatestOptions -> StockCall (LatestStock StockTrade)
  -- | A map of available snapshots keyed directly by symbol.
  GetStockSnapshots :: [Text] -> LatestOptions -> StockCall StockSnapshots
  -- | A flat snapshot. Its tick and bar components may be absent.
  GetStockSnapshotSingle :: Text -> LatestOptions -> StockCall StockSnapshot
  -- | Condition descriptions for the selected tick type and tape.
  GetStockMetaConditions :: TickType -> Tape -> StockCall StockConditions
  -- | Exchange descriptions for the selected feed.
  GetStockMetaExchanges :: Maybe LatestFeed -> StockCall StockExchanges

-- | Hide all request arguments, including any continuation token.
instance Show (StockCall a) where
  show _ = "StockCall <redacted>"

-- | Crypto, option, news and screener GETs for @fetchBasic@ and @replayBasic@
-- in "Alpaca.Client.History". Supply raw symbols and path segments. Each
-- list result takes a positive maximum page count first, independent of
-- the per-page limit. All other results take one request.
--
-- Use "Alpaca.MarketData.Common" for history windows and intervals and the
-- corresponding API family module for inputs and typed observations.
-- Select the indicative feed explicitly for Basic option data where
-- available. A feed selector does not establish entitlement.
data BasicCall a where
  -- | Historical bars by pair, including fractional volume and zero-trade bars.
  GetCryptoBars :: Int -> CryptoLocation -> HistoryQuery -> Timeframe
                -> BasicCall [CryptoPage CryptoBar]
  -- | Historical bid and ask prices and sizes by pair.
  GetCryptoQuotes :: Int -> CryptoLocation -> HistoryQuery -> BasicCall [CryptoPage CryptoQuote]
  -- | Historical prints with trade IDs and taker sides.
  GetCryptoTrades :: Int -> CryptoLocation -> HistoryQuery -> BasicCall [CryptoPage CryptoTrade]
  -- | Latest minute bar for each available pair.
  GetCryptoLatestBars :: CryptoLocation -> [Text] -> BasicCall (CryptoLatest CryptoBar)
  -- | Ordered bid and ask levels. Either side can be empty.
  GetCryptoLatestOrderbooks :: CryptoLocation -> [Text] -> BasicCall (CryptoLatest Orderbook)
  -- | Latest quote for each available pair.
  GetCryptoLatestQuotes :: CryptoLocation -> [Text] -> BasicCall (CryptoLatest CryptoQuote)
  -- | Latest trade for each available pair.
  GetCryptoLatestTrades :: CryptoLocation -> [Text] -> BasicCall (CryptoLatest CryptoTrade)
  -- | Optional ticks and bars by pair, without pagination.
  GetCryptoSnapshots :: CryptoLocation -> [Text] -> BasicCall (CryptoLatest CryptoSnapshot)
  -- | Historical bars by contract, with optional currency. No feed selector.
  GetOptionBars :: Int -> HistoryQuery -> Timeframe -> BasicCall [OptionPage OptionBar]
  -- | Historical prints by contract. Use older history on Basic.
  GetOptionTrades :: Int -> HistoryQuery -> BasicCall [OptionPage OptionTrade]
  -- | Most recent quote per available contract.
  GetOptionLatestQuotes :: [Text] -> Maybe OptionFeed -> BasicCall (OptionLatest OptionQuote)
  -- | Most recent trade per available contract.
  GetOptionLatestTrades :: [Text] -> Maybe OptionFeed -> BasicCall (OptionLatest OptionTrade)
  -- | Snapshots for up to 100 contracts, with optional Greeks and volatility.
  GetOptionSnapshots :: Int -> [Text] -> SnapshotQuery -> BasicCall [OptionSnapshots]
  -- | Snapshots by contract for one underlying, with inclusive chain filters.
  GetOptionChain :: Int -> Text -> SnapshotQuery -> ChainFilters -> BasicCall [OptionSnapshots]
  -- | Trade or quote condition codes. Options take no tape.
  GetOptionMetaConditions :: OptionTick -> BasicCall OptionConditions
  -- | Option exchange code descriptions.
  GetOptionMetaExchanges :: BasicCall OptionExchanges
  -- | News by update time. An empty symbol list omits the symbol filter.
  GetNews :: Int -> HistoryQuery -> NewsContent -> BasicCall [NewsPage]
  -- | Rank stocks by volume or trade count, with an optional top count (1–100).
  GetMostActives :: Maybe Ranking -> Maybe Int -> BasicCall MostActives
  -- | Stock or crypto gainers and losers, with an optional count per side (1–50).
  GetMovers :: MarketType -> Maybe Int -> BasicCall Movers

-- | Hide all request arguments, including any continuation token.
instance Show (BasicCall a) where
  show _ = "BasicCall <redacted>"

-- | Event contract and corporate action REST GETs for @fetchEvent@ and
-- @replayEvent@ in "Alpaca.Client.History". Import "Alpaca.MarketData.EventContracts"
-- or "Alpaca.MarketData.CorporateActions" for queries and result fields.
-- Supply raw, case-sensitive values. List results take a positive page
-- budget first, independent of the query's per-page limit.
data EventCall a where
  -- | Historical YES prices and volume at the supplied interval.
  GetEventContractBars :: Int -> EventHistory -> Timeframe -> EventCall [EventPage EventBar]
  -- | Historical bids and asks for both YES and NO.
  GetEventContractQuotes :: Int -> EventHistory -> EventCall [EventPage EventQuote]
  -- | Historical YES prices with the taker's outcome recorded separately.
  GetEventContractTrades :: Int -> EventHistory -> EventCall [EventPage EventTrade]
  -- | Latest bar per available contract.
  GetEventContractLatestBars :: Exchange -> [Text] -> EventCall (EventLatest EventBar)
  -- | Latest quote per contract, including zero prices and sizes.
  GetEventContractLatestQuotes :: Exchange -> [Text] -> EventCall (EventLatest EventQuote)
  -- | Latest trade per available contract.
  GetEventContractLatestTrades :: Exchange -> [Text] -> EventCall (EventLatest EventTrade)
  -- | Sparse snapshots. Symbols and individual components can be absent.
  GetEventContractSnapshots :: Exchange -> [Text] -> EventCall (EventLatest EventSnapshot)
  -- | Categories and their tags. An empty list omits the exchange filter.
  ListEventContractCategories :: [Exchange] -> EventCall Categories
  -- | Discover series by exchange, symbol, category and exact tags.
  ListEventContractSeries :: Int -> CatalogQuery SeriesFilters -> EventCall [CatalogPage Series]
  -- | Discover events, optionally including their contracts.
  ListEventContractEvents :: Int -> CatalogQuery EventFilters -> EventCall [CatalogPage Event]
  -- | Discover contracts by parent, lifecycle and settlement cutoff.
  ListEventContractContracts :: Int -> CatalogQuery ContractFilters -> EventCall [CatalogPage Contract]
  -- | Groups of actions selected by IDs or filters on processing dates
  -- and securities. Even processed actions can lack an ex-date or CUSIP.
  GetCorporateActions :: Int -> ActionQuery -> EventCall [ActionPage]

-- | Hide all request arguments, including any continuation token.
instance Show (EventCall a) where
  show _ = "EventCall <redacted>"

-- | No exceptions, credentials, response bodies or tokens are exposed here.
data HistoryError
  = InvalidHistoryRequest Text -- ^ Invalid filters, budget or encoded target.
  | MissingHistoryCredentials -- ^ A live call outside crypto history needs a key pair.
  | HistoryTimeout -- ^ The per-request transport deadline expired.
  | HistoryTransportError -- ^ Connection, protocol or content coding failure.
  | HistoryStatus Int -- ^ A final HTTP status other than 200 or 429.
  | RateLimited RateLimit -- ^ HTTP 429 with the available quota fields.
  | HistoryBodyTooLarge -- ^ The encoded or decoded response exceeded 8 MiB.
  | MalformedHistoryPage -- ^ The 200 response failed the selected schema.
  | RepeatedPageToken -- ^ A cursor repeated within this call, including its initial cursor.
  | MissingReplayPage -- ^ No supplied reply for a required request.
  deriving (Eq, Show)

-- | Final HTTP status, response headers and strict body after content
-- decoding. Replay does not decompress or make network requests.
data HistoryReply = HistoryReply Int ResponseHeaders ByteString
  -- ^ Supply one reply per GET, including each continuation.

-- | Per-minute quota and absolute Unix reset in seconds. Missing or
-- malformed fields are 'Nothing'.
data RateLimit = RateLimit
  { requestsPerMinute :: Maybe Integer -- ^ Advertised request limit per minute.
  , requestsRemaining :: Maybe Integer -- ^ Requests left in this window.
  , resetEpochSeconds :: Maybe Integer -- ^ Reset instant in seconds since the Unix epoch, UTC.
  } deriving (Eq, Show)
