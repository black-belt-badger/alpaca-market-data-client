{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}

-- | The same typed GETs, decoders and continuations drive both transports.
module Alpaca.Client.History.Pages
  ( replayBars, replayBarsWithTargets, fetchPages
  , replayStock, replayStockWithTargets, fetchStockCall
  , replayBasic, replayBasicWithTargets, fetchBasicCall
  , replayEvent, replayEventWithTargets, fetchEventCall
  , Transport, deadlineMicros, maxBodyBytes
  ) where

import Control.Monad (when)
import Data.Aeson (FromJSON)
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.ByteString.Builder (toLazyByteString)
import qualified Data.ByteString.Lazy as Lazy
import qualified Data.Set as Set
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Text.Encoding (encodeUtf8)
import qualified Network.HTTP.Client as HTTP
import Network.HTTP.Types.URI (encodePathSegments)

import Alpaca.Client.History.Pacing (HistoryBudget, Observe, paced, readRateLimit)
import Alpaca.Client.History.Types
import Alpaca.Endpoint (Endpoint (..), Method (GET), RequestBody (NoBody), decodeHttpResponse)
import Alpaca.MarketData.Common (BarsPage (..), HistoryQuery (..), MarketQuery (..), SymbolPage (..))
import qualified Alpaca.MarketData.CorporateActions as Action
import qualified Alpaca.MarketData.Crypto as Crypto
import qualified Alpaca.MarketData.EventContracts as Event
import qualified Alpaca.MarketData.News as News
import qualified Alpaca.MarketData.Options as Option
import qualified Alpaca.MarketData.Screener as Screener
import qualified Alpaca.MarketData.Stocks as Stock
import Alpaca.Models (PageToken (..))

-- Report final headers synchronously, before reading any response body.
type Transport = HTTP.Request -> Observe -> IO (Either HistoryError HistoryReply)

type Plan a = Either HistoryError (Step a)
data Step a = Done a | Fetch HTTP.Request (HistoryReply -> Plan a)

fetch :: HistoryBudget -> Transport -> Plan a -> IO (Either HistoryError a)
fetch budget send = run
  where
    run (Left err) = pure (Left err)
    run (Right (Done result)) = pure (Right result)
    run (Right (Fetch target resume)) = do
      reply <- paced budget (send target)
      run (reply >>= resume)

replay :: [HistoryReply] -> Plan a -> Either HistoryError ([ByteString], a)
replay replies plan = plan >>= run [] replies
  where
    run targets _ (Done result) = Right (reverse targets, result)
    run _ [] (Fetch _ _) = Left MissingReplayPage
    run targets (reply:rest) (Fetch target resume) =
      resume reply >>= run ((HTTP.path target <> HTTP.queryString target) : targets) rest

fetchPages :: HistoryBudget -> Transport -> Int -> HistoryRequest -> IO (Either HistoryError [BarsPage])
fetchPages budget send count request = fetch budget send (barsPlan count request)

-- | Supply replies in request order. Running out of replies before the end
-- of the requested pages fails with 'MissingReplayPage'.
--
-- For example, with @OverloadedStrings@ and imports of "Alpaca.Client",
-- "Alpaca.MarketData.Common" and "Alpaca.MarketData.Crypto" (for @Us@),
-- this replays a single empty page without opening a connection.
--
-- @
-- emptyBars :: Either HistoryError [BarsPage]
-- emptyBars = replayBars [HistoryReply 200 [] "{\\"bars\\":{},\\"next_page_token\\":null}"] 1 request
--   where
--     request = CryptoBars Us (MarketQuery ["BTC/USD"] Nothing Nothing Nothing Nothing Nothing) (Minutes 1)
-- @
replayBars :: [HistoryReply] -> Int -> HistoryRequest -> Either HistoryError [BarsPage]
replayBars replies count request = snd <$> replayBarsWithTargets replies count request

-- | As 'replayBars', also returning each encoded path and query for inspection.
-- The targets may include pagination tokens. No credentials are used.
replayBarsWithTargets :: [HistoryReply] -> Int -> HistoryRequest
                      -> Either HistoryError ([ByteString], [BarsPage])
replayBarsWithTargets replies count request = replay replies (barsPlan count request)

barsPlan :: Int -> HistoryRequest -> Plan [BarsPage]
barsPlan count request = paginate count (marketPageToken initial) buildPage (symbolPageToken . unBarsPage)
  where
    (initial, build) = case request of
      StockBars query frame adjustments feed ->
        (query, \q -> Stock.stockBars q frame adjustments feed)
      CryptoBars location query frame -> (query, \q -> Crypto.cryptoBars location q frame)
    buildPage token = build initial { marketPageToken = token }

fetchStockCall :: HistoryBudget -> Transport -> StockCall a -> IO (Either HistoryError a)
fetchStockCall budget send = fetch budget send . stockPlan

-- | Execute a stock call against synthetic replies in order. Supply one
-- decoded HTTP body per request. No credentials, network or pacing are used.
-- Missing replies yield 'MissingReplayPage'. Surplus replies are ignored.
replayStock :: [HistoryReply] -> StockCall a -> Either HistoryError a
replayStock replies call = snd <$> replayStockWithTargets replies call

-- | Like 'replayStock', also returning the exact path and query of each GET.
-- Keep these targets private as they can contain opaque page tokens.
replayStockWithTargets :: [HistoryReply] -> StockCall a -> Either HistoryError ([ByteString], a)
replayStockWithTargets replies = replay replies . stockPlan

stockPlan :: StockCall a -> Plan a
stockPlan call = case call of
  GetStockAuctions n ss q -> history n q (Stock.stockAuctions ss) Stock.pageToken
  GetStockAuctionSingle n s q -> history n q (Stock.stockAuctionSingle s) Stock.singlePageToken
  GetStockBars n ss q frame modes ->
    history n q (\p -> Stock.stockBarsWith ss p frame modes) Stock.pageToken
  GetStockBarSingle n s q frame modes ->
    history n q (\p -> Stock.stockBarSingle s p frame modes) Stock.singlePageToken
  GetStockQuotes n ss q -> history n q (Stock.stockQuotesWith ss) Stock.pageToken
  GetStockQuoteSingle n s q -> history n q (Stock.stockQuoteSingle s) Stock.singlePageToken
  GetStockTrades n ss q -> history n q (Stock.stockTradesWith ss) Stock.pageToken
  GetStockTradeSingle n s q -> history n q (Stock.stockTradeSingle s) Stock.singlePageToken
  GetStockLatestBars ss opts -> once (Stock.stockLatestBars ss opts)
  GetStockLatestBarSingle s opts -> once (Stock.stockLatestBarSingle s opts)
  GetStockLatestQuotes ss opts -> once (Stock.stockLatestQuotes ss opts)
  GetStockLatestQuoteSingle s opts -> once (Stock.stockLatestQuoteSingle s opts)
  GetStockLatestTrades ss opts -> once (Stock.stockLatestTrades ss opts)
  GetStockLatestTradeSingle s opts -> once (Stock.stockLatestTradeSingle s opts)
  GetStockSnapshots ss opts -> once (Stock.stockSnapshots ss opts)
  GetStockSnapshotSingle s opts -> once (Stock.stockSnapshotSingle s opts)
  GetStockMetaConditions tick tape -> once (Right (Stock.stockMetaConditions tick tape))
  GetStockMetaExchanges feed -> once (Right (Stock.stockMetaExchanges feed))
  where
    history :: FromJSON page => Int -> Stock.StockHistory -> (Stock.StockHistory -> Stock.StockRequest page)
            -> (page -> Maybe PageToken) -> Plan [page]
    history n query build = paginate n (Stock.stockPageToken query)
      (\token -> build query { Stock.stockPageToken = token })

fetchBasicCall :: HistoryBudget -> Transport -> BasicCall a -> IO (Either HistoryError a)
fetchBasicCall budget send = fetch budget send . basicPlan

-- | Replay decoded HTTP replies in request order without credentials,
-- network access or pacing. Missing replies yield 'MissingReplayPage'.
-- Extra replies after termination are ignored.
replayBasic :: [HistoryReply] -> BasicCall a -> Either HistoryError a
replayBasic replies call = snd <$> replayBasicWithTargets replies call

-- | As 'replayBasic', also returning each encoded path and query.
-- Keep these targets private because they can contain opaque cursors.
replayBasicWithTargets :: [HistoryReply] -> BasicCall a -> Either HistoryError ([ByteString], a)
replayBasicWithTargets replies = replay replies . basicPlan

basicPlan :: BasicCall a -> Plan a
basicPlan call = case call of
  GetCryptoBars n loc q frame ->
    history n q (\p -> Crypto.cryptoBarsWith loc p frame) Crypto.cryptoPageToken
  GetCryptoQuotes n loc q -> history n q (Crypto.cryptoQuotesWith loc) Crypto.cryptoPageToken
  GetCryptoTrades n loc q -> history n q (Crypto.cryptoTradesWith loc) Crypto.cryptoPageToken
  GetCryptoLatestBars loc ss -> once (Crypto.cryptoLatestBars loc ss)
  GetCryptoLatestOrderbooks loc ss -> once (Crypto.cryptoLatestOrderbooks loc ss)
  GetCryptoLatestQuotes loc ss -> once (Crypto.cryptoLatestQuotes loc ss)
  GetCryptoLatestTrades loc ss -> once (Crypto.cryptoLatestTrades loc ss)
  GetCryptoSnapshots loc ss -> once (Crypto.cryptoSnapshots loc ss)
  GetOptionBars n q frame -> history n q (\p -> Option.optionBarsWith p frame) Option.optionPageToken
  GetOptionTrades n q -> history n q Option.optionTradesWith Option.optionPageToken
  GetOptionLatestQuotes ss feed -> once (Option.optionLatestQuotes ss feed)
  GetOptionLatestTrades ss feed -> once (Option.optionLatestTrades ss feed)
  GetOptionSnapshots n ss q -> snapshots n q (Option.optionSnapshots ss)
  GetOptionChain n s q filters -> snapshots n q (\p -> Option.optionChain s p filters)
  GetOptionMetaConditions tick -> once (Right (Option.optionMetaConditions tick))
  GetOptionMetaExchanges -> once (Right Option.optionMetaExchanges)
  GetNews n q content -> history n q (\p -> News.newsArticlesWith p content) News.nextNewsToken
  GetMostActives by top -> once (Screener.mostActives by top)
  GetMovers market top -> once (Screener.movers market top)
  where
    history :: FromJSON page => Int -> HistoryQuery -> (HistoryQuery -> Either Text (Endpoint () page))
            -> (page -> Maybe PageToken) -> Plan [page]
    history n query build = paginate n (historyPageToken query)
      (\token -> build query { historyPageToken = token })
    snapshots :: Int -> Option.SnapshotQuery
              -> (Option.SnapshotQuery -> Either Text (Endpoint () Option.OptionSnapshots))
              -> Plan [Option.OptionSnapshots]
    snapshots n query build = paginate n (Option.snapshotPageToken query)
      (\token -> build query { Option.snapshotPageToken = token }) Option.optionNextToken

fetchEventCall :: HistoryBudget -> Transport -> EventCall a -> IO (Either HistoryError a)
fetchEventCall budget send = fetch budget send . eventPlan

-- | Replay event contract or corporate action replies in request order,
-- without credentials, network access or pacing. Supply decoded bodies.
-- Missing replies yield 'MissingReplayPage'. Surplus replies are ignored.
replayEvent :: [HistoryReply] -> EventCall a -> Either HistoryError a
replayEvent replies call = snd <$> replayEventWithTargets replies call

-- | Like 'replayEvent', also returning each encoded path and query.
-- Keep these targets private because they can contain opaque cursors.
replayEventWithTargets :: [HistoryReply] -> EventCall a -> Either HistoryError ([ByteString], a)
replayEventWithTargets replies = replay replies . eventPlan

eventPlan :: EventCall a -> Plan a
eventPlan call = case call of
  GetEventContractBars n q frame -> history n q (\p -> Event.eventContractBars p frame)
  GetEventContractQuotes n q -> history n q Event.eventContractQuotes
  GetEventContractTrades n q -> history n q Event.eventContractTrades
  GetEventContractLatestBars x ss -> once (Event.eventContractLatestBars x ss)
  GetEventContractLatestQuotes x ss -> once (Event.eventContractLatestQuotes x ss)
  GetEventContractLatestTrades x ss -> once (Event.eventContractLatestTrades x ss)
  GetEventContractSnapshots x ss -> once (Event.eventContractSnapshots x ss)
  ListEventContractCategories xs -> once (Right (Event.listEventContractCategories xs))
  ListEventContractSeries n q -> catalog n q Event.listEventContractSeries
  ListEventContractEvents n q -> catalog n q Event.listEventContractEvents
  ListEventContractContracts n q -> catalog n q Event.listEventContractContracts
  GetCorporateActions n q -> paginate n (Action.actionPageToken q)
    (\token -> Action.corporateActions q { Action.actionPageToken = token }) Action.actionNextToken
  where
    history :: FromJSON (Event.EventPage row) => Int -> Event.EventHistory
            -> (Event.EventHistory -> Either Text (Endpoint () (Event.EventPage row)))
            -> Plan [Event.EventPage row]
    history n q build = paginate n (Event.pricingPageToken q)
      (\token -> build q { Event.pricingPageToken = token }) Event.eventNextToken
    catalog :: FromJSON (Event.CatalogPage row) => Int -> Event.CatalogQuery f
            -> (Event.CatalogQuery f -> Either Text (Endpoint () (Event.CatalogPage row)))
            -> Plan [Event.CatalogPage row]
    catalog n q build = paginate n (Event.catalogToken q)
      (\token -> build q { Event.catalogToken = token }) Event.catalogNextToken

once :: FromJSON a => Either Text (Endpoint () a) -> Plan a
once built = get built (Right . Done)

-- Rebuild from the original filters, changing only the cursor. Check even
-- the last allowed page for cycles before returning a resumable result.
paginate :: FromJSON page => Int -> Maybe PageToken
         -> (Maybe PageToken -> Either Text (Endpoint () page))
         -> (page -> Maybe PageToken) -> Plan [page]
paginate count initial build cursor
  | count <= 0 = Left (InvalidHistoryRequest "page count must be positive")
  | otherwise = step count initialTokens [] initial
  where
    initialTokens = maybe Set.empty (Set.singleton . unPageToken) initial
    step remaining seen pages token = get (build token) $ \page -> do
      let collected = page : pages
          done = Right (Done (reverse collected))
      case cursor page of
        Nothing -> done
        next@(Just (PageToken value))
          | Text.null value -> Left MalformedHistoryPage
          | Set.member value seen -> Left RepeatedPageToken
          | remaining == 1 -> done
          | otherwise -> step (remaining - 1) (Set.insert value seen) collected next

get :: FromJSON a => Either Text (Endpoint () a) -> (a -> Plan b) -> Plan b
get built resume = do
  endpoint <- first InvalidHistoryRequest built
  when (endpointMethod endpoint /= GET || endpointBody endpoint /= NoBody) $
    Left (InvalidHistoryRequest "expected a bodyless GET")
  let target = prepare endpoint
  when (BS.length (HTTP.path target) + BS.length (HTTP.queryString target) > 65536) $
    Left (InvalidHistoryRequest "encoded request target exceeds 64 KiB")
  pure $ Fetch target $ \reply -> decodePage endpoint reply >>= resume

prepare :: Endpoint () a -> HTTP.Request
prepare endpoint = HTTP.setQueryString query HTTP.defaultRequest
  { HTTP.secure = True
  , HTTP.host = "data.alpaca.markets"
  , HTTP.port = 443
  , HTTP.method = "GET"
  , HTTP.path = Lazy.toStrict (toLazyByteString (encodePathSegments (endpointPath endpoint)))
  , HTTP.redirectCount = 0
  , HTTP.responseTimeout = HTTP.responseTimeoutMicro deadlineMicros
  , HTTP.checkResponse = \_ _ -> pure ()
  }
  where
    query = [(encodeUtf8 key, Just (encodeUtf8 value)) | (key, value) <- endpointQuery endpoint]

decodePage :: FromJSON a => Endpoint () a -> HistoryReply -> Either HistoryError a
decodePage endpoint (HistoryReply status headers body)
  | status == 429 = Left (RateLimited (readRateLimit headers))
  | status /= 200 = Left (HistoryStatus status)
  | BS.length body > maxBodyBytes = Left HistoryBodyTooLarge
  | otherwise = first (const MalformedHistoryPage) (decodeHttpResponse endpoint status body)

deadlineMicros, maxBodyBytes :: Int
deadlineMicros = 15 * 1000000
maxBodyBytes = 8 * 1024 * 1024
