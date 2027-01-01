{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Read-only market data. Live and offline runs use the same request
-- builders, HTTP status handling, decoders and pagination decisions.
--
-- Each paginated call checks for repeated tokens within that call, including
-- its initial cursor. If you resume across calls, keep your own set of cursors
-- across the whole traversal and enforce a total page budget. Stop on a
-- repeated cursor even when the last page contained no rows.
module Alpaca.Client.History
  ( -- * Shared REST client
    HistoryClient, newHistoryClient, newHistoryClientWithBudget
  , HistoryBudget, newHistoryBudget
  , HistoryError (..), RateLimit (..), HistoryReply (..)
    -- * US stocks
  , StockCall (..), fetchStock, replayStock, replayStockWithTargets
    -- * Crypto, options, news and screeners
  , BasicCall (..), fetchBasic, replayBasic, replayBasicWithTargets
    -- * Event contracts and corporate actions
  , EventCall (..), fetchEvent, replayEvent, replayEventWithTargets
    -- * Multi-asset historical bars
  , HistoryRequest (..), fetchBars, replayBars, replayBarsWithTargets
  ) where

import qualified Codec.Compression.Zlib.Internal as Zlib
import Control.Exception (Handler (..), IOException, catches, mask_, throwIO)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as Char8
import qualified Data.ByteString.Lazy as Lazy
import Data.Char (toLower)
import qualified Network.HTTP.Client as HTTP
import qualified Network.HTTP.Client.Internal as HTTPInternal
import Network.HTTP.Types (ResponseHeaders, statusCode)
import Network.TLS (TLSException)
import System.Timeout (timeout)

import Alpaca.Client.Credentials (Credentials, credentialHeaders)
import Alpaca.Client.History.Manager (newHistoryManager)
import Alpaca.Client.History.Pacing (HistoryBudget, makeBudget, systemClock)
import Alpaca.Client.History.Pages
import Alpaca.Client.History.Types
import Alpaca.MarketData.Common (BarsPage)

-- | Reuse the connection pool and request budget across calls and threads.
-- Use 'Just' credentials for all families. Only historical crypto GETs
-- also accept 'Nothing'.
data HistoryClient = HistoryClient HistoryBudget (Either HistoryError HTTP.Manager) (Maybe Credentials)

-- | Allocate an independent budget of 180 requests per rolling minute and
-- a TLS manager. Making a client sends no network requests. If setup fails,
-- fetches return 'HistoryTransportError'. Create a new client after fixing
-- the settings.
newHistoryClient :: Maybe Credentials -> IO HistoryClient
newHistoryClient credentials = do
  budget <- makeBudget systemClock 180
  newHistoryClientWithBudget budget credentials

-- | Allocate a shared budget with a positive requests-per-minute ceiling.
-- A nonpositive ceiling returns 'InvalidHistoryRequest'. A turn spaces
-- the next start from the previous headers or failed attempt. A lower
-- positive server limit tightens the ceiling for the lifetime of the budget.
newHistoryBudget :: Int -> IO (Either HistoryError HistoryBudget)
newHistoryBudget rpm
  | rpm <= 0 = pure (Left (InvalidHistoryRequest "requests per minute must be positive"))
  | otherwise = Right <$> makeBudget systemClock rpm

-- | Construct another client sharing an existing budget, including any
-- outstanding server cooldown. Each client owns its own connection pool.
newHistoryClientWithBudget :: HistoryBudget -> Maybe Credentials -> IO HistoryClient
newHistoryClientWithBudget budget credentials =
  HistoryClient budget <$> manager <*> pure credentials
  where
    manager = (Right <$> newHistoryManager) `catches`
      [ Handler (const failed :: HTTP.HttpException -> IO (Either HistoryError HTTP.Manager))
      -- The proxy parser throws a wrapped content error before a request exists.
      , Handler (\wrapped -> case HTTPInternal.unHttpExceptionContentWrapper wrapped of
          HTTP.InvalidProxyEnvironmentVariable _ _ -> failed
          _ -> throwIO wrapped)
      , Handler (const failed :: IOException -> IO (Either HistoryError HTTP.Manager))
      , Handler (const failed :: TLSException -> IO (Either HistoryError HTTP.Manager))
      ]
    failed = pure (Left HistoryTransportError)

-- | Execute one authenticated US stock operation. Every GET shares the
-- client's budget with 'fetchBars', 'fetchBasic' and 'fetchEvent', including continuations. Each turn
-- allows a 64 KiB encoded target, 15 seconds for transport and 8 MiB each
-- for the encoded and decoded body. Only HTTP 200 succeeds. Errors discard
-- any prior pages. There are no automatic retries or feed substitutions.
--
-- History returns pages in order. A token on the last page means the
-- budget ran out. Resume with @nextStockPage@ from "Alpaca.MarketData.Stocks"
-- and the same symbols, filters, timeframe and adjustments.
fetchStock :: HistoryClient -> StockCall a -> IO (Either HistoryError a)
fetchStock (HistoryClient _ _ Nothing) _ = pure (Left MissingHistoryCredentials)
fetchStock (HistoryClient budget manager credentials) call =
  withHistoryManager manager $ \ready -> fetchStockCall budget (send ready credentials) call

-- | Fetch crypto, options, news or screener data. Only crypto history
-- (bars, quotes and trades) can run without credentials. Each GET uses
-- the same quota, deadlines, size limits and errors as 'fetchStock'.
-- No automatic retries or feed substitutions. Cancellation propagates.
--
-- Pages arrive in provider order, including empty pages with a cursor.
-- Errors discard earlier pages. If the last page still has a token, use
-- @nextHistoryPage@ from "Alpaca.MarketData.Common" or @nextSnapshotPage@
-- from "Alpaca.MarketData.Options" with the original query. Keep all other
-- selectors fixed when resuming.
fetchBasic :: HistoryClient -> BasicCall a -> IO (Either HistoryError a)
fetchBasic (HistoryClient budget manager credentials) call = case (credentials, call) of
  (Nothing, GetCryptoBars {}) -> run
  (Nothing, GetCryptoQuotes {}) -> run
  (Nothing, GetCryptoTrades {}) -> run
  (Nothing, _) -> pure (Left MissingHistoryCredentials)
  (Just _, _) -> run
  where
    run = withHistoryManager manager $ \ready -> fetchBasicCall budget (send ready credentials) call

-- | Fetch event contract prices, catalog data or corporate actions.
-- Credentials are required. Every GET uses the same quota, deadlines,
-- size limits and errors as 'fetchStock'. Cancellation propagates.
-- Errors discard earlier pages. There are no automatic retries.
--
-- Pages arrive in provider order, including empty pages with a cursor.
-- To resume at the page cap, use the last page and the original query
-- with @nextEventPage@ or @nextCatalogPage@ from "Alpaca.MarketData.EventContracts"
-- or @nextActionPage@ from "Alpaca.MarketData.CorporateActions".
-- Keep the timeframe fixed for bars.
fetchEvent :: HistoryClient -> EventCall a -> IO (Either HistoryError a)
fetchEvent (HistoryClient _ _ Nothing) _ = pure (Left MissingHistoryCredentials)
fetchEvent (HistoryClient budget manager credentials) call =
  withHistoryManager manager $ \ready -> fetchEventCall budget (send ready credentials) call

-- | Fetch up to the supplied positive number of pages, in provider order.
-- A token on the last page lets you request another page, which may be
-- empty. For the last @BarsPage@ and original @MarketQuery@, use
-- @nextMarketPage (unBarsPage page) query@ from "Alpaca.MarketData.Common".
-- A 'Just' result supplies the next query for the same request.
-- Before resuming, check the cursor against previous calls and enforce a
-- total page limit. 'RepeatedPageToken' only covers a single call.
-- After pacing, each page has a 15 second transport deadline
-- and an 8 MiB body limit. Preserve the query and change only the cursor.
-- Use UTC for instants. Prices retain the API’s decimal representation.
-- On failure the entire call returns 'Left'. The client never retries a 429.
fetchBars :: HistoryClient -> Int -> HistoryRequest -> IO (Either HistoryError [BarsPage])
fetchBars (HistoryClient _ _ Nothing) _ (StockBars _ _ _ _) =
  pure (Left MissingHistoryCredentials)
fetchBars (HistoryClient budget manager credentials) count request =
  withHistoryManager manager $ \ready -> fetchPages budget (send ready credentials) count request

withHistoryManager :: Either HistoryError HTTP.Manager
                   -> (HTTP.Manager -> IO (Either HistoryError a))
                   -> IO (Either HistoryError a)
withHistoryManager manager use = either (pure . Left) use manager

send :: HTTP.Manager -> Maybe Credentials -> Transport
send manager credentials target observe =
  exchange `catches`
    [ Handler httpError
    , Handler (const failed :: IOException -> IO (Either HistoryError HistoryReply))
    , Handler (const failed :: TLSException -> IO (Either HistoryError HistoryReply))
    ]
  where
    failed = pure (Left HistoryTransportError)
    request = target
      { HTTP.requestHeaders = ("Accept", "application/json") : maybe [] credentialHeaders credentials
      , HTTP.decompress = const False
      }
    exchange = do
      result <- timeout deadlineMicros $ HTTP.withResponse request manager $ \response -> do
        let status = statusCode (HTTP.responseStatus response)
            headers = HTTP.responseHeaders response
            reply = HistoryReply status headers
        observe status headers
        if status == 200
          then fmap reply <$> readBounded headers (HTTP.responseBody response)
          else pure (Right (reply BS.empty))
      pure (maybe (Left HistoryTimeout) id result)
    httpError (HTTP.HttpExceptionRequest _ HTTP.ConnectionTimeout) = pure (Left HistoryTimeout)
    httpError (HTTP.HttpExceptionRequest _ HTTP.ResponseTimeout) = pure (Left HistoryTimeout)
    httpError _ = failed

readBounded :: ResponseHeaders -> HTTP.BodyReader -> IO (Either HistoryError ByteString)
readBounded headers reader =
  case [coding v | (k, v) <- headers, k == "Content-Encoding"] of
    [] -> identityBody maxBodyBytes []
    ["identity"] -> identityBody maxBodyBytes []
    ["gzip"] -> gzipBody maxBodyBytes maxBodyBytes [] (Zlib.decompressIO Zlib.gzipFormat params)
    _ -> pure (Left HistoryTransportError)
  where
    coding = Char8.map toLower . Char8.dropWhileEnd space . Char8.dropWhile space
    space c = c == ' ' || c == '\t'
    finish = pure . Right . BS.concat . reverse
    identityBody remaining chunks = do
      -- A short read already consumed EOF. In particular a close-delimited
      -- connection may no longer be readable after this point.
      let wanted = min 32768 (remaining + 1)
      chunk <- Lazy.toStrict <$> HTTP.brReadSome reader wanted
      let size = BS.length chunk
      if size > remaining
        then pure (Left HistoryBodyTooLarge)
        else if size < wanted
          then finish (chunk : chunks)
          else identityBody (remaining - size) (chunk : chunks)

    -- http-client's automatic inflater can stop at the first gzip member
    -- and does not check for a truncated trailer. Check every member up to
    -- HTTP EOF. Mask only zlib state transitions, keeping reads cancellable.
    params = Zlib.defaultDecompressParams {Zlib.decompressAllMembers = True}
    gzipBody wireLeft decodedLeft chunks stream = case stream of
      Zlib.DecompressInputRequired supply -> do
        input <- HTTP.brRead reader
        if BS.length input > wireLeft
          then pure (Left HistoryBodyTooLarge)
          else mask_ (supply input) >>= gzipBody (wireLeft - BS.length input) decodedLeft chunks
      Zlib.DecompressOutputAvailable chunk next
        | BS.length chunk > decodedLeft -> pure (Left HistoryBodyTooLarge)
        | otherwise -> mask_ next >>= gzipBody wireLeft (decodedLeft - BS.length chunk) (chunk : chunks)
      Zlib.DecompressStreamEnd unused | BS.null unused -> finish chunks
      _ -> pure (Left HistoryTransportError)
