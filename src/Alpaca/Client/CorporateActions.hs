{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Read corporate action mutations over authenticated HTTPS. Use
-- @liveActions@ from "Alpaca.Streaming.CorporateActions" for new events
-- or set its filters and inclusive replay bounds. Link with @-threaded@
-- for the network reader. Offline replay works on either runtime.
module Alpaca.Client.CorporateActions
  ( ActionClient, newActionClient, newActionClientWithBudget
  , streamCorporateActions, replayCorporateActions, ActionReply (..)
  , ActionNotice (..), StreamControl (..), ActionResult (..), ActionFailure (..)
  ) where

import Control.Concurrent (rtsSupportsBoundThreads, threadDelay)
import Control.Exception
  ( Handler (..), IOException, SomeAsyncException, SomeException, bracket
  , catches, evaluate, fromException, tryJust )
import Control.Monad (unless, void, when)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.Trans.Except (ExceptT (..), runExceptT, throwE)
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as Char8
import Data.Char (toLower)
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.String (fromString)
import qualified Data.Text as Text
import Data.Text.Encoding (decodeUtf8', encodeUtf8)
import Data.Time (UTCTime, getCurrentTime)
import qualified Network.HTTP.Client as HTTP
import Network.HTTP.Types (ResponseHeaders, statusCode)
import Network.TLS (TLSException (PostHandshake), TLSError (Error_EOF))
import System.Timeout (timeout)

import Alpaca.Client.Credentials (Credentials, credentialHeaders)
import Alpaca.Client.History.Manager (newActionManager)
import Alpaca.Client.History.Pacing (HistoryBudget, makeBudget, paced, readRateLimit, systemClock)
import Alpaca.Client.History.Types (RateLimit)
import Alpaca.Client.Stream (StreamControl (..))
import Alpaca.Endpoint (Method (GET))
import Alpaca.MarketData.Common (MarketServer (MarketProduction))
import Alpaca.MarketData.CorporateActions (Region (..))
import Alpaca.Streaming.CorporateActions

-- | Share one client per account. Each connection attempt, including a
-- reconnect, spends one opening turn. Events on an open stream cost none.
-- If HTTP setup fails, 'streamCorporateActions' returns 'ActionTransportError'
-- before spending a turn. Create a new client after correcting the settings.
data ActionClient = ActionClient Credentials HistoryBudget (Either ActionFailure HTTP.Manager)

-- | Allocate an independent budget of 20 opens per rolling minute.
-- Server feedback may lower the ceiling or postpone the next turn.
newActionClient :: Credentials -> IO ActionClient
newActionClient credentials = do
  budget <- makeBudget systemClock 20
  newActionClientWithBudget budget credentials

-- | Supply a dedicated SSE budget created with
-- @newHistoryBudget@ from "Alpaca.Client.History". Share it across readers of
-- the same account. Keep the REST allowance separate.
newActionClientWithBudget :: HistoryBudget -> Credentials -> IO ActionClient
newActionClientWithBudget budget credentials =
  -- Manager setup can throw an exception containing the entire proxy URL.
  ActionClient credentials budget <$> tryJust (synchronousFailure ActionTransportError) newActionManager

synchronousFailure :: ActionFailure -> SomeException -> Maybe ActionFailure
synchronousFailure failure e = case fromException e :: Maybe SomeAsyncException of
  Just _ -> Nothing
  Nothing -> Just failure

-- | One synthetic final HTTP status, response headers and a lazy list of
-- body chunks. Empty chunks are harmless. End of list models HTTP body
-- completion. Keep the headers and body private.
data ActionReply = ActionReply Int ResponseHeaders [ByteString]
  -- ^ Status, headers and body chunks in arrival order. Records can span chunks.

-- | Notifications run synchronously in wire order. Only 'ActionReceived'
-- can advance the checkpoint. A gap does not guarantee replay availability.
data ActionNotice
  = ActionOpened RateLimit -- ^ Valid handshake, before reading any records.
  | ActionReceived ActionEvent -- ^ One emission, even within a JSON array.
  | ActionGap ActionFailure (Maybe EventId) -- ^ Interruption and last success, even on exhaustion.
  deriving (Eq)

-- | Show quota or gap reason, hiding event contents and identifiers.
instance Show ActionNotice where
  show (ActionOpened quota) = "ActionOpened " ++ show quota
  show (ActionReceived _) = "ActionReceived <redacted>"
  show (ActionGap reason _) = "ActionGap " ++ show reason ++ " <redacted>"

-- | Terminal cause or 'Right' on voluntary stop or completed bounded
-- replay. The checkpoint remains available on failure. Its 'Show' output
-- is redacted. Persist the ID with your effects inside the callback for
-- recovery from cancellation or process failure.
data ActionResult = ActionResult
  { actionCheckpoint :: Maybe EventId -- ^ Last successful JSON event ID, or the supplied checkpoint.
  , actionOutcome :: Either ActionFailure () -- ^ Terminal failure or a clean stop or completion.
  } deriving (Eq)

-- | Show the outcome without revealing the checkpoint.
instance Show ActionResult where
  show result = "ActionResult <redacted> " ++ show (actionOutcome result)

-- | Failures exclude credentials, cursors, server text and exception messages.
data ActionFailure
  = InvalidActionRequest -- ^ Invalid selection, target size or retry count.
  | ActionRequiresThreadedRuntime -- ^ Link the executable with @-threaded@.
  | ActionStatus Int -- ^ Final HTTP status other than 200 or 429.
  | ActionRateLimited RateLimit -- ^ HTTP 429. Future opens honor the cooldown.
  | ActionContentType -- ^ Missing, ambiguous or incorrect media type.
  | ActionEncoding -- ^ Unsupported content coding.
  | ActionTransportError -- ^ HTTP setup, TLS or HTTP protocol error.
  | ActionDisconnected -- ^ Lost connection or unexpected end of stream.
  | ActionTimedOut -- ^ Opening or reading took too long.
  | ActionTruncated -- ^ Incomplete record or interrupted HTTP body.
  | ActionInvalidUTF8 -- ^ An SSE record contains invalid UTF-8.
  | ActionRecordTooLarge -- ^ Over 1 MiB before a blank line.
  | ActionMalformedEvent -- ^ Invalid JSON, unknown type or bad payload.
  | ActionSelectionMismatch -- ^ New emission outside the requested selection.
  | ActionCallbackFailed -- ^ Synchronous callback exception. No implicit retry.
  deriving (Eq, Show)

-- | Execute @SubscribeToCorporateActionsEventsSSE@ on the production
-- streaming host. Pass 'Nothing' for inclusive delivery, even at a
-- @since_id@ or explicit @Last-Event-Id@ boundary. A 'Just' checkpoint
-- means already processed for this selection. It overrides the ID start
-- on the wire and suppresses all emissions through that ID. A bounded
-- timestamp replay instead repeats the original window and skips overlap.
--
-- Allow 0 to 5 reconnects total. After a disconnect, timeout or truncated
-- stream, 'Continue' on 'ActionGap' permits a retry after exponential
-- backoff and quota admission. HTTP errors are terminal. 'Stop' on any
-- notice closes without further callbacks. Both decisions acknowledge
-- the current emission. Exceptions classified as asynchronous propagate.
-- Reaching @until_id@ or a clean, length-delimited or chunked HTTP end
-- on a bounded replay completes normally. An ambiguous socket EOF is a gap.
-- Opening allows 15 seconds and each body read 120 seconds. Use an outer
-- timeout to bound the whole operation, including waits and callbacks.
streamCorporateActions :: ActionClient -> Subscription -> Maybe EventId -> Int
                       -> (ActionNotice -> IO StreamControl) -> IO ActionResult
streamCorporateActions client selection saved retries listener = do
  now <- getCurrentTime
  runActions now selection saved retries listener (connect client)

-- | Run the same request validation, incremental parser, callbacks and
-- resume policy on one t'ActionReply' per attempt. Supply UTC now for upper
-- bound checks. No credentials, network or delays. Missing attempts model
-- a disconnect before headers.
replayCorporateActions :: UTCTime -> [ActionReply] -> Subscription -> Maybe EventId -> Int
                       -> (ActionNotice -> IO StreamControl) -> IO ActionResult
replayCorporateActions now replies selection saved retries listener = do
  -- Pop the connection before reading it. Indexing the original list on
  -- each retry would retain every consumed chunk until the call returns.
  remainingReplies <- newIORef replies
  runActions now selection saved retries listener $ \_ _ receive -> do
    connections <- liftIO (readIORef remainingReplies)
    case connections of
      [] -> throwE ActionDisconnected
      ActionReply status headers chunks : rest -> do
        liftIO (writeIORef remainingReplies rest)
        pending <- liftIO (newIORef chunks)
        let next = do
              remaining <- readIORef pending
              case dropWhile BS.null remaining of
                [] -> pure BS.empty
                x : xs -> writeIORef pending xs >> pure x
        receive status headers True (liftIO next)

type Session = ExceptT ActionFailure IO
type Receive = Int -> ResponseHeaders -> Bool -> Session ByteString -> Session ()
type Attempt = Int -> HTTP.Request -> Receive -> Session ()

runActions :: UTCTime -> Subscription -> Maybe EventId -> Int
           -> (ActionNotice -> IO StreamControl) -> Attempt -> IO ActionResult
runActions now selection saved retries listener attempt = do
  checkpoint <- newIORef saved
  let notify notice = ExceptT $
        tryJust (synchronousFailure ActionCallbackFailed) (listener notice >>= evaluate)
      deliver sub event = do
        previous <- liftIO (readIORef checkpoint)
        -- Stage the API's ordered-stream decision. Commit only after the
        -- callback returns, including when it stops partway through a batch.
        (updated, fresh) <- checked $
          processEvent (\_ e -> Right (Just e)) (previous, Nothing) event
        control <- case fresh of
          Nothing -> pure Continue
          Just e -> do
            unless (matches sub e) (throwE ActionSelectionMismatch)
            decision <- notify (ActionReceived e)
            liftIO (writeIORef checkpoint $! updated)
            pure decision
        -- No later emission can be in this window. This also handles a
        -- redelivered upper boundary already present in the checkpoint.
        pure $ case streamReplay sub of
          SinceId _ (Just end) | eventId event == end -> Stop
          _ -> control
      receive sub status headers complete next = do
        decoder <- checked (open status headers)
        decision <- notify (ActionOpened (readRateLimit headers))
        -- An unbounded timestamp becomes an ID header on the wire,
        -- but fresh emissions must still meet the original time bound.
        let filters = case streamReplay selection of
              Since _ _ -> selection
              _ -> sub
        when (decision == Continue) $
          consume decoder (complete && bounded sub) next (deliver filters)
      loop n = do
        previous <- liftIO (readIORef checkpoint)
        let sub = maybe selection (`resumeSubscription` selection) previous
        request <- checked (prepare now sub)
        result <- liftIO $ runExceptT (attempt n request (receive sub))
        case result of
          Left failure | failure `elem` [ActionDisconnected, ActionTimedOut, ActionTruncated] -> do
            lastSuccess <- liftIO (readIORef checkpoint)
            decision <- notify (ActionGap failure lastSuccess)
            when (decision == Continue) $
              if n < retries then loop (n + 1) else throwE failure
          Left failure -> throwE failure
          Right () -> pure ()
  outcome <- runExceptT $ do
    when (retries < 0 || retries > 5) (throwE InvalidActionRequest)
    -- Validate a timestamp before an unbounded resume replaces it with
    -- an ID header. For ID windows the effective header determines validity.
    case streamReplay selection of
      Since _ Nothing -> void (checked (prepare now selection))
      _ -> pure ()
    loop 0
  ActionResult <$> readIORef checkpoint <*> pure outcome

checked :: Either ActionFailure a -> Session a
checked = ExceptT . pure

bounded :: Subscription -> Bool
bounded sub = case streamReplay sub of
  Since _ (Just _) -> True
  SinceId _ (Just _) -> True
  _ -> False

matches :: Subscription -> ActionEvent -> Bool
matches sub event = typeOK && regionOK && boundsOK
  where
    typeOK = null (streamTypes sub) || eventType event `elem` streamTypes sub
    regionOK = case streamRegion sub of
      Just US -> eventRegion event == EventUS
      Just NonUS -> eventRegion event == EventNonUS
      _ -> True
    lower fallback = maybe fallback (<= eventId event) (lastEventId sub)
    boundsOK = case streamReplay sub of
      Live -> lower True
      Since start end -> start <= emittedAt event && maybe True (emittedAt event <=) end
      SinceId start end -> lower (start <= eventId event) && maybe True (eventId event <=) end

prepare :: UTCTime -> Subscription -> Either ActionFailure HTTP.Request
prepare now sub = do
  spec <- first (const InvalidActionRequest) $
    subscribeToCorporateActionsEventsSSE MarketProduction now sub
  unless (streamMethod spec == GET) (Left InvalidActionRequest)
  path <- maybe (Left InvalidActionRequest) Right $
    Text.stripPrefix "https://stream.data.alpaca.markets/" (streamUrl spec)
  let query = [(encodeUtf8 k, Just (encodeUtf8 v)) | (k, v) <- streamQuery spec]
      request = HTTP.setQueryString query HTTP.defaultRequest
        { HTTP.secure = True, HTTP.host = "stream.data.alpaca.markets", HTTP.port = 443
        , HTTP.path = "/" <> encodeUtf8 path, HTTP.method = "GET"
        , HTTP.requestHeaders = ("Accept-Encoding", "identity") :
            [(fromString (Text.unpack k), encodeUtf8 v) | (k, v) <- streamHeaders spec]
        , HTTP.decompress = const False, HTTP.redirectCount = 0
        , HTTP.responseTimeout = HTTP.responseTimeoutMicro 15000000
        , HTTP.checkResponse = \_ _ -> pure ()
        }
  when (BS.length (HTTP.path request) + BS.length (HTTP.queryString request) > 65536)
    (Left InvalidActionRequest)
  pure request

open :: Int -> ResponseHeaders -> Either ActionFailure SSEDecoder
open status headers
  | status == 429 = Left (ActionRateLimited (readRateLimit headers))
  | status /= 200 = Left (ActionStatus status)
  | otherwise = do
      contentType <- case values "Content-Type" of
        [raw] -> first (const ActionContentType) (decodeUtf8' raw)
        _ -> Left ActionContentType
      unless (map coding (values "Content-Encoding") `elem` [[], ["identity"]])
        (Left ActionEncoding)
      first (const ActionContentType) (openActionStream status contentType)
  where
    values name = [v | (k,v) <- headers, k == name]
    coding = Char8.map toLower . Char8.dropWhileEnd space . Char8.dropWhile space
    space c = c == ' ' || c == '\t'

-- Limit input *before* handing it to the API. Count the bytes of every
-- nonempty line (including control fields and comments) and one byte per
-- line ending. Feed at most one line at a time so an earlier Stop or failure
-- wins even if a huge or corrupt record follows in the very same read.
consume :: SSEDecoder -> Bool -> Session ByteString -> (ActionEvent -> Session StreamControl)
        -> Session ()
consume initial complete next deliver = start 0
  where
    limit = 1024 * 1024
    -- The API strips one initial BOM before deciding whether a line is
    -- blank. Exclude exactly those bytes from accounting even across reads.
    bom = "\xef\xbb\xbf"
    prefix n = fst (feedSSE initial (BS.take n bom))
    start n = do
      bytes <- next
      let expected = BS.drop n bom
      case BS.stripPrefix expected bytes of
        Just rest -> pump (prefix 3) 0 False False rest
        Nothing
          | BS.null bytes -> finish (prefix n)
          | bytes `BS.isPrefixOf` expected -> start (n + BS.length bytes)
          | otherwise -> pump (prefix n) n (n > 0) False bytes
    finish decoder = case finishSSE decoder of
      Left err -> throwE (framingError err)
      Right () -> unless complete (throwE ActionDisconnected)
    pump !decoder !used !partial !afterCR bytes
      | BS.null bytes = do
          chunk <- next
          if BS.null chunk
            then finish decoder
            else pump decoder used partial afterCR chunk
      | otherwise = do
          let (part, ending) = BS.break (\b -> b == 10 || b == 13) (BS.take (limit - used + 1) bytes)
              ended = not (BS.null ending)
              size = BS.length part + fromEnum ended
              splitLF = afterCR && BS.head bytes == 10
              blank = ended && not partial && BS.null part
              total | splitLF = used
                    | blank = 0
                    | otherwise = used + size
          when (total > limit) (throwE ActionRecordTooLarge)
          let (decoder', records) = feedSSE decoder (BS.take size bytes)
          decision <- dispatch records
          when (decision == Continue) $
            pump decoder' total (not ended) (ended && BS.head ending == 13) (BS.drop size bytes)
    dispatch [] = pure Continue
    dispatch (Left err : _) = throwE (framingError err)
    dispatch (Right record : rest) = do
      events <- checked (first (const ActionMalformedEvent) (decodeActionRecord record))
      batch events (dispatch rest)
    batch [] done = done
    batch (event : events) done = do
      decision <- deliver event
      if decision == Stop then pure Stop else batch events done
    framingError InvalidUTF8 = ActionInvalidUTF8
    framingError TruncatedSSE = ActionTruncated

connect :: ActionClient -> Attempt
connect (ActionClient credentials budget setup) attempt target receive = do
  unless rtsSupportsBoundThreads (throwE ActionRequiresThreadedRuntime)
  manager <- checked setup
  when (attempt > 0) $ liftIO (threadDelay (1000000 * 2 ^ (attempt - 1)))
  let acquire = runExceptT (network 15 (HTTP.responseOpen request manager))
  ExceptT $ paced budget $ \observe -> bracket acquire release $ \opened -> runExceptT $ do
    response <- checked opened
    let status = statusCode (HTTP.responseStatus response)
        headers = HTTP.responseHeaders response
    liftIO (observe status headers)
    framed <- if status == 200 then checked (bodyFraming headers) else pure False
    receive status headers framed (network 120 (HTTP.brRead (HTTP.responseBody response)))
  where
    request = target { HTTP.requestHeaders = credentialHeaders credentials ++ HTTP.requestHeaders target }
    release (Left _) = pure ()
    release (Right response) = void (runExceptT (network 5 (HTTP.responseClose response)))

-- A socket EOF cannot prove completion. Only trust explicit, unambiguous
-- framing supported by the HTTP reader. Never mistake a malformed length
-- (or a value overflowing its Int counter) for a clean end of replay.
bodyFraming :: ResponseHeaders -> Either ActionFailure Bool
bodyFraming headers = case (values "Transfer-Encoding", values "Content-Length") of
  ([], []) -> Right False
  ([coding], []) | Char8.map toLower coding == "chunked" -> Right True
  ([], [raw]) | Char8.all (\c -> c >= '0' && c <= '9') raw
              , Just (n, "") <- Char8.readInteger raw
              , n <= toInteger (maxBound :: Int) -> Right True
  _ -> Left ActionTransportError
  where
    values name = [v | (k, v) <- headers, k == name]

-- Never catch around the callback, a quota wait or the whole stream.
network :: forall a. Int -> IO a -> Session a
network seconds action = ExceptT $
  (maybe (Left ActionTimedOut) Right <$> timeout (seconds * 1000000) action) `catches`
    [ Handler httpFailure
    , Handler (const lost :: IOException -> IO (Either ActionFailure a))
    , Handler tlsFailure
    ]
  where
    lost = pure (Left ActionDisconnected)
    failed = pure (Left ActionTransportError)
    tlsFailure (PostHandshake Error_EOF) = lost
    tlsFailure _ = failed
    httpFailure (HTTP.HttpExceptionRequest _ problem) = case problem of
      HTTP.ConnectionTimeout -> pure (Left ActionTimedOut)
      HTTP.ResponseTimeout -> pure (Left ActionTimedOut)
      HTTP.ConnectionClosed -> lost
      HTTP.ConnectionFailure _ -> lost
      HTTP.NoResponseDataReceived -> lost
      HTTP.IncompleteHeaders -> lost
      HTTP.ResponseBodyTooShort _ _ -> pure (Left ActionTruncated)
      HTTP.InvalidChunkHeaders -> pure (Left ActionTruncated)
      HTTP.InternalException e | Just (_ :: IOException) <- fromException e -> lost
                               | Just tls <- fromException e -> tlsFailure tls
      _ -> failed
    httpFailure _ = failed
