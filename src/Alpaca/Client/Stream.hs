{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Read-only Basic market data WebSockets. Each new connection
-- performs a full handshake. Link live executables with @-threaded@.
-- Use this executable stanza in the application's Cabal file.
--
-- @
-- executable bars
--   main-is: Main.hs
--   build-depends: base, alpaca-market-data-api, alpaca-market-data-client
--   default-language: Haskell2010
--   ghc-options: -threaded
-- @
--
-- Events run synchronously on the reader thread. Keep callbacks short and
-- return 'StopSubscriptions' or 'Stop' for a normal exit.
-- Callback exceptions propagate to the caller. For the feed choices see
-- @StreamFeed@ in "Alpaca.Streaming.MarketData". The bar fields are in
-- "Alpaca.Streaming.Events" and protocol rejections in "Alpaca.Streaming.Session".
module Alpaca.Client.Stream
  ( streamBars, replayStream
  , streamMarketData, replayMarketData
  , SubscriptionControl (..)
  , BarEvent (..), StreamControl (..), StreamFailure (..)
  , StreamFeed (..), MarketBar, ProtocolProblem (..)
  ) where

import Control.Concurrent (rtsSupportsBoundThreads, threadDelay)
import Control.Exception
  ( Handler (..), IOException, bracket, bracketOnError, catch, catches
  , finally, onException, throwIO )
import Control.Monad (forever, unless, void, when)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.Trans.Except (ExceptT (..), runExceptT, throwE)
import Data.Aeson (Value (Null, Object), encode)
import qualified Data.Aeson.KeyMap as KeyMap
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef, writeIORef)
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Text.Encoding (encodeUtf8)
import Data.Time (NominalDiffTime)
import GHC.Clock (getMonotonicTime)
import Network.Connection
  ( ConnectionParams (..), HostCannotConnect, HostNotResolved, connectTo
  , connectionClose, connectionGetExact, connectionPut, initConnectionContext )
import Network.Connection.Internal (globalCertificateStore)
import qualified Network.TLS as TLS
import Network.TLS.Extra.Cipher (ciphersuite_default)
import qualified Network.WebSockets as WS
import qualified Network.WebSockets.Stream as WSStream
import System.IO.Unsafe (unsafePerformIO)
import System.Timeout (timeout)

import Alpaca.Client.Credentials (Credentials, authentication, authenticationTokens)
import Alpaca.Streaming.Events
  ( BarKind (MinuteBar), MarketBar, MarketPayload (..), TypedStreamEvent (..)
  , barSymbol, decodeTypedMessages )
import Alpaca.Streaming.MarketData
  ( StreamChannel (Bars), StreamEncoding (..), StreamEnvironment (Production)
  , StreamFeed (..), StreamMessage (..), decodeJsonFrame, streamEncoding, streamUrl )
import Alpaca.Streaming.Options (OptionMessage (OptionControl), decodeOptionFrame)
import Alpaca.Streaming.Session
  ( Authentication, ProtocolProblem (..), RetryDisposition (RetryWithBackoff)
  , SessionPhase (..), SubscriptionState
  , advanceSession, applySubscriptionAcknowledgment, authenticationDeadline
  , classifyProtocolError, encodeAuthentication, mkAuthentication
  , pendingSubscriptionMessages, subscriptionFeed
  , retryDisposition, subscriptionsConverged )
import qualified Alpaca.Streaming.WebSocket as Basic

-- | 'PossibleGap' signals a lost connection, including the final failed
-- attempt. Subscribing again restores interest but cannot recover missed bars.
data BarEvent
  = Subscribed -- ^ The server confirmed the requested symbols for this connection.
  | MinuteBarReceived MarketBar -- ^ A one-minute bar for a requested symbol.
  | PossibleGap -- ^ Data may be missing. Reconcile from history if needed.
  deriving (Eq, Show)

-- | Decide how to proceed after each event.
data StreamControl
  = Continue -- ^ Read more events, or follow the retry policy after 'PossibleGap'.
  | Stop     -- ^ Finish successfully without another callback or reconnect.
  deriving (Eq, Show)

-- | Diagnostics exclude authentication bytes, server text and raw frames.
-- In 'streamMarketData' and 'replayMarketData', a rejected input batch
-- generally gives 'InvalidStreamFrame', even for well-formed data received
-- before authentication. When the rejected frame decodes as a single
-- subscription acknowledgement or success control, the client can instead
-- identify 'SubscriptionMismatch' or 'UnexpectedStreamMessage' respectively.
-- The minute-bar interface checks the handshake and event sequence directly.
data StreamFailure
  = InvalidStreamRequest -- ^ Invalid feed, symbols, change, retry budget or outgoing frame.
  | StreamRequiresThreadedRuntime -- ^ Relink the executable with @-threaded@.
  | StreamAlreadyRunning -- ^ Another live call in this process holds this feed.
  | InvalidStreamFrame -- ^ Invalid encoding, excessive size or rejected batch.
  | UnexpectedStreamMessage -- ^ An unexpected control or event in the session sequence.
  | SubscriptionMismatch -- ^ Unexpected acknowledgement or unrequested minute-bar symbol.
  | StreamRejected ProtocolProblem -- ^ Provider rejection classified without the raw server message.
  | StreamDisconnected -- ^ Connection failed or closed, or replay ran out of frames.
  | StreamTimedOut -- ^ A local deadline expired.
  | StreamHandshakeFailed -- ^ WebSocket handshake or TLS failure, including TLS errors after setup.
  deriving (Eq, Show)

type Session = ExceptT StreamFailure IO
type Listener = BarEvent -> IO StreamControl

data Wire = Wire
  { send :: Basic.Frame -> Session ()
  , receive :: Session Basic.Frame
  }

frameBytes :: Basic.Frame -> BS.ByteString
frameBytes (Basic.JsonFrame bytes) = bytes
frameBytes (Basic.MessagePackFrame bytes) = bytes

-- | Subscribe to one or more explicit symbols on 'StockIex', 'CryptoUs'
-- or 'StreamTest'. The reconnect budget is 0 to 5 across the entire call.
-- Transport disconnects and timeouts back off for 1, 2, 4, 8 and 16 seconds.
-- Server rejections always return to the caller for a policy decision.
-- After request validation, an executable linked without @-threaded@
-- returns @Left StreamRequiresThreadedRuntime@ before DNS, socket creation
-- or any callback. Returning 'Stop' ends the call with @Right ()@ without
-- reconnecting, even on 'Subscribed' or the first bar. The client allows
-- one second for the WebSocket closing handshake before releasing TLS.
streamBars :: Credentials -> StreamFeed -> [Text] -> Int
           -> (BarEvent -> IO StreamControl)
           -> IO (Either StreamFailure ())
streamBars credentials feed symbols budget listener =
  runBars feed symbols budget listener admit $ \attempt session -> do
    backoff attempt
    withSocket feed (session (authentication credentials))
  where
    -- The TLS close action uses registerDelay even after a normal Stop.
    admit action
      | rtsSupportsBoundThreads = withFeed feed action
      | otherwise = pure (Left StreamRequiresThreadedRuntime)

-- | Run the same protocol against synthetic incoming JSON frames. Each
-- inner list represents one connection. Exhausting it simulates a disconnect.
-- Outgoing messages stay in memory and replay skips retry delays. This
-- works with either runtime and needs no credentials or network access.
replayStream :: [[BS.ByteString]] -> StreamFeed -> [Text] -> Int
             -> (BarEvent -> IO StreamControl)
             -> IO (Either StreamFailure ())
replayStream connections feed symbols budget listener =
  runBars feed symbols budget listener id $ \attempt session ->
    withReplay Basic.JsonFrame (drop attempt connections) $ \wire -> do
      auth <- checked InvalidStreamRequest (mkAuthentication "offline" "offline")
      session auth wire

withReplay :: (BS.ByteString -> Basic.Frame) -> [[BS.ByteString]]
           -> (Wire -> Session ()) -> IO (Either StreamFailure ())
withReplay _ [] _ = pure (Left StreamDisconnected)
withReplay wrap (frames : _) session = do
  pending <- newIORef frames
  let next = atomicModifyIORef' pending $ \remaining -> case remaining of
        [] -> ([], Left StreamDisconnected)
        frame : rest -> (rest, Right (wrap frame))
  runExceptT (session (Wire (const (pure ())) (ExceptT next)))

-- | Decide what to do after a typed market-data event. A replacement is
-- the entire desired set. The client confirms removals before adding,
-- and checks each complete acknowledgement against the outstanding command.
-- An empty replacement clears all subscriptions. An invalid replacement
-- ends the call with 'InvalidStreamRequest' before sending it.
data SubscriptionControl
  = KeepSubscriptions -- ^ Keep the current desired channels and symbols.
  | ReplaceSubscriptions [(StreamChannel, [Text])] -- ^ Set the complete desired subscription.
  | StopSubscriptions -- ^ End successfully, skipping the rest of the batch.
  deriving (Eq, Show)

-- | Open a Basic stock, crypto, indicative options, news, Kalshi or FAKEPACA
-- session. Indicative options use binary MessagePack. The other feeds use
-- JSON text. The API enforces the Basic stock symbol and option quote
-- budgets. Provider limits and entitlements can further restrict a
-- subscription. One live call per feed is admitted in this process.
--
-- The callback receives 'Alpaca.Streaming.WebSocket.Authenticated', 'Alpaca.Streaming.WebSocket.Acknowledged',
-- data (including unsolicited and unknown events), update refusals and
-- 'Alpaca.Streaming.WebSocket.PossibleGap', with the current intent and last confirmed snapshot.
-- A refused change keeps the previous snapshot and blocks changes until
-- an explicit replacement. Other protocol refusals return 'StreamRejected'.
-- Use 'Alpaca.Streaming.WebSocket.Matched' to select confirmed data. Callbacks run synchronously
-- in wire order and can stop partway through a batch.
--
-- The reconnect budget is 0 to 5 for the entire call. Disconnects, local
-- timeouts and retryable server failures report a gap even on the final
-- attempt. Each retry authenticates again and reconciles current intent.
-- The client does not backfill or deduplicate. Cancellation propagates and
-- releases the socket and feed slot. Live calls require @-threaded@.
streamMarketData :: Credentials -> StreamFeed -> [(StreamChannel, [Text])] -> Int
                 -> (Basic.SessionEvent -> SubscriptionState -> IO SubscriptionControl)
                 -> IO (Either StreamFailure ())
streamMarketData credentials feed channels budget listener = runExceptT $ do
  initial <- marketRequest feed channels budget
  unless rtsSupportsBoundThreads (throwE StreamRequiresThreadedRuntime)
  ExceptT $ withFeed feed $
    runMarket initial budget listener (authenticationTokens credentials) getMonotonicTime $
      \attempt session -> backoff attempt >> withSocket feed session

-- | Run the same session against complete messages. Supply MessagePack
-- bytes for 'OptionIndicative' and JSON bytes for the other feeds.
-- Each list is one connection. Exhaustion simulates a disconnect. Replay
-- uses a fixed protocol clock and skips reconnect backoff. Works with either runtime.
replayMarketData :: [[BS.ByteString]] -> StreamFeed -> [(StreamChannel, [Text])] -> Int
                 -> (Basic.SessionEvent -> SubscriptionState -> IO SubscriptionControl)
                 -> IO (Either StreamFailure ())
replayMarketData connections feed channels budget listener = runExceptT $ do
  initial <- marketRequest feed channels budget
  ExceptT $ runMarket initial budget listener ("offline", "offline") (pure 0) $
    \attempt -> withReplay wrap (drop attempt connections)
  where
    wrap = case streamEncoding feed of
      MsgPackOnly -> Basic.MessagePackFrame
      JsonOrMsgPack -> Basic.JsonFrame

marketRequest :: StreamFeed -> [(StreamChannel, [Text])] -> Int -> Session Basic.BasicSession
marketRequest feed channels budget = do
  unless (budget >= 0 && budget <= 5) $ throwE InvalidStreamRequest
  checked InvalidStreamRequest (Basic.newSession feed channels)

runMarket :: Basic.BasicSession -> Int
          -> (Basic.SessionEvent -> SubscriptionState -> IO SubscriptionControl)
          -> (Text, Text) -> IO Double
          -> (Int -> (Wire -> Session ()) -> IO (Either StreamFailure ()))
          -> IO (Either StreamFailure ())
runMarket initial budget listener (key, secret) clock attempt = runExceptT $ do
  state <- liftIO (newIORef initial)
  let connect n = do
        result <- liftIO $ attempt n (runMarketSession state listener key secret clock)
        case result of
          Left failure | recoverable failure -> do
            current <- liftIO (readIORef state)
            let (reset, gap) = Basic.disconnect current
            keep <- notifyMarket state listener reset gap
            when keep $
              if n < budget then connect (n + 1) else throwE failure
          _ -> ExceptT (pure result)
  connect 0
  where
    recoverable StreamDisconnected = True
    recoverable StreamTimedOut = True
    recoverable (StreamRejected problem) = retryDisposition problem == RetryWithBackoff
    recoverable _ = False

notifyMarket :: IORef Basic.BasicSession
             -> (Basic.SessionEvent -> SubscriptionState -> IO SubscriptionControl)
             -> Basic.BasicSession -> Basic.SessionEvent -> Session Bool
notifyMarket state listener current event = do
  choice <- liftIO $ listener event (Basic.subscriptions current)
  case choice of
    StopSubscriptions -> pure False
    KeepSubscriptions -> liftIO (writeIORef state current) >> pure True
    ReplaceSubscriptions channels -> do
      next <- checked InvalidStreamRequest (Basic.setSubscriptions channels current)
      liftIO (writeIORef state next)
      pure True

runMarketSession :: IORef Basic.BasicSession
                 -> (Basic.SessionEvent -> SubscriptionState -> IO SubscriptionControl)
                 -> Text -> Text -> IO Double -> Wire -> Session ()
runMarketSession state listener key secret clock wire = do
  opened <- liftIO clock
  initial <- liftIO (readIORef state)
  let elapsed = realToFrac . subtract opened <$> liftIO clock
  (ready, event) <- within (round authenticationDeadline) $ do
    (welcomed, welcomeEvents) <- readMarket wire elapsed initial
    case welcomeEvents of
      [Basic.Connected] -> pure ()
      [Basic.SessionFailed problem] -> throwE (StreamRejected problem)
      _ -> throwE UnexpectedStreamMessage
    age <- elapsed
    when (age >= authenticationDeadline) $ throwE StreamTimedOut
    (waiting, frame) <- checked InvalidStreamRequest (Basic.authenticate age key secret welcomed)
    sendMarket wire frame
    (authenticated, authEvents) <- readMarket wire elapsed waiting
    case authEvents of
      [Basic.Authenticated] -> pure (authenticated, Basic.Authenticated)
      [Basic.SessionFailed problem] -> throwE (StreamRejected problem)
      _ -> throwE UnexpectedStreamMessage
  keep <- notifyMarket state listener ready event
  when keep (consume elapsed Nothing)
  where
    consume elapsed pending = do
      current <- liftIO (readIORef state)
      command <- checked InvalidStreamRequest (Basic.nextSubscription current)
      (waiting, deadline) <- case command of
        Nothing -> pure (current, pending)
        Just (next, frame) -> do
          start <- liftIO clock
          within 15 (sendMarket wire frame)
          pure (next, Just (start + 15))
      (next, events) <- case deadline of
        Nothing -> within 120 (readMarket wire elapsed waiting)
        Just end -> do
          now <- liftIO clock
          withinMicros (ceiling ((end - now) * 1000000)) (readMarket wire elapsed waiting)
      deliver elapsed deadline next events

    deliver elapsed deadline _ [] = consume elapsed deadline
    deliver _ _ _ (Basic.SessionFailed problem : _) = throwE (StreamRejected problem)
    deliver elapsed deadline current (event : rest) = do
      keep <- notifyMarket state listener current event
      when keep $ do
        next <- liftIO (readIORef state)
        let nextDeadline = case event of
              Basic.Acknowledged -> Nothing
              Basic.UpdateRejected _ -> Nothing
              _ -> deadline
        deliver elapsed nextDeadline next rest

sendMarket :: Wire -> Basic.Frame -> Session ()
sendMarket wire frame = do
  when (BS.length (frameBytes frame) > maxFrameBytes) $ throwE InvalidStreamRequest
  send wire frame

readMarket :: Wire -> Session NominalDiffTime -> Basic.BasicSession
           -> Session (Basic.BasicSession, [Basic.SessionEvent])
readMarket wire elapsed current = do
  frame <- receive wire
  when (BS.length (frameBytes frame) > maxFrameBytes) $ throwE InvalidStreamFrame
  case (streamEncoding feed, frame) of
    (MsgPackOnly, Basic.MessagePackFrame _) -> pure ()
    (JsonOrMsgPack, Basic.JsonFrame _) -> pure ()
    _ -> throwE InvalidStreamFrame
  age <- elapsed
  case Basic.receiveFrame age frame current of
    Right result -> pure result
    Left _ -> case singleControl frame of
      Just (StreamSubscription _) -> throwE SubscriptionMismatch
      Just (StreamSuccess _) -> throwE UnexpectedStreamMessage
      _ -> throwE InvalidStreamFrame
  where
    feed = subscriptionFeed (Basic.subscriptions current)
    singleControl (Basic.MessagePackFrame bytes)
      | Right [OptionControl control] <- decodeOptionFrame feed bytes = Just control
    singleControl (Basic.JsonFrame bytes)
      | Right [control] <- decodeJsonFrame bytes = Just control
    singleControl _ = Nothing

backoff :: Int -> IO ()
backoff n = when (n > 0) $ threadDelay (1000000 * 2 ^ (n - 1))

-- Each feed has a fixed production endpoint. This conservative process-local
-- lease also covers the minute-bar entry point, independent of credentials.
{-# NOINLINE liveFeeds #-}
liveFeeds :: IORef [StreamFeed]
liveFeeds = unsafePerformIO (newIORef [])

withFeed :: StreamFeed -> IO (Either StreamFailure ()) -> IO (Either StreamFailure ())
withFeed feed action = bracket acquire release $ \acquired ->
  if acquired then action else pure (Left StreamAlreadyRunning)
  where
    acquire = atomicModifyIORef' liveFeeds $ \feeds ->
      if feed `elem` feeds then (feeds, False) else (feed : feeds, True)
    release acquired = when acquired $
      atomicModifyIORef' liveFeeds $ \feeds -> (filter (/= feed) feeds, ())

type Attempt = Int -> (Authentication -> Wire -> Session ()) -> IO (Either StreamFailure ())

runBars :: StreamFeed -> [Text] -> Int -> Listener
        -> (IO (Either StreamFailure ()) -> IO (Either StreamFailure ()))
        -> Attempt -> IO (Either StreamFailure ())
runBars feed symbols budget listener admit attempt = runExceptT $ do
  unless (feed `elem` [StockIex, CryptoUs, StreamTest]
          && "*" `notElem` symbols) $ throwE InvalidStreamRequest
  initial <- Basic.subscriptions <$> marketRequest feed [(Bars, symbols)] budget
  -- Reuse the initial desired state with no acknowledgments on every attempt.
  let connect n = do
        result <- liftIO $ attempt n (runSession initial symbols listener)
        case result of
          Left failure | failure `elem` [StreamDisconnected, StreamTimedOut] -> do
            action <- liftIO $ listener PossibleGap
            when (action == Continue) $
              if n < budget then connect (n + 1) else throwE failure
          Left failure -> throwE failure
          Right () -> pure ()
  ExceptT (admit (runExceptT (connect 0)))

runSession :: SubscriptionState -> [Text] -> Listener -> Authentication -> Wire -> Session ()
runSession initial symbols listener auth wire = do
  within (round authenticationDeadline) $ do
    transition AwaitingWelcome AwaitingAuthentication
    send wire (Basic.JsonFrame (encodeAuthentication auth))
    transition AwaitingAuthentication SessionReady
  remaining <- within 15 $ do
    commands <- checked InvalidStreamRequest (pendingSubscriptionMessages initial)
    mapM_ (send wire . Basic.JsonFrame . LBS.toStrict . encode) commands
    events <- readEvents
    case events of
      MarketControl ack@(StreamSubscription _) : rest -> do
        confirmed <- checked SubscriptionMismatch (applySubscriptionAcknowledgment ack initial)
        unless (subscriptionsConverged confirmed) $ throwE SubscriptionMismatch
        pure rest
      MarketControl (StreamError code _) : _ -> rejected code
      _ -> throwE UnexpectedStreamMessage
  deliver Subscribed remaining
  where
    readEvents = do
      frame <- frameBytes <$> receive wire
      when (BS.length frame > maxFrameBytes) $ throwE InvalidStreamFrame
      events <- checked InvalidStreamFrame $ do
        messages <- decodeJsonFrame frame
        decodeTypedMessages (subscriptionFeed initial) (map legacyMinuteBar messages)
      when (null events) $ throwE InvalidStreamFrame
      pure events
    transition from to = do
      events <- readEvents
      case events of
        [MarketControl message] -> do
          next <- checked UnexpectedStreamMessage (advanceSession from message)
          case next of
            SessionRejected problem -> throwE (StreamRejected problem)
            _ -> unless (next == to) $ throwE UnexpectedStreamMessage
        _ -> throwE UnexpectedStreamMessage
    deliver event rest = do
      action <- liftIO $ listener event
      when (action == Continue) (consume rest)
    consume [] = within 120 readEvents >>= consume
    consume (event : rest) = case event of
      MarketDataEvent (StockBarEvent MinuteBar bar) _ -> emit bar rest
      MarketDataEvent (CryptoBarEvent MinuteBar bar) _ -> emit bar rest
      MarketControl (StreamError code _) -> rejected code
      _ -> throwE UnexpectedStreamMessage
    emit bar rest
      | barSymbol bar `elem` symbols = deliver (MinuteBarReceived bar) rest
      | otherwise = throwE SubscriptionMismatch
    rejected code = throwE (StreamRejected (classifyProtocolError code))

-- The original minute-bar interface treats explicit null in these two
-- optional fields like omission. The typed market-data session stays strict.
legacyMinuteBar :: StreamMessage -> StreamMessage
legacyMinuteBar (StreamData "b" (Object bar)) =
  StreamData "b" (Object (KeyMap.filterWithKey keepField bar))
  where
    keepField key Null = key /= "n" && key /= "vw"
    keepField _ _ = True
legacyMinuteBar message = message

maxFrameBytes :: Int
maxFrameBytes = 1024 * 1024

checked :: StreamFailure -> Either e a -> Session a
checked problem = either (const (throwE problem)) pure

within :: Int -> Session a -> Session a
within seconds = withinMicros (seconds * 1000000)

withinMicros :: Int -> Session a -> Session a
withinMicros micros action
  | micros <= 0 = throwE StreamTimedOut
  | otherwise = ExceptT $ do
      result <- timeout micros (runExceptT action)
      pure $ maybe (Left StreamTimedOut) id result

-- The API selects the versioned path. Only the production data streaming
-- host can receive an authentication frame.
withSocket :: StreamFeed -> (Wire -> Session ()) -> IO (Either StreamFailure ())
withSocket feed session = bracket open release use
  where
    host = "stream.data.alpaca.markets"
    limit = WS.SizeLimit (fromIntegral maxFrameBytes)
    options = WS.defaultConnectionOptions
      { WS.connectionFramePayloadSizeLimit = limit
      , WS.connectionMessageDataSizeLimit = limit
      }
    open = runExceptT $ within 15 $ do
      url <- checked InvalidStreamRequest (streamUrl Production feed)
      path <- maybe (throwE InvalidStreamRequest) pure $
        Text.stripPrefix ("wss://" <> Text.pack host <> "/") url
      let (_, content) = Basic.contentType feed
      network $ openConnection ('/' : Text.unpack path) [("Content-Type", encodeUtf8 content)]
    openConnection path headers = do
      context <- initConnectionContext
      let params = TLS.defaultParamsClient host "443"
          tlsParams = params
            { TLS.clientShared = (TLS.clientShared params)
                { TLS.sharedCAStore = globalCertificateStore context }
            , TLS.clientSupported = (TLS.clientSupported params)
                { TLS.supportedCiphers = ciphersuite_default }
            }
      bracketOnError (connectTo context (ConnectionParams host 443 Nothing Nothing))
        connectionClose $ \tcp -> do
          -- Exact reads report EOF anywhere in a record as an IOException.
          -- Tag socket failures before TLS can wrap them as handshake errors.
          let backend = TLS.Backend
                { TLS.backendFlush = pure ()
                , TLS.backendClose = connectionClose tcp
                , TLS.backendSend = transportIO . connectionPut tcp
                , TLS.backendRecv = transportIO . connectionGetExact tcp
                }
          tls <- TLS.contextNew backend tlsParams
          TLS.handshake tls
          let receiveChunk = do
                bytes <- TLS.recvData tls
                when (BS.null bytes) (throwIO WS.ConnectionClosed)
                pure (Just bytes)
          connection <- (do
            stream <- WSStream.makeStream receiveChunk (maybe (pure ()) (TLS.sendData tls))
            WS.newClientConnection stream host path options headers)
            `onException` cleanup 4 (TLS.bye tls)
          pure (connection, TLS.bye tls `finally` TLS.contextClose tls)
    transportIO action = action `catch` \(_ :: IOException) ->
      throwIO (TLS.Uncontextualized backendDisconnected)
    release (Left _) = pure ()
    release (Right (_, close)) = cleanup 4 close
    use (Left failure) = pure (Left failure)
    use (Right (connection, _)) = runExceptT $ do
      session Wire
        { send = \frame -> network $ case frame of
            Basic.JsonFrame bytes -> WS.sendTextData connection bytes
            Basic.MessagePackFrame bytes -> WS.sendBinaryData connection bytes
        , receive = do
            message <- network (WS.receiveDataMessage connection)
            case message of
              WS.Text bytes _ -> pure (Basic.JsonFrame (LBS.toStrict bytes))
              WS.Binary bytes -> pure (Basic.MessagePackFrame (LBS.toStrict bytes))
        }
      -- Only a voluntary Stop reaches here. Discard in-flight messages
      -- until receiveDataMessage throws CloseRequest or the peer times out.
      -- Reserve four seconds of the cleanup budget for bracket's TLS close.
      liftIO $ cleanup 1 $ do
        WS.sendClose connection BS.empty
        forever (WS.receiveDataMessage connection)

    -- A closing peer or timeout must never turn Stop into a gap or retry.
    cleanup seconds action = void (runExceptT (within seconds (network action)))

-- TLS preserves this error when wrapping it in HandshakeFailed. TLS 1.3
-- can also report Error_TCP_Terminate for a peer alert during handshake.
backendDisconnected :: TLS.TLSError
backendDisconnected = TLS.Error_Misc "alpaca-market-data-client: socket I/O failed"

-- Catch transport errors only around socket calls, never around user code.
network :: forall a. IO a -> Session a
network action = ExceptT $ (Right <$> action) `catches`
  [ Handler handleConnection
  , Handler (const disconnected :: IOException -> IO (Either StreamFailure a))
  , Handler (const disconnected :: HostCannotConnect -> IO (Either StreamFailure a))
  , Handler (const disconnected :: HostNotResolved -> IO (Either StreamFailure a))
  , Handler handleTLS
  , Handler (const handshake :: WS.HandshakeException -> IO (Either StreamFailure a))
  ]
  where
    disconnected = pure (Left StreamDisconnected)
    handshake = pure (Left StreamHandshakeFailed)
    handleTLS (TLS.HandshakeFailed reason) | reason == backendDisconnected = disconnected
    handleTLS (TLS.Uncontextualized reason) | reason == backendDisconnected = disconnected
    handleTLS _ = handshake
    handleConnection WS.ConnectionClosed = disconnected
    handleConnection (WS.CloseRequest _ _) = disconnected
    handleConnection _ = pure (Left InvalidStreamFrame)
