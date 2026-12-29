{-# LANGUAGE OverloadedStrings #-}

module Alpaca.Client.History.Manager (newHistoryManager, newActionManager) where

import Control.Monad (join, unless, void, when)
import qualified Data.ByteString.Char8 as BS
import Data.Char (isAlphaNum, isAscii, toLower)
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.Maybe (isJust)
import qualified Network.HTTP.Client.Internal as HTTP
import Network.HTTP.Client.TLS (tlsManagerSettings)
import Numeric (readHex)

-- http-client counts the terminating blank line toward this limit.
maxHeaderLines :: Int
maxHeaderLines = 100

-- http-client 0.7.19 handles 100 and 103 specially, but can otherwise
-- return an interim response and pool the connection with the final reply
-- still on it. Filter complete informational sections at the TLS boundary
-- for our bodyless GETs, including through a CONNECT proxy.
newHistoryManager :: IO HTTP.Manager
newHistoryManager = HTTP.newManager settings

-- A stream owns its socket until release. Even an empty or fully consumed
-- response must close immediately, including when a peer offers keep-alive.
newActionManager :: IO HTTP.Manager
newActionManager = HTTP.newManager settings { HTTP.managerIdleConnectionCount = 0 }

settings :: HTTP.ManagerSettings
settings = tlsManagerSettings
  { HTTP.managerRetryableException = const False
  -- Allow one internal Connection field after enforcing the wire limit.
  , HTTP.managerMaxNumberHeaders = Just (HTTP.MaxNumberHeaders (maxHeaderLines + 1))
  , HTTP.managerTlsConnection = do
      connect <- HTTP.managerTlsConnection tlsManagerSettings
      pure $ \addr host port -> connect addr host port >>= responseConnection
  , HTTP.managerTlsProxyConnection = do
      connect <- HTTP.managerTlsProxyConnection tlsManagerSettings
      pure $ \tunnel check host addr proxy port ->
        connect tunnel check host addr proxy port >>= responseConnection
  }

finalHeaders :: HTTP.Connection -> IO (Bool, BS.ByteString)
finalHeaders conn = statusLine 16
  where
    readLine = HTTP.connectionReadLine (HTTP.managerMaxHeaderLength tlsManagerSettings) conn
    statusLine :: Int -> IO (Bool, BS.ByteString)
    statusLine left = do
      line <- readLine
      case BS.words line of
        [] -> next left
        version : code : _ | version == "HTTP/1.1" || version == "HTTP/1.0"
                           , BS.length code == 3, BS.head code == '1'
                           , BS.all (\c -> c >= '0' && c <= '9') code -> do
          -- There is no supported upgrade. Never pool an upgraded socket.
          when (code == "101") (HTTP.throwHttp (HTTP.InvalidStatusLine line))
          void (readFields maxHeaderLines)
          next left
        _ : code : _ -> do
          fields <- readFields (maxHeaderLines - 1)
          (chunked, normalized) <- finalFields code fields
          pure (chunked, BS.intercalate "\r\n" (line : normalized ++ ["", ""]))
        _ -> HTTP.throwHttp (HTTP.InvalidStatusLine line)
    next 0 = HTTP.throwHttp HTTP.TooManyHeaderFields
    next n = statusLine (n - 1)
    readFields :: Int -> IO [BS.ByteString]
    readFields n = do
      line <- readLine
      if BS.null line
        then pure []
        else do
          when (n == 0) (HTTP.throwHttp HTTP.TooManyHeaderFields)
          (line :) <$> readFields (n - 1)

-- http-client 0.7.19 only checks the first Connection field for the
-- literal "close". It also pools a body read to EOF. Signal both cases
-- before the body reader can release the connection, even for empty bodies.
finalFields :: BS.ByteString -> [BS.ByteString] -> IO (Bool, [BS.ByteString])
finalFields code fields = do
  lengthValue <- case traverse decimal lengths of
    Just [] -> pure Nothing
    Just (n : rest) | all (== n) rest -> pure (Just n)
    _ -> HTTP.throwHttp (HTTP.InvalidHeader "Content-Length")
  chunked <- case codings of
    [] -> pure False
    ["chunked"] | not (isJust lengthValue) -> pure True
    _ -> HTTP.throwHttp (HTTP.InvalidHeader "Transfer-Encoding")
  let close = ["Connection: close" | closeToken || (hasBody && not (chunked || isJust lengthValue))]
      framing = ["Transfer-Encoding: chunked" | chunked]
             ++ ["Content-Length: " <> BS.pack (show n) | Just n <- [lengthValue]]
      other = [raw | (raw, (name, _)) <- zip fields headers,
                     name /= "transfer-encoding", name /= "content-length"]
  pure (hasBody && chunked, close ++ framing ++ other)
  where
    headers = map splitField fields
    trim = BS.dropWhileEnd space . BS.dropWhile space
    space c = c == ' ' || c == '\t'
    -- Match the field name normalization used by http-client.
    fieldName = BS.map toLower . BS.dropWhileEnd (== ' ') . BS.dropWhile (== ' ')
    splitField field = case BS.break (== ':') field of
      (_, "") -> ("", "")
      (name, value) -> (fieldName name, trim (BS.drop 1 value))
    closeToken = "close" `elem` values "connection"
    values name = [BS.map toLower (trim part) | (key, value) <- headers, key == name,
                                              part <- if BS.null value then [value] else BS.split ',' value]
    lengths = values "content-length"
    codings = values "transfer-encoding"
    hasBody = code /= "204" && code /= "304"
    decimal value
      | not (BS.null value) && BS.all (\c -> c >= '0' && c <= '9') value
      , Just (n, _) <- BS.readInteger value, n <= toInteger (maxBound :: Int) = Just n
      | otherwise = Nothing

-- Validate chunk boundaries before http-client dechunks the body. Reset
-- the reader at every GET so a pooled socket can serve the next response.
-- Keep http-client's unread buffer separate from the TLS buffer.
responseConnection :: HTTP.Connection -> IO HTTP.Connection
responseConnection conn = do
  let raw = HTTP.connectionRead conn
      readLine = chunkLine conn
  next <- newIORef raw
  let headers = do
        (chunked, bytes) <- finalHeaders conn
        writeIORef next (if chunked then sizeLine else raw)
        pure bytes
      write bytes = do
        HTTP.connectionWrite conn bytes
        writeIORef next headers
      sizeLine = do
        line <- readLine
        case readHex (BS.unpack line) of
          [(n, suffix)] | n <= toInteger (maxBound :: Int), validExtensions suffix -> do
            writeIORef next (if n == 0 then trailers maxHeaderLines else payload (fromInteger n))
            pure (line <> "\r\n")
          _ -> HTTP.throwHttp HTTP.InvalidChunkHeaders
      trailers left = do
        line <- readLine
        let (name, value) = BS.break (== ':') line
        unless (BS.null line) $ do
          unless (left > 1 && not (BS.null name || BS.null value)
                  && BS.all tokenChar name && BS.all fieldChar value)
            (HTTP.throwHttp HTTP.InvalidChunkHeaders)
          writeIORef next (trailers (left - 1))
        pure (line <> "\r\n")
      payload remaining = do
        bytes <- raw
        let (part, rest) = BS.splitAt remaining bytes
            left = remaining - BS.length part
        unless (BS.null rest) (HTTP.connectionUnread conn rest)
        writeIORef next (if left == 0 then terminator else payload left)
        pure part
      terminator = do
        line <- readLine
        unless (BS.null line) (HTTP.throwHttp HTTP.InvalidChunkHeaders)
        writeIORef next sizeLine
        pure "\r\n"
  HTTP.makeConnection (join (readIORef next)) write (HTTP.connectionClose conn)

-- HTTP chunk framing requires CRLF even when the enclosed SSE uses LF or
-- CR. connectionReadLine discards this distinction. Retain at most 4 KiB
-- of chunk metadata plus a possible split CR before consuming the LF.
chunkLine :: HTTP.Connection -> IO BS.ByteString
chunkLine conn = go 4097 []
  where
    go remaining parts = do
      bytes <- HTTP.connectionRead conn
      let (part, suffix) = BS.break (== '\n') bytes
      when (BS.null bytes || BS.length part > remaining)
        (HTTP.throwHttp HTTP.InvalidChunkHeaders)
      case BS.uncons suffix of
        Nothing -> go (remaining - BS.length part) (part : parts)
        Just (_, rest) -> do
          unless (BS.null rest) (HTTP.connectionUnread conn rest)
          case BS.stripSuffix "\r" (BS.concat (reverse (part : parts))) of
            Nothing -> HTTP.throwHttp HTTP.InvalidChunkHeaders
            Just line -> pure line

-- RFC 9112 chunk extensions are optional names with an optional token or
-- quoted value. An invalid suffix on the last chunk cannot certify EOF.
validExtensions :: String -> Bool
validExtensions "" = True
validExtensions suffix = case trim suffix of
  ';' : rest -> token (trim rest) afterName
  _ -> False
  where
    trim = dropWhile (\c -> c == ' ' || c == '\t')
    token input accept = case span tokenChar input of
      ("", _) -> False
      (_, more) -> accept more
    afterName rest = case trim rest of
      '=' : value -> case trim value of
        '"' : more -> quoted more
        other -> token other validExtensions
      _ -> validExtensions rest
    quoted ('"' : rest) = validExtensions rest
    quoted ('\\' : c : rest) = fieldChar c && quoted rest
    quoted (c : rest) = fieldChar c && quoted rest
    quoted [] = False

tokenChar :: Char -> Bool
tokenChar c = (isAscii c && isAlphaNum c) || c `elem` ("!#$%&'*+-.^_`|~" :: String)

fieldChar :: Char -> Bool
fieldChar c = c == '\t' || (c >= ' ' && c /= '\DEL')
