{-# LANGUAGE OverloadedStrings #-}

-- | Internal conversions for the two fixed Alpaca transports.
module Alpaca.Client.Credentials
  ( Credentials, mkCredentials, authentication, authenticationTokens, credentialHeaders ) where

import Alpaca.Streaming.Session (Authentication, mkAuthentication)
import Data.Char (isAscii, isSpace)
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Text.Encoding (encodeUtf8)
import Network.HTTP.Types (RequestHeaders)

-- | A validated API key pair. Intentionally has no 'Show' instance.
data Credentials = Credentials Authentication Text Text

-- | Require nonempty printable ASCII tokens for both authentication methods.
-- Validation failures never include the supplied key or secret.
mkCredentials :: Text -> Text -> Either Text Credentials
mkCredentials key secret = do
  auth <- mkAuthentication key secret
  if any (Text.any (\c -> not (isAscii c) || isSpace c)) [key, secret]
    then Left "Alpaca credentials must be printable ASCII tokens without spaces"
    else Right (Credentials auth key secret)

authentication :: Credentials -> Authentication
authentication (Credentials auth _ _) = auth

authenticationTokens :: Credentials -> (Text, Text)
authenticationTokens (Credentials _ key secret) = (key, secret)

credentialHeaders :: Credentials -> RequestHeaders
credentialHeaders (Credentials _ key secret) =
  [ ("APCA-API-KEY-ID", encodeUtf8 key)
  , ("APCA-API-SECRET-KEY", encodeUtf8 secret)
  ]
