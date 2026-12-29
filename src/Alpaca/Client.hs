-- | Read-only Alpaca market data. Use 'mkCredentials' for authenticated
-- requests. Choose a 'StockCall' for 'fetchStock', a 'BasicCall' for
-- 'fetchBasic' (crypto, options, news and screeners) or an 'EventCall' for
-- 'fetchEvent' (event contracts and corporate actions). Use 'fetchBars'
-- for the original stock and crypto bars interface. Link the executable
-- with @-threaded@ for 'streamMarketData', 'streamBars' and 'streamCorporateActions'.
-- All replay functions work on either runtime without credentials or
-- network access.
module Alpaca.Client
  ( Credentials, mkCredentials
  , module Alpaca.Client.CorporateActions
  , module Alpaca.Client.History
  , module Alpaca.Client.Stream
  ) where

import Alpaca.Client.CorporateActions
import Alpaca.Client.Credentials (Credentials, mkCredentials)
import Alpaca.Client.History
import Alpaca.Client.Stream
