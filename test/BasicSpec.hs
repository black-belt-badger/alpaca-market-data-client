{-# LANGUAGE OverloadedStrings #-}

module BasicSpec (spec) where

import Control.Monad (forM_)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import qualified Data.Map.Strict as Map
import qualified Data.Text as Text
import Data.Time (UTCTime (..), fromGregorian)
import Test.Hspec

import Alpaca.Client.History
import Alpaca.MarketData.Common
import Alpaca.MarketData.Crypto
import Alpaca.MarketData.News
import Alpaca.MarketData.Options
import Alpaca.MarketData.Screener
import Alpaca.Models (PageToken (..))

ok :: ByteString -> HistoryReply
ok = HistoryReply 200 []

route :: (Eq a, Show a) => BasicCall a -> ByteString -> a -> Expectation
route call body expected = do
  show call `shouldBe` "BasicCall <redacted>"
  replayBasic [ok body, ok "unused"] call `shouldBe` Right expected
  replayBasic [] call `shouldBe` Left MissingReplayPage
  forM_ ["not JSON", "null", "[]"] $ \bad ->
    replayBasic [ok bad] call `shouldBe` Left MalformedHistoryPage
  forM_ [201,204,302,400,401,403,404,500,503] $ \status ->
    replayBasic [HistoryReply status [] body] call `shouldBe` Left (HistoryStatus status)
  replayBasic [HistoryReply 429 [("X-RateLimit-Remaining","0")] body] call
    `shouldBe` Left (RateLimited (RateLimit Nothing (Just 0) Nothing))

invalid :: BasicCall a -> Expectation
invalid call = case replayBasic [] call of
  Left (InvalidHistoryRequest _) -> pure ()
  _ -> expectationFailure "invalid request reached the transport"

-- Check the token on each returned page, including at the caller's cap.
continuation :: (Eq a, Show a) => (Int -> Maybe PageToken -> BasicCall [a])
             -> (a -> Maybe PageToken) -> ByteString -> Expectation
continuation make cursor fields = do
  let token = Just (PageToken "private+/=%&")
      page raw = ok ("{" <> fields <> ",\"next_page_token\":" <> raw <> "}")
      first = page "\"private+/=%&\""
      next = page "\"next\""
      done = page "null"
      run n replies = replayBasic replies (make n Nothing)
  invalid (make 0 Nothing)
  invalid (make 1 (Just (PageToken "")))
  fmap (map cursor) (run 1 [first]) `shouldBe` Right [token]
  let resumed = make 3 token
  fmap (map cursor) (replayBasic [next,done] resumed) `shouldBe` Right [Just (PageToken "next"),Nothing]
  show resumed `shouldBe` "BasicCall <redacted>"
  replayBasic [first] (make 1 token) `shouldBe` Left RepeatedPageToken
  run 3 [first,next,first] `shouldBe` Left RepeatedPageToken
  run 2 [first] `shouldBe` Left MissingReplayPage
  run 2 [first,HistoryReply 403 [] "private"] `shouldBe` Left (HistoryStatus 403)
  forM_ [ok ("{" <> fields <> "}"), page "\"\"", page "7"] $ \bad ->
    run 2 [first,bad] `shouldBe` Left MalformedHistoryPage
  let huge = page ("\"" <> BS.replicate 22000 47 <> "\"")
  run 2 [huge] `shouldBe` Left (InvalidHistoryRequest "encoded request target exceeds 64 KiB")

spec :: Spec
spec = describe "Basic REST" $ do
  let day = fromGregorian 2026 2 3
      at = UTCTime day 0.123456789
      timestamp = "\"2026-02-03T00:00:00.123456789Z\""
      row fields = "{\"t\":" <> timestamp <> "," <> fields <> "}"
      bar volume = row ("\"o\":3,\"h\":5,\"l\":2,\"c\":4,\"n\":0,\"vw\":0,\"v\":" <> volume)
      pair = "SUN/USD"
      pairs = [pair,"ABSENT/USD"]
      symbols = defaultHistory pairs
      book = row "\"b\":[],\"a\":[{\"p\":5,\"s\":0.1},{\"p\":6,\"s\":0.25}]"
      trade = row "\"i\":77,\"tks\":\"-\",\"p\":4,\"s\":0.000000000000000001"
      quote = row "\"bp\":3,\"bs\":0.3,\"ap\":4,\"as\":0.125"
      b = CryptoBar at 3 5 2 4 0.125 0 0
      t = CryptoTrade at 77 4 0.000000000000000001 UnknownSide
      q = CryptoQuote at 3 0.3 4 0.125
      values key value = "{\"" <> key <> "\":{\"SUN/USD\":" <> value <> "},\"extra\":1}"
      page key value = BS.init (values key ("[" <> value <> "]")) <> ",\"next_page_token\":null}"
      grouped value = [CryptoPage (Map.singleton pair [value]) Nothing]
      latest value = CryptoLatest (Map.singleton pair value)
  describe "crypto" $ do
    it "CryptoBars" $ route (GetCryptoBars 2 Us symbols Day) (page "bars" (bar "0.125")) (grouped b)
    it "CryptoQuotes" $ route (GetCryptoQuotes 2 Us1 symbols) (page "quotes" quote) (grouped q)
    it "CryptoTrades" $ route (GetCryptoTrades 2 Eu1 symbols) (page "trades" trade) (grouped t)
    it "CryptoLatestBars" $ route (GetCryptoLatestBars Us pairs) (values "bars" (bar "0.125")) (latest b)
    it "CryptoLatestQuotes" $ route (GetCryptoLatestQuotes Us pairs) (values "quotes" quote) (latest q)
    it "CryptoLatestTrades" $ route (GetCryptoLatestTrades Us pairs) (values "trades" trade) (latest t)
    it "CryptoLatestOrderbooks" $ route (GetCryptoLatestOrderbooks Us pairs) (values "orderbooks" book)
      (latest (Orderbook at [] [BookLevel 5 0.1,BookLevel 6 0.25]))
    it "CryptoSnapshots" $ route (GetCryptoSnapshots Us pairs)
      (values "snapshots" ("{\"latestTrade\":" <> trade <> ",\"latestQuote\":" <> quote <> "}"))
      (latest (CryptoSnapshot (Just t) (Just q) Nothing Nothing Nothing))

  let symbol = "SUN260220P00005000"
      contracts = [symbol]
      history = defaultHistory contracts
      feed = Just Indicative
      snapshots = defaultSnapshotQuery {snapshotFeed = feed}
      fill = row "\"x\":\"J\",\"p\":1.01,\"s\":5,\"c\":\"a\""
      offer = row "\"bx\":\"X\",\"bp\":1,\"bs\":10,\"ax\":\"J\",\"ap\":2,\"as\":7,\"c\":\"B\""
      keyed key value = "{\"" <> key <> "\":{\"SUN260220P00005000\":" <> value <> "}"
      optionPage key value = keyed key ("[" <> value <> "]") <> ",\"currency\":\"USD\",\"next_page_token\":null}"
      one = Map.singleton symbol
      tick = OptionTrade at "J" 1.01 5 "a"
      ask = OptionQuote at "X" 1 10 "J" 2 7 "B"
      snapshot value = keyed "snapshots" value <> ",\"next_page_token\":null}"
      blank = OptionSnapshot Nothing Nothing Nothing Nothing Nothing Nothing Nothing
  describe "options" $ do
    it "optionBars" $ route (GetOptionBars 2 history Week) (optionPage "bars" (bar "0"))
      [OptionPage (one [OptionBar at 3 5 2 4 0 0 0]) Nothing (Just "USD")]
    it "OptionTrades" $ route (GetOptionTrades 2 history) (optionPage "trades" fill)
      [OptionPage (one [tick]) Nothing (Just "USD")]
    it "OptionLatestQuotes" $ route (GetOptionLatestQuotes contracts feed)
      (keyed "quotes" offer <> "}") (OptionLatest (one ask))
    it "OptionLatestTrades" $ route (GetOptionLatestTrades contracts feed)
      (keyed "trades" fill <> "}") (OptionLatest (one tick))
    it "OptionSnapshots" $ route (GetOptionSnapshots 2 contracts snapshots)
      (snapshot "{\"impliedVolatility\":0.2}")
      [OptionSnapshots (one blank {impliedVolatility = Just 0.2}) Nothing]
    it "OptionChain" $ route (GetOptionChain 2 "SUN" snapshots defaultChainFilters)
      (snapshot "{\"greeks\":{\"delta\":-0.1,\"gamma\":0.2,\"theta\":-1,\"vega\":2,\"rho\":-3}}")
      [OptionSnapshots (one blank {optionGreeks = Just (Greeks (-0.1) 0.2 (-1) 2 (-3))}) Nothing]
    it "OptionMetaConditions" $ route (GetOptionMetaConditions OptionQuoteTick) "{\"B\":\"Bid\"}"
      (OptionConditions (Map.singleton "B" "Bid"))
    it "OptionMetaExchanges" $ route GetOptionMetaExchanges "{\"J\":\"Jade\"}"
      (OptionExchanges (Map.singleton "J" "Jade"))

  let flags = NewsContent (Just True) (Just False)
      allNews = defaultHistory []
  it "News" $ route (GetNews 2 allNews flags)
    ("{\"news\":[{\"id\":9,\"headline\":\"Sun rises\",\"author\":\"\",\"created_at\":" <> timestamp <>
     ",\"updated_at\":" <> timestamp <> ",\"summary\":\"\",\"content\":\"\",\"images\":[]," <>
     "\"symbols\":[],\"source\":\"Lab\",\"url\":null}],\"next_page_token\":null}")
    [NewsPage [NewsArticle 9 "Sun rises" "" at at "" (Just "") [] [] "Lab" Nothing] Nothing]
  it "MostActives" $ route (GetMostActives (Just ByTrades) (Just 100))
    ("{\"most_actives\":[{\"symbol\":\"SUN\",\"volume\":20,\"trade_count\":4}],\"last_updated\":" <> timestamp <> "}")
    (MostActives [MostActive "SUN" 20 4] at)
  it "Movers" $ route (GetMovers Crypto (Just 1))
    ("{\"market_type\":\"crypto\",\"last_updated\":" <> timestamp <> ",\"gainers\":[],\"losers\":[" <>
     "{\"symbol\":\"SUN/USD\",\"price\":3,\"change\":-1,\"percent_change\":-25}]}")
    (Movers [] [Mover pair 3 (-1) (-25)] Crypto at)

  describe "paged results" $ do
    let withToken h token = h {historyPageToken = token}
        snap token = snapshots {snapshotPageToken = token}
    it "CryptoBars" $ continuation (\n p -> GetCryptoBars n Eu1 (withToken symbols p) Day) cryptoPageToken "\"bars\":{}"
    it "CryptoQuotes" $ continuation (\n p -> GetCryptoQuotes n Us (withToken symbols p)) cryptoPageToken "\"quotes\":{}"
    it "CryptoTrades" $ continuation (\n p -> GetCryptoTrades n Us1 (withToken symbols p)) cryptoPageToken "\"trades\":{}"
    it "optionBars" $ continuation (\n p -> GetOptionBars n (withToken history p) Week) optionPageToken "\"bars\":{}"
    it "OptionTrades" $ continuation (\n p -> GetOptionTrades n (withToken history p)) optionPageToken "\"trades\":{}"
    it "OptionSnapshots" $ continuation (\n p -> GetOptionSnapshots n contracts (snap p)) optionNextToken "\"snapshots\":{}"
    it "OptionChain" $ continuation (\n p -> GetOptionChain n "SUN" (snap p) defaultChainFilters)
      optionNextToken "\"snapshots\":{}"
    it "News" $ continuation (\n p -> GetNews n (withToken allNews p) flags) nextNewsToken "\"news\":[]"

  it "validates the documented ranges before transport" $ do
    forM_ [0,10001] $ \n -> do
      invalid (GetCryptoBars 1 Us symbols {historyLimit = Just n} Day)
      invalid (GetOptionTrades 1 history {historyLimit = Just n})
    forM_ [0,1001] $ \n -> do
      invalid (GetOptionSnapshots 1 contracts snapshots {snapshotLimit = Just n})
      invalid (GetOptionChain 1 "SUN" snapshots {snapshotLimit = Just n} defaultChainFilters)
    forM_ [0,51] $ \n -> do
      invalid (GetNews 1 allNews {historyLimit = Just n} flags)
      invalid (GetMovers Stocks (Just n))
    forM_ [0,101] $ \n -> do
      invalid (GetMostActives Nothing (Just n))
      let ss = replicate n symbol
      invalid (GetOptionBars 1 (defaultHistory ss) Day)
      invalid (GetOptionTrades 1 (defaultHistory ss))
      invalid (GetOptionLatestQuotes ss feed)
      invalid (GetOptionLatestTrades ss feed)
      invalid (GetOptionSnapshots 1 ss snapshots)
    invalid (GetNews 1 allNews {historyStart = Just (AtUTC at), historyEnd = Just (DateOnly day)} flags)
    invalid (GetCryptoLatestOrderbooks Us [])
    invalid (GetCryptoTrades 1 Us (defaultHistory ["A,B"]))
    invalid (GetCryptoBars 1 Us symbols (Minutes 60))
    invalid (GetOptionBars 1 history (Months 5))
    forM_ ["",".","..","A,B","A B"] $ \s -> invalid (GetOptionChain 1 s snapshots defaultChainFilters)
    invalid (GetOptionChain 1 "SUN" snapshots defaultChainFilters {strikePriceGte = Just 1, strikePriceLte = Just 0})
    invalid (GetOptionChain 1 "SUN" snapshots defaultChainFilters
      {expirationDate = Just day, expirationDateGte = Just (fromGregorian 2026 2 4)})

  it "bounds the encoded path and query together and escapes UTF-8 once" $ do
    let prefix = "/v1beta1/options/snapshots/%C5%81%2F%25"
        suffix = "?root_symbol=R%26%2F"
        padding = Text.replicate (65536 - BS.length prefix - BS.length suffix) "x"
        chain s = GetOptionChain 1 ("Ł/%" <> s) defaultSnapshotQuery defaultChainFilters {rootSymbol = Just "R&/"}
        empty = ok "{\"snapshots\":{},\"next_page_token\":null}"
    fmap fst (replayBasicWithTargets [empty] (chain padding))
      `shouldBe` Right [prefix <> BS.replicate (Text.length padding) 120 <> suffix]
    invalid (chain (padding <> "x"))
