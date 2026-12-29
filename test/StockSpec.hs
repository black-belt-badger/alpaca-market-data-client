{-# LANGUAGE OverloadedStrings #-}

module StockSpec (spec) where

import Control.Monad (forM_)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import qualified Data.Map.Strict as Map
import qualified Data.Text as Text
import Data.Time (UTCTime (..), fromGregorian)
import Test.Hspec

import Alpaca.Client.History
import Alpaca.MarketData.Common (Timeframe (..), Sort (..))
import Alpaca.MarketData.Stocks
import Alpaca.Models (PageToken (..))

ok :: ByteString -> HistoryReply
ok = HistoryReply 200 []

-- Synthetic wire values. Check the public result, including precision and
-- optional fields, and reject a different envelope or an invalid row.
route :: (Eq a, Show a) => StockCall a -> ByteString -> a -> ByteString -> Expectation
route call body expected malformed = do
  replayStock [ok body] call `shouldBe` Right expected
  replayStock [] call `shouldBe` Left MissingReplayPage
  forM_ ["not JSON", "null", malformed] $ \bad ->
    replayStock [ok bad] call `shouldBe` Left MalformedHistoryPage
  forM_ [201,204,302,400,401,403,404,500,503] $ \status ->
    replayStock [HistoryReply status [] body] call `shouldBe` Left (HistoryStatus status)
  replayStock [HistoryReply 429 [("X-RateLimit-Reset","12")] body] call
    `shouldBe` Left (RateLimited (RateLimit Nothing Nothing (Just 12)))
  client <- newHistoryClient Nothing
  fetchStock client call `shouldReturn` Left MissingHistoryCredentials

invalid :: StockCall a -> Expectation
invalid call = case replayStock [] call of
  Left (InvalidHistoryRequest _) -> pure ()
  _ -> expectationFailure "invalid request reached the transport"

spec :: Spec
spec = describe "US stocks" $ do
  let h = defaultStockHistory
      l = defaultLatestOptions
      syms = ["NEW","MISSING"]
      timestamp = UTCTime (fromGregorian 2019 1 4) 0.123456789
      time = "\"t\":\"2019-01-04T00:00:00.123456789Z\""
      bar = "{" <> time <> ",\"o\":1,\"h\":2,\"l\":0,\"c\":1.000000000000000001,"
         <> "\"v\":42,\"n\":2,\"vw\":1.5,\"other\":true}"
      trade = "{" <> time <> ",\"i\":18446744073709551615,\"x\":\"Q\",\"p\":1.5,"
           <> "\"s\":42,\"c\":[\"@\",\"I\"],\"z\":\"C\",\"f\":\" \",\"u\":\"corrected\"}"
      quote = "{" <> time <> ",\"bx\":\" \",\"bp\":0,\"bs\":0,\"ax\":\"V\","
           <> "\"ap\":2,\"as\":4,\"c\":[\"B\",\"A\"],\"z\":\"N\"}"
      auction = "{\"d\":\"2019-01-04\",\"o\":[{" <> time <> ",\"x\":\"Q\",\"p\":1,\"c\":\"O\"}],\"c\":[]}"
      b = StockBar timestamp 1 2 0 1.000000000000000001 42 2 1.5
      t = StockTrade timestamp maxBound "Q" 1.5 42 ["@","I"] "C" (Just ' ') (Just Corrected)
      q = StockQuote timestamp " " 0 0 "V" 2 4 ["B","A"] "N"
      a = DailyAuctions (utctDay timestamp) [Auction timestamp "Q" 1 "O" Nothing] []
      usd = Just "USD"
      many key value = "{\"" <> key <> "\":{\"NEW\":" <> value <> "},\"currency\":\"USD\"}"
      single key value = "{\"symbol\":\"NEW\",\"" <> key <> "\":" <> value <> ",\"currency\":\"USD\"}"
      page envelope key value = BS.init (envelope key ("[" <> value <> "]")) <> ",\"next_page_token\":null}"
      grouped value = [StockPage (Map.singleton "NEW" [value]) Nothing usd]
      flat value = [SingleStockPage "NEW" [value] Nothing usd]
      latest value = LatestStocks (Map.singleton "NEW" value) usd
      one value = LatestStock "NEW" value usd
      snapshot = StockSnapshot Nothing Nothing (Just t) Nothing (Just b) Nothing Nothing
      snap = "{\"latestTrade\":" <> trade <> ",\"minuteBar\":" <> bar <> "}"
  describe "typed public calls" $ do
    it "StockAuctions" $ route (GetStockAuctions 2 syms h) (page many "auctions" auction)
      (grouped a) (page single "auctions" auction)
    it "StockAuctionSingle" $ route (GetStockAuctionSingle 2 "NEW" h) (page single "auctions" auction)
      (flat a) (page single "auctions" "{\"d\":\"2019-01-04\",\"o\":[]}")
    it "StockBars" $ route (GetStockBars 2 syms h Day []) (page many "bars" bar)
      (grouped b) (page many "bars" ("{" <> time <> ",\"o\":1,\"h\":2,\"l\":0,\"c\":1,\"v\":42}"))
    it "StockBarSingle" $ route (GetStockBarSingle 2 "NEW" h Day []) (page single "bars" bar)
      (flat b) (page many "bars" bar)
    it "StockTrades" $ route (GetStockTrades 2 syms h) (page many "trades" trade)
      (grouped t) (page single "trades" trade)
    it "StockTradeSingle" $ route (GetStockTradeSingle 2 "NEW" h) (page single "trades" trade)
      (flat t) (page many "trades" trade)
    it "StockQuotes" $ route (GetStockQuotes 2 syms h) (page many "quotes" quote)
      (grouped q) (page single "quotes" quote)
    it "StockQuoteSingle" $ route (GetStockQuoteSingle 2 "NEW" h) (page single "quotes" quote)
      (flat q) (page many "quotes" quote)
    it "StockLatestBars" $ route (GetStockLatestBars syms l) (many "bars" bar)
      (latest b) (page many "bars" bar)
    it "StockLatestBarSingle" $ route (GetStockLatestBarSingle "NEW" l) (single "bar" bar)
      (one b) (many "bars" bar)
    it "StockLatestTrades" $ route (GetStockLatestTrades syms l) (many "trades" trade)
      (latest t) (many "trades" "[]")
    it "StockLatestTradeSingle" $ route (GetStockLatestTradeSingle "NEW" l) (single "trade" trade)
      (one t) (single "trade" "null")
    it "StockLatestQuotes" $ route (GetStockLatestQuotes syms l) (many "quotes" quote)
      (latest q) (many "quotes" "{}")
    it "StockLatestQuoteSingle" $ route (GetStockLatestQuoteSingle "NEW" l) (single "quote" quote)
      (one q) ("{\"quote\":" <> quote <> "}")
    it "StockSnapshots" $ route (GetStockSnapshots syms l) ("{\"NEW\":" <> snap <> "}")
      (StockSnapshots (Map.singleton "NEW" snapshot)) snap
    it "StockSnapshotSingle" $ route (GetStockSnapshotSingle "NEW" l)
      (single "latestQuote" quote) (StockSnapshot (Just "NEW") usd Nothing (Just q) Nothing Nothing Nothing)
      "{\"latestQuote\":false}"
    it "ignores unknown object fields in either stock snapshot envelope" $ do
      let extra = "{\"metadata\":{\"symbol\":\"metadata\"}}"
          empty = StockSnapshot Nothing Nothing Nothing Nothing Nothing Nothing Nothing
      replayStock [ok extra] (GetStockSnapshotSingle "NEW" l) `shouldBe` Right empty
      replayStock [ok ("{\"NEW\":" <> extra <> "}")] (GetStockSnapshots syms l)
        `shouldBe` Right (StockSnapshots (Map.singleton "NEW" empty))
    it "StockMetaConditions" $ route (GetStockMetaConditions QuoteTick TapeB) "{\"X\":\"Name\"}"
      (StockConditions (Map.singleton "X" "Name")) "{\"X\":null}"
    it "StockMetaExchanges" $ route (GetStockMetaExchanges (Just (Latest Iex))) "{\"V\":\"Venue\"}"
      (StockExchanges (Map.singleton "V" "Venue")) "{\"V\":1}"

  describe "continuations" $ do
    let history = h {stockAsOf = Just (AsOf (fromGregorian 2021 1 2)), stockLimit = Just 1,
                     stockFeed = Just Iex, stockCurrency = Just "USD", stockSort = Just Asc}
        start = GetStockTrades 1 syms history
        more = ok ("{\"trades\":{\"NEW\":[" <> trade <> "]},\"next_page_token\":\"p+/%=\"}")
        empty = ok "{\"trades\":{},\"next_page_token\":\"other\"}"
        done = ok "{\"trades\":{},\"next_page_token\":null}"
        call n = GetStockTrades n syms history
        prefix = "/v2/stocks/trades?symbols=NEW%2CMISSING&limit=1&sort=asc"
        suffix = "&asof=2021-01-02&feed=iex&currency=USD"
    it "retains a partial page under the mapped name and resumes through an empty page" $ do
      let token = Just (PageToken "p+/%=")
      replayStockWithTargets [more] start `shouldBe`
        Right ([prefix <> suffix], [StockPage (Map.singleton "NEW" [t]) token Nothing])
      Just resumed <- pure (nextStockPage token history)
      fmap fst (replayStockWithTargets [empty,done] (GetStockTrades 5 syms resumed))
        `shouldBe` Right [prefix <> "&page_token=p%2B%2F%25%3D" <> suffix,
                          prefix <> "&page_token=other" <> suffix]
    it "retains the returned symbol and cursor on a single-symbol page" $ do
      let reply = ok "{\"symbol\":\"OLD\",\"trades\":[],\"next_page_token\":\"resume\"}"
      replayStock [reply] (GetStockTradeSingle 1 "NEW" h {stockAsOf = Just NoMapping})
        `shouldBe` Right [SingleStockPage "OLD" [] (Just (PageToken "resume")) Nothing]
    it "rejects cycles including the starting token at the page cap" $ do
      replayStock [more,empty,more] (call 3) `shouldBe` Left RepeatedPageToken
      let resumed = history {stockPageToken = Just (PageToken "other")}
      replayStock [empty] (GetStockTrades 1 syms resumed) `shouldBe` Left RepeatedPageToken
    it "fails the whole traversal on a missing, empty or malformed cursor or a later error" $ do
      forM_ ["{\"trades\":{}}","{\"trades\":{},\"next_page_token\":\"\"}",
             "{\"trades\":{},\"next_page_token\":1}"] $ \bad ->
        replayStock [more,ok bad] (call 2) `shouldBe` Left MalformedHistoryPage
      replayStock [more] (call 2) `shouldBe` Left MissingReplayPage
      replayStock [more,HistoryReply 403 [] "private"] (call 2) `shouldBe` Left (HistoryStatus 403)
    it "bounds encoded cursors on subsequent pages and redacts calls" $ do
      let huge = ok ("{\"trades\":{},\"next_page_token\":\"" <> BS.replicate 23000 47 <> "\"}")
      replayStock [huge] (call 2) `shouldBe` Left (InvalidHistoryRequest "encoded request target exceeds 64 KiB")
      show (GetStockTrades 1 syms h {stockPageToken = Just (PageToken "private")})
        `shouldBe` "StockCall <redacted>"

  it "validates the page budget, auction feed, bounds, sizes and selectors before transport" $ do
    forM_ [-1,0] $ \n -> invalid (GetStockTrades n syms h)
    forM_ [0,10001] $ \n -> invalid (GetStockBarSingle 1 "NEW" h {stockLimit = Just n} Day [])
    forM_ [Iex, Boats, Bruce, Otc] $ \feed -> do
      invalid (GetStockAuctions 1 syms h {stockFeed = Just feed})
      invalid (GetStockAuctionSingle 1 "NEW" h {stockFeed = Just feed})
    invalid (GetStockBars 1 syms h (Minutes 60) [])
    invalid (GetStockTrades 1 syms h {stockPageToken = Just (PageToken "")})
    invalid (GetStockQuotes 1 syms h {stockStart = Just (AtTime timestamp),
                                     stockEnd = Just (OnDate (utctDay timestamp))})
    invalid (GetStockLatestBars [] l)
    invalid (GetStockLatestTradeSingle ".." l)
    invalid (GetStockSnapshots ["A,B"] l)
    invalid (GetStockLatestQuotes syms l {latestCurrency = Just "usd"})
    invalid (GetStockTradeSingle 1 "NEW" h {stockCurrency = Just "EU"})
  it "enforces the target cap after path encoding, even for an unpaged request" $ do
    let symbol = "/" <> Text.replicate (65536 - BS.length "/v2/stocks/%2F/snapshot") "a"
    fmap (map BS.length . fst) (replayStockWithTargets [ok "{}"] (GetStockSnapshotSingle symbol l))
      `shouldBe` Right [65536]
    invalid (GetStockSnapshotSingle (symbol <> "a") l)
