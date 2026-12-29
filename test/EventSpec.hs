{-# LANGUAGE OverloadedStrings #-}

module EventSpec (spec) where

import Control.Monad (forM_)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import qualified Data.Text as Text
import Data.Time (UTCTime (..), fromGregorian)
import Test.Hspec

import Alpaca.Client.History
import Alpaca.MarketData.Common (Timeframe (..))
import Alpaca.MarketData.CorporateActions
import Alpaca.MarketData.EventContracts
import Alpaca.Models (PageToken (..))

ok :: ByteString -> HistoryReply
ok = HistoryReply 200 []

route :: (Eq a, Show a) => EventCall a -> ByteString -> a -> Expectation
route call body expected = do
  show call `shouldBe` "EventCall <redacted>"
  replayEvent [ok body, ok "unused"] call `shouldBe` Right expected
  replayEvent [] call `shouldBe` Left MissingReplayPage
  forM_ ["not JSON", "null", "[]"] $ \bad ->
    replayEvent [ok bad] call `shouldBe` Left MalformedHistoryPage
  forM_ [201,204,302,400,401,403,404,500,503] $ \status ->
    replayEvent [HistoryReply status [] body] call `shouldBe` Left (HistoryStatus status)
  replayEvent [HistoryReply 429 [("X-RateLimit-Remaining","0")] body] call
    `shouldBe` Left (RateLimited (RateLimit Nothing (Just 0) Nothing))

invalid :: EventCall a -> Expectation
invalid call = case replayEvent [] call of
  Left (InvalidHistoryRequest _) -> pure ()
  _ -> expectationFailure "invalid request reached the transport"

paging :: (Eq a, Show a) => (Int -> Maybe PageToken -> EventCall [a])
       -> (a -> Maybe PageToken) -> ByteString -> a -> Expectation
paging make cursor fields empty = do
  let page raw = "{" <> fields <> ",\"next_page_token\":" <> raw <> "}"
      first = ok (page "\"first\"")
      second = ok (page "\"second\"")
      done = page "null"
      token = Just (PageToken "first")
      run n replies = replayEvent replies (make n Nothing)
  route (make 3 Nothing) done [empty]
  invalid (make 0 Nothing)
  invalid (make 1 (Just (PageToken "")))
  fmap (map cursor) (run 1 [first]) `shouldBe` Right [token]
  fmap (map cursor) (run 3 [first, ok done]) `shouldBe` Right [token, Nothing]
  run 3 [first] `shouldBe` Left MissingReplayPage
  run 3 [first, second, first] `shouldBe` Left RepeatedPageToken
  replayEvent [second, first] (make 2 token) `shouldBe` Left RepeatedPageToken
  run 2 [first, ok (page "\"\"")] `shouldBe` Left MalformedHistoryPage
  run 2 [first, HistoryReply 403 [] "private"] `shouldBe` Left (HistoryStatus 403)

spec :: Spec
spec = describe "event contracts and corporate actions" $ do
  let symbols = ["Case-A"]
      start = UTCTime (fromGregorian 2031 5 1) 0
      history = eventHistory Kalshi symbols start
      prices token = history {pricingPageToken = token}
      catalog q token = q {catalogToken = token}
      actions token = defaultActionQuery {actionPageToken = token}
  it "replays every single request and distinguishes empty results from errors" $ do
    route (GetEventContractLatestBars Kalshi symbols) "{\"bars\":{}}" (EventLatest mempty)
    route (GetEventContractLatestQuotes Kalshi symbols) "{\"quotes\":{}}" (EventLatest mempty)
    route (GetEventContractLatestTrades Kalshi symbols) "{\"trades\":{}}" (EventLatest mempty)
    route (GetEventContractSnapshots Kalshi symbols) "{\"snapshots\":{}}" (EventLatest mempty)
    route (ListEventContractCategories []) "{}" (Categories mempty)

  it "checks all seven traversals, including cycles back to the initial cursor at the cap" $ do
    paging (\n t -> GetEventContractBars n (prices t) Day) eventNextToken
      "\"bars\":{}" (EventPage mempty Nothing)
    paging (\n -> GetEventContractQuotes n . prices) eventNextToken
      "\"quotes\":{}" (EventPage mempty Nothing)
    paging (\n -> GetEventContractTrades n . prices) eventNextToken
      "\"trades\":{}" (EventPage mempty Nothing)
    paging (\n -> ListEventContractSeries n . catalog defaultSeries) catalogNextToken
      "\"series\":[]" (CatalogPage [] Nothing)
    paging (\n -> ListEventContractEvents n . catalog defaultEvents) catalogNextToken
      "\"events\":[]" (CatalogPage [] Nothing)
    paging (\n -> ListEventContractContracts n . catalog defaultContracts) catalogNextToken
      "\"contracts\":[]" (CatalogPage [] Nothing)
    paging (\n -> GetCorporateActions n . actions) actionNextToken
      "\"corporate_actions\":{}" (ActionPage mempty mempty Nothing)

  it "rejects invalid limits, selectors and ranges locally" $ do
    forM_ [0,10001] $ \n -> do
      let q = history {pricingLimit = Just n}
      invalid (GetEventContractBars 1 q Day)
      invalid (GetEventContractQuotes 1 q)
      invalid (GetEventContractTrades 1 q)
    forM_ [0,5001] $ \n -> do
      invalid (ListEventContractEvents 1 defaultEvents {catalogLimit = Just n})
      invalid (ListEventContractSeries 1 defaultSeries {catalogLimit = Just n})
      invalid (ListEventContractContracts 1 defaultContracts {catalogLimit = Just n})
    forM_ [0,1001] $ \n -> invalid (GetCorporateActions 1 defaultActionQuery {actionLimit = Just n})
    forM_ [[], ["a,b"], ["a b"], replicate 1001 "X"] $ \ss -> do
      let q = history {pricingSymbols = ss}
      invalid (GetEventContractBars 1 q Day)
      invalid (GetEventContractQuotes 1 q)
      invalid (GetEventContractTrades 1 q)
      invalid (GetEventContractLatestBars Kalshi ss)
      invalid (GetEventContractLatestQuotes Kalshi ss)
      invalid (GetEventContractLatestTrades Kalshi ss)
      invalid (GetEventContractSnapshots Kalshi ss)
    forM_ [Minutes 0, Minutes 60, Hours 0, Hours 24, Months 5] $ \frame ->
      invalid (GetEventContractBars 1 history frame)
    invalid (GetEventContractTrades 1 history {pricingEnd = Just (UTCTime (fromGregorian 2031 4 30) 0)})
    invalid (ListEventContractSeries 1 defaultSeries {catalogFilters = SeriesFilters ["a,b"]})
    invalid (ListEventContractEvents 1 defaultEvents {catalogCategories = [" "]})
    invalid (ListEventContractContracts 1 defaultContracts
      {catalogFilters = ContractFilters [] ["bad symbol"] [] Nothing})
    invalid (GetCorporateActions 1 defaultActionQuery {actionSelection = ByFilters defaultActionFilters
      {actionStart = Just (fromGregorian 2031 5 2), actionEnd = Just (utctDay start)}})
    invalid (GetCorporateActions 1 defaultActionQuery {actionSelection = ByFilters defaultActionFilters
      {actionCusips = ["a,b"]}})

  it "encodes an opaque cursor once and checks the target bound again on continuation" $ do
    let prefix = "/v1/corporate-actions?page_token=%C5%81%2B%2F%25%20"
        padding = Text.replicate (65536 - BS.length prefix) "x"
        call s = GetCorporateActions 1 (actions (Just (PageToken ("Ł+/% " <> s))))
        done = ok "{\"corporate_actions\":{},\"next_page_token\":null}"
        more = ok ("{\"corporate_actions\":{},\"next_page_token\":\"" <> BS.replicate 65536 120 <> "\"}")
    show (call padding) `shouldBe` "EventCall <redacted>"
    fmap fst (replayEventWithTargets [done] (call padding))
      `shouldBe` Right [prefix <> BS.replicate (Text.length padding) 120]
    invalid (call (padding <> "x"))
    replayEvent [more] (GetCorporateActions 2 defaultActionQuery)
      `shouldBe` Left (InvalidHistoryRequest "encoded request target exceeds 64 KiB")
