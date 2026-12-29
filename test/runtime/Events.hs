{-# LANGUAGE OverloadedStrings #-}

-- Installed-package consumer. Check typed fields without printing payloads or cursors.
module Events (runEvent) where

import Data.List.NonEmpty (NonEmpty (..))
import qualified Data.Map.Strict as Map
import Data.Maybe (isJust)
import qualified Data.Text as Text
import Data.Time (UTCTime (..), fromGregorian)
import System.Timeout (timeout)

import Alpaca.Client
import Alpaca.Decimal (decimalText)
import Alpaca.MarketData.Common
import Alpaca.MarketData.CorporateActions
import Alpaca.MarketData.EventContracts
import Alpaca.Models (PageToken (..))

stamp :: UTCTime
stamp = UTCTime (fromGregorian 2031 5 1) 0.123456789

matchesBar :: EventBar -> Bool
matchesBar b = eventBarTime b == stamp && decimalText (eventClose b) == "0.4500"
  && decimalText (eventVolume b) == "4.125" && eventTradeCount b == 2

matchesTrade :: TakerSide -> EventTrade -> Bool
matchesTrade side t = eventTradeTime t == stamp && eventTradeExchange t == Kalshi
  && eventTakerSide t == side && decimalText (eventTradePrice t) == "0.4500"
  && decimalText (eventTradeSize t) == "1.250"

matchesQuote :: EventQuote -> Bool
matchesQuote q = eventQuoteTime q == stamp && eventQuoteExchange q == Kalshi
  && map decimalText [yesBidPrice q, yesBidSize q, yesAskPrice q, yesAskSize q,
                      noBidPrice q, noBidSize q, noAskPrice q, noAskSize q]
     == ["0","0","0.4500","2.125","0.55","2.125","0.80","3.75"]

matchesSnapshots :: EventLatest EventSnapshot -> Bool
matchesSnapshots (EventLatest values) = case Map.toAscList values of
  [("Case-A", EventSnapshot (Just t) (Just q) (Just b) (Just d) (Just p)),
   ("Z/Ł+%", EventSnapshot Nothing Nothing Nothing Nothing Nothing)] ->
    matchesTrade Yes t && matchesQuote q && all matchesBar [b,d,p]
  _ -> False

matchesContracts :: [Contract] -> Bool
matchesContracts [a,b,c,d] =
  map contractStatus [a,b,c,d] == [Inactive,Active,Closed,Settled]
  && map contractType [a,b,c,d] == [Binary,Multivariate,Binary,Scalar]
  && contractEventSymbol d == "E" && contractResult d == Just "42.5"
  && fmap decimalText (settlementValue d) == Just "0.4250"
matchesContracts _ = False

matchesEvents :: [Event] -> Bool
matchesEvents [a,b,c] = eventSeriesSymbol a == Just "S"
  && maybe False matchesContracts (eventContracts a)
  && eventContracts b == Just [] && eventSeriesSymbol c == Nothing
  && eventContracts c == Nothing
matchesEvents _ = False

matchesActions :: ActionPage -> Bool
matchesActions page = Map.keys groups == [minBound..maxBound]
  && otherActionGroups page /= mempty && all matches (Map.toList groups)
  where
    groups = actionGroups page
    matches (kind,[row]) = processDate row == utctDay stamp && case (kind, actionDetails row) of
      (CapitalGainsDistributionType, CapitalGainsDistribution {gainRates = Combined 1 2}) -> True
      (CashDividendType, CashDividend {rate = 1.25, dividendType = Just Interest}) -> True
      (CashMergerType, CashMerger {rate = 3}) -> True
      (ForwardSplitType, ForwardSplit {newRate = 4}) -> True
      (NameChangeType, NameChange {newSecurity = Security "N" _ _}) -> True
      (PartialCallType, PartialCall {lotteryType = Just Supplemental}) -> True
      (RedemptionType, Redemption {rate = 7}) -> True
      (ReorganizationType, Reorganization {stockMovements = Just [Allocation _ 8 1, Allocation _ 9 2]}) -> True
      (ReverseSplitType, ReverseSplit {oldRate = 9}) -> True
      (RightsDistributionType, RightsDistribution {rate = 10}) -> True
      (SpinOffType, SpinOff {spinSourceRate = 11}) -> True
      (StockAndCashMergerType, StockAndCashMerger {cashRate = 12}) -> True
      (StockDividendType, StockDividend {additionalRate = Just 13}) -> True
      (StockMergerType, StockMerger {acquirerRate = 14}) -> True
      (UnitSplitType, UnitSplit {alternateRate = 15}) -> True
      (WorthlessRemovalType, WorthlessRemoval {security = Security "A" _ _}) -> True
      _ -> False
    matches _ = False

incomplete :: ActionPage -> Bool
incomplete page = case Map.lookup CashDividendType (actionGroups page) of
  Just [a,b] -> case (actionDetails a, actionDetails b) of
    (CashDividend {exDate = Nothing, security = Security "A" Nothing _},
     CashDividend {exDate = Just d, security = Security "B" (Just "") _}) -> d == utctDay stamp
    _ -> False
  _ -> False

runEvent :: Credentials -> String -> String -> IO ()
runEvent credentials operation scenario = do
  let auth = if scenario == "anonymous" then Nothing else Just credentials
  client <- newHistoryClient auth
  Right firstId <- pure (parseActionId "00000000-0000-4000-8000-000000000001")
  Right secondId <- pure (parseActionId "00000000-0000-4000-8000-000000000002")
  let minimal = scenario == "minimal"
      small = scenario == "small"
      budget = if scenario == "cap" then 1 else 3
      symbols
        | minimal = ["Case-A"]
        | scenario == "thousand" = [Text.pack ("C" ++ show n) | n <- [1..1000 :: Int]]
        | otherwise = ["Case-A","Z/Ł+%","Missing"]
      token = Just (PageToken "initial+/=%&")
      day = utctDay stamp
      end = UTCTime (fromGregorian 2031 5 2) 3600
      prices = eventHistory Kalshi symbols stamp
      history
        | minimal = prices
        | small = prices {pricingEnd = Just stamp, pricingLimit = Just 1, pricingSort = Just Asc}
        | otherwise = EventHistory Kalshi symbols stamp (Just end) (Just 10000) (Just Desc) token
      frame = case scenario of
        "small" -> Minutes 1
        "minutes" -> Minutes 59
        "hour" -> Hours 1
        "day" -> Day
        "week" -> Week
        "month" -> Months 1
        "year" -> Months 12
        _ -> Hours 23
      catalog base selectors
        | minimal = base
        | small = base {catalogLimit = Just 1}
        | otherwise = CatalogQuery [Kalshi] ["Case-A","Z/Ł+%"] ["Sky & Sea","π"] selectors (Just 5000) token
      series = catalog defaultSeries (SeriesFilters ["Hot+Cold","Mild"])
      events = catalog defaultEvents
        (EventFilters ["S","S/2"] (Just (scenario == "open")) (Just (scenario /= "open")))
      contracts = catalog defaultContracts
        (ContractFilters [Inactive,Active,Closed,Settled] ["E","E+2"] ["S"] (Just stamp))
      filters = ActionFilters ["A","B"] ["123456789","ABC&+/%"] [minBound..maxBound]
        (Just NonUS) (Just day) (Just (utctDay end)) (Just AllData)
      selection = case scenario of
        "ids" -> ByIds (firstId :| [secondId])
        "complete" -> ByFilters filters {actionRegion = Just US, actionQuality = Just Complete}
        _ -> ByFilters filters
      query
        | minimal = defaultActionQuery
        | small = ActionQuery (ByFilters defaultActionFilters
            {actionStart = Just day, actionEnd = Just day, actionRegion = Just AllRegions}) (Just 1) Nothing (Just Asc)
        | otherwise = ActionQuery selection (Just 1000) token (Just Desc)
      actions = GetCorporateActions budget query
      once match call = fmap match <$> fetchEvent client call >>= print
      pages cursor match = once (map (\p -> (isJust (cursor p), match p)))
      ticks check = pages eventNextToken (\p -> case Map.toList (eventRows p) of
        [("Case-A",[tick])] -> check tick
        _ -> False)
      latest check = once (\p -> case Map.toList (eventValues p) of
        [("Case-A",tick)] -> check tick
        _ -> False)
  case operation of
    "EventContractBars" -> ticks matchesBar (GetEventContractBars budget history frame)
    "EventContractQuotes" -> ticks matchesQuote (GetEventContractQuotes budget history)
    "EventContractTrades" -> ticks (matchesTrade No) (GetEventContractTrades budget history)
    "EventContractLatestBars" -> latest matchesBar (GetEventContractLatestBars Kalshi symbols)
    "EventContractLatestQuotes" -> latest matchesQuote (GetEventContractLatestQuotes Kalshi symbols)
    "EventContractLatestTrades" -> latest (matchesTrade No) (GetEventContractLatestTrades Kalshi symbols)
    "EventContractSnapshots" -> once matchesSnapshots (GetEventContractSnapshots Kalshi symbols)
    "ListEventContractCategories" -> once ((== Map.singleton "Sky & Sea" ["Hot+Cold","Mild"]) . categoryTags)
      (ListEventContractCategories [Kalshi | not minimal])
    "ListEventContractSeries" -> pages catalogNextToken (\p -> case catalogItems p of
      [s] -> seriesSymbol s == "S" && seriesTags s == ["Hot+Cold","Mild"]
             && fmap decimalText (seriesVolume s) == Just "1.250"
      _ -> False) (ListEventContractSeries budget series)
    "ListEventContractEvents" -> pages catalogNextToken (matchesEvents . catalogItems)
      (ListEventContractEvents budget events)
    "ListEventContractContracts" -> pages catalogNextToken (matchesContracts . catalogItems)
      (ListEventContractContracts budget contracts)
    "CorporateActions" -> pages actionNextToken
      (if scenario == "complete" || scenario == "ids" then incomplete else matchesActions) actions
    "Invalid" -> once (const ()) (GetEventContractLatestBars Kalshi (replicate 1001 "X"))
    "InvalidDates" -> once (const ()) (GetCorporateActions 1 query
      {actionSelection = ByFilters filters {actionStart = Just (utctDay end), actionEnd = Just day}})
    "Resume" -> do
      Right [page] <- fetchEvent client (GetCorporateActions 1 query)
      Just resumed <- pure (nextActionPage page query)
      pages actionNextToken matchesActions (GetCorporateActions 1 resumed)
    "Cancel" -> do
      timeout 1000000 (fmap (const ()) <$> fetchEvent client actions) >>= print
      pages actionNextToken matchesActions actions
    "Budget" -> do
      Right shared <- newHistoryBudget 120
      first <- newHistoryClientWithBudget shared auth
      second <- newHistoryClientWithBudget shared auth
      fmap (const ()) <$> fetchEvent first (ListEventContractCategories []) >>= print
      timeout 100000 (fmap (const ()) <$> fetchEvent second actions) >>= print
      fmap (const ()) <$> fetchStock second (GetStockMetaExchanges Nothing) >>= print
    _ -> fail "unknown event operation"
