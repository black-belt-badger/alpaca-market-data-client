{-# LANGUAGE OverloadedStrings #-}

module HistorySpec (spec) where

import Control.Exception (bracket)
import qualified Data.ByteString as BS
import qualified Data.Map.Strict as Map
import qualified Data.Text as Text
import System.Environment (lookupEnv, setEnv, unsetEnv)
import Test.Hspec

import Alpaca.Client.History
import Alpaca.MarketData.Common
import Alpaca.MarketData.Crypto (CryptoLocation (Us))
import Alpaca.MarketData.Stocks (StockAdjustment (Dividend, Split), StockFeed (Iex))
import Alpaca.Models (PageToken (..))

query :: MarketQuery
query = MarketQuery ["AAPL","MSFT"] Nothing Nothing (Just 1) (Just Asc) Nothing

stocks :: HistoryRequest
stocks = StockBars query (Minutes 1) [Split, Dividend] (Just Iex)

firstPage, lastPage, emptyPage :: HistoryReply
firstPage = HistoryReply 200 []
  "{\"bars\":{\"AAPL\":[{\"t\":\"2026-03-16T14:00:00Z\",\"o\":10,\"h\":12,\"l\":9,\"c\":11,\"v\":42,\"n\":3,\"vw\":10.5}]},\"next_page_token\":\"a+b/=\"}"
lastPage = HistoryReply 200 []
  "{\"bars\":{\"MSFT\":[{\"t\":\"2026-03-16T14:00:00Z\",\"o\":30,\"h\":32,\"l\":29,\"c\":31,\"v\":72,\"n\":5,\"vw\":30.5}]},\"next_page_token\":null}"
emptyPage = HistoryReply 200 [] "{\"bars\":{},\"next_page_token\":null}"

spec :: Spec
spec = describe "historical bars" $ do
  it "rebuilds the second request with all filters and a once-encoded opaque token" $
    case replayBarsWithTargets [firstPage, lastPage] 5 stocks of
      Left err -> expectationFailure (show err)
      Right (targets, pages) -> do
        let prefix = "/v2/stocks/bars?symbols=AAPL%2CMSFT&limit=1&sort=asc"
            suffix = "&timeframe=1Min&adjustment=split%2Cdividend&feed=iex"
        targets `shouldBe` [prefix <> suffix, prefix <> "&page_token=a%2Bb%2F%3D" <> suffix]
        map (Map.keys . symbolPageData . unBarsPage) pages `shouldBe` [["AAPL"], ["MSFT"]]
  it "retains a continuation at the page cap, and fails if a requested reply is missing" $ do
    fmap (map (symbolPageToken . unBarsPage)) (replayBars [firstPage] 1 stocks)
      `shouldBe` Right [Just (PageToken "a+b/=")]
    replayBars [firstPage] 2 stocks `shouldBe` Left MissingReplayPage
  it "follows a token even when the current page is empty" $ do
    let shortPage = HistoryReply 200 [] "{\"bars\":{},\"next_page_token\":\"more\"}"
    fmap length (replayBars [shortPage, lastPage] 2 stocks) `shouldBe` Right 2
  it "detects multi-page cycles and repeated initial tokens" $ do
    let middle = HistoryReply 200 [] "{\"bars\":{},\"next_page_token\":\"middle\"}"
        resumed = query {marketPageToken = Just (PageToken "a+b/=")}
    replayBars [firstPage, middle, firstPage] 4 stocks `shouldBe` Left RepeatedPageToken
    replayBars [firstPage] 1 (StockBars resumed Day [] Nothing) `shouldBe` Left RepeatedPageToken
  it "uses the public crypto endpoint and accepts a terminal empty response" $ do
    let crypto = CryptoBars Us (MarketQuery ["BTC/USD"] Nothing Nothing Nothing Nothing Nothing) (Hours 1)
    replayBarsWithTargets [emptyPage] 2 crypto `shouldBe`
      Right (["/v1beta3/crypto/us/bars?symbols=BTC%2FUSD&timeframe=1Hour"],
             [BarsPage (SymbolPage Map.empty Nothing)])
  it "rejects bad page counts and invalid queries before consuming replies" $ do
    replayBars [] 0 stocks `shouldBe` Left (InvalidHistoryRequest "page count must be positive")
    replayBars [] 1 (StockBars query (Minutes 60) [] Nothing)
      `shouldBe` Left (InvalidHistoryRequest "invalid aggregation timeframe")
  it "requires credentials for live stocks before opening a connection" $ do
    client <- newHistoryClient Nothing
    fetchBars client 1 stocks `shouldReturn` Left MissingHistoryCredentials
  it "returns a typed setup failure for an invalid proxy without opening a connection" $
    bracket (lookupEnv "https_proxy") (maybe (unsetEnv "https_proxy") (setEnv "https_proxy")) $ \_ -> do
      setEnv "https_proxy" "https://example.invalid:8000"
      budget <- newHistoryBudget 1 >>= either (fail . show) pure
      let request = CryptoBars Us (MarketQuery ["BTC/USD"] Nothing Nothing Nothing Nothing Nothing) Day
      defaultClient <- newHistoryClient Nothing
      sharedClient <- newHistoryClientWithBudget budget Nothing
      mapM_ (\client -> fetchBars client 1 request `shouldReturn` Left HistoryTransportError)
        [defaultClient, sharedClient]
  it "surfaces quota metadata without exposing raw headers or response text" $ do
    let reply = HistoryReply 429 [("x-ratelimit-limit","200"), ("X-RateLimit-Remaining","0"),
                                  ("X-RateLimit-Reset","1780000000")] "untrusted"
    replayBars [firstPage, reply] 2 stocks
      `shouldBe` Left (RateLimited (RateLimit (Just 200) (Just 0) (Just 1780000000)))
    replayBars [HistoryReply 429 [("X-RateLimit-Reset","3x")] ""] 1 stocks
      `shouldBe` Left (RateLimited (RateLimit Nothing Nothing Nothing))
  it "keeps redirects and other HTTP failures distinct from decoding failures" $ do
    replayBars [HistoryReply 302 [] "untrusted"] 1 stocks `shouldBe` Left (HistoryStatus 302)
    replayBars [HistoryReply 403 [] "untrusted"] 1 stocks `shouldBe` Left (HistoryStatus 403)
    replayBars [HistoryReply 200 [] "untrusted"] 1 stocks `shouldBe` Left MalformedHistoryPage
    replayBars [HistoryReply 200 [] "{\"bars\":{},\"next_page_token\":\"\"}"] 1 stocks
      `shouldBe` Left MalformedHistoryPage
  it "bounds a successful response before decoding JSON" $
    replayBars [HistoryReply 200 [] (BS.replicate (8 * 1024 * 1024 + 1) 32)] 1 stocks
      `shouldBe` Left HistoryBodyTooLarge
  it "bounds the encoded target before transport, including opaque tokens" $ do
    let request cursor = StockBars (query {marketPageToken = Just (PageToken cursor)}) Day [] Nothing
        target = "/v2/stocks/bars?symbols=AAPL%2CMSFT&limit=1&sort=asc&page_token=%2F&timeframe=1Day"
        token = "/" <> Text.replicate (65536 - BS.length target) "x"
    fmap (map BS.length . fst) (replayBarsWithTargets [emptyPage] 1 (request token))
      `shouldBe` Right [65536]
    replayBars [] 1 (request (token <> "x"))
      `shouldBe` Left (InvalidHistoryRequest "encoded request target exceeds 64 KiB")
  it "requires a positive configurable budget and accepts a shared one" $ do
    let allocate n = fmap (const ()) <$> newHistoryBudget n
    mapM_ (\n -> allocate n `shouldReturn` Left (InvalidHistoryRequest "requests per minute must be positive")) [-1,0]
    allocate 1 `shouldReturn` Right ()
  it "keeps tokens out of request diagnostics and rejects missing token fields" $ do
    let resumed = query {marketPageToken = Just (PageToken "sensitive")}
    show (StockBars resumed Day [] Nothing) `shouldBe` "StockBars <redacted>"
    show (CryptoBars Us resumed Day) `shouldBe` "CryptoBars <redacted>"
    replayBars [HistoryReply 200 [] "{\"bars\":{}}"] 1 stocks `shouldBe` Left MalformedHistoryPage
  it "uses only bounded decimal quota fields, preferring stricter duplicates" $ do
    let bad = [("X-RateLimit-Limit","-1"), ("X-RateLimit-Remaining","+0"),
               ("X-RateLimit-Reset","123456789012345678901")]
        good = [("X-RateLimit-Limit","200"), ("x-ratelimit-limit","30"),
                ("X-RateLimit-Remaining","\t0 "), ("X-RateLimit-Reset","20"),
                ("X-RateLimit-Reset","25")]
    replayBars [HistoryReply 429 bad ""] 1 stocks `shouldBe` Left (RateLimited (RateLimit Nothing Nothing Nothing))
    replayBars [HistoryReply 429 (bad ++ good) ""] 1 stocks `shouldBe`
      Left (RateLimited (RateLimit (Just 30) (Just 0) (Just 25)))
