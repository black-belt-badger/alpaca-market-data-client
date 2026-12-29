{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Alpaca.Client (mkCredentials)
import qualified ActionSpec
import qualified BasicSpec
import Data.Either (isLeft, isRight)
import qualified EventSpec
import qualified HistorySpec
import qualified PacingSpec
import qualified StockSpec
import qualified StreamSpec
import Test.Hspec

main :: IO ()
main = hspec $ do
  describe "credential validation" $ do
    it "accepts a printable pair" $
      isRight (mkCredentials "sample-key" "sample-secret") `shouldBe` True
    it "rejects empty or unsafe header values" $
      mapM_ (\value -> isLeft (mkCredentials "sample-key" value) `shouldBe` True)
        ["", " ", "two words", "a\rb", "a\nb", "a\x7f", "ł"]
  HistorySpec.spec
  StockSpec.spec
  BasicSpec.spec
  EventSpec.spec
  ActionSpec.spec
  PacingSpec.spec
  StreamSpec.spec
