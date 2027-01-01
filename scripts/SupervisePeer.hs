{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Control.Concurrent (myThreadId, throwTo)
import Control.Concurrent.Async (race, wait, withAsync)
import Control.Exception (AsyncException(UserInterrupt), bracket)
import qualified Data.ByteString as B
import System.Environment (getArgs)
import System.Exit (exitWith)
import System.IO (hClose, stderr, stdin, stdout)
import System.Posix.Signals (Handler(CatchOnce), installHandler, sigINT, sigTERM)
import System.Process (proc)
import Text.Read (readMaybe)
import Verification.Process.Interactive (childError, childInput, childOutput, withChild)

main :: IO ()
main = do
  args <- getArgs
  case args of
    duration:executable:childArgs
      | Just seconds <- readMaybe duration, seconds > 0, seconds <= 120 ->
          withStopHandlers (supervise (seconds * 1000000) executable childArgs)
    _ -> fail "Usage: supervise-peer SECONDS EXECUTABLE [ARG ...]"

-- Python can abort a case during a socket assertion. Unwind the child scope
-- when the peer terminates this wrapper or the replay is interrupted.
withStopHandlers :: IO () -> IO ()
withStopHandlers action = do
  owner <- myThreadId
  let withHandler signal = bracket
        (installHandler signal (CatchOnce (throwTo owner UserInterrupt)) Nothing)
        (\previous -> installHandler signal previous Nothing)
  withHandler sigINT $ \_ -> withHandler sigTERM (const action)

supervise :: Int -> FilePath -> [String] -> IO ()
supervise deadline executable args = do
  (status, (output, diagnostics)) <- withChild deadline (proc executable args) $ \child ->
    withAsync (B.hGetContents (childOutput child)) $ \out ->
      withAsync (B.hGetContents (childError child)) $ \err -> do
        -- The oracle sends this only after checking the socket closed. If the
        -- child closes stdout first, the success path cannot acknowledge it.
        handshake <- race (B.hGet stdin 7) (wait out)
        case handshake of
          Left "closed\n" -> do
            B.hPut (childInput child) "closed\n"
            hClose (childInput child)
            (,) <$> wait out <*> wait err
          _ -> fail "Consumer did not wait for the peer closure confirmation"
  B.hPut stdout output
  B.hPut stderr diagnostics
  exitWith status
