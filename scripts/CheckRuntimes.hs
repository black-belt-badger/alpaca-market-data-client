module Main (main) where

import Control.Exception (bracket)
import Control.Monad (forM_, unless, when)
import System.Directory (copyFile, createDirectory, getCurrentDirectory, removeDirectoryRecursive)
import System.Environment (getArgs)
import System.Exit (ExitCode(ExitSuccess), die)
import System.FilePath ((</>))
import System.IO (BufferMode(LineBuffering), hSetBuffering, stdout)
import System.Posix.Temp (mkdtemp)
import System.Process (CreateProcess(cwd, env), callProcess, proc, readCreateProcessWithExitCode)
import System.Timeout (timeout)

main :: IO ()
main = do
  args <- getArgs
  suites <- case args of
    [] -> pure ["actions", "stream", "history"]
    [suite] | suite `elem` ["actions", "stream", "history"] -> pure [suite]
    _ -> die "Usage: runghc scripts/CheckRuntimes.hs [actions|stream|history]"
  devices <- readFile "/proc/net/dev"
  unless ([name | line <- drop 2 (lines devices), name:_ <- [words line]] == ["lo:"]) $
    die "Run in a loopback-only network namespace"
  hSetBuffering stdout LineBuffering
  root <- getCurrentDirectory
  stack ["build", "alpaca-market-data-client:lib", "--ghc-options=-Werror"]
  bracket (mkdtemp (root </> ".stack-work" </> "runtime-")) removeDirectoryRecursive $ \work -> do
    let supervisor = work </> "supervise-peer"
    when (any (/= "history") suites) $
      buildSupervisor root work supervisor
    forM_ suites $ \suite -> do
      let directory = work </> suite
      createDirectory directory
      copyFile (root </> "test/runtime/loopback.c") (directory </> "loopback.c")
      runSuite root directory supervisor suite

stack :: [String] -> IO ()
stack args = callProcess "stack" (["--stack-yaml", "stack.yaml", "--lock-file", "error-on-write"] ++ args)

modes :: [String]
modes = ["default", "threaded"]

build :: FilePath -> FilePath -> String -> [String] -> [String] -> String -> IO FilePath
build root work source deps flags mode = do
  let exe = work </> mode
      sources = root </> "test/runtime"
      packages = ["base", "alpaca-market-data-api", "alpaca-market-data-client"] ++ deps
  stack (["exec", "--", "ghc", "-Wall", "-Werror", "-static", "-i", "-hide-all-packages",
          "-outputdir", work </> "obj-" ++ mode]
         ++ concatMap (\pkg -> ["-package", pkg]) packages ++ flags
         ++ ["-threaded" | mode == "threaded"]
         ++ [sources </> source ++ ".hs", work </> "loopback.c",
             "-optl-Wl,--wrap=getaddrinfo,--wrap=socket,--wrap=connect", "-o", exe])
  pure exe

buildSupervisor :: FilePath -> FilePath -> FilePath -> IO ()
buildSupervisor root work supervisor = do
  callProcess "stack"
    [ "--stack-yaml", "stack-runtime-tools.yaml", "--system-ghc", "--no-install-ghc"
    , "--lock-file", "error-on-write"
    , "exec", "--", "ghc", "-Wall", "-Werror", "-threaded", "-hide-all-packages"
    , "-package", "base", "-package", "async", "-package", "bytestring"
    , "-package", "process", "-package", "unix", "-package", "interactive-process"
    , "-outputdir", work </> "obj-supervisor"
    , root </> "scripts/SupervisePeer.hs", "-o", supervisor
    ]

runSuite :: FilePath -> FilePath -> FilePath -> String -> IO ()
runSuite root work supervisor suite = case suite of
  "actions" -> do
    forM_ modes $ \mode -> do
      exe <- build root work "Actions" ["bytestring", "time", "text"] ["-rtsopts"] mode
      probe work exe ["+RTS", "-M48m", "-RTS"] [] 10
        ["opened", "1 redemption_corporateaction_event Update"]
        (mode ++ " validation and replay without network entry")
      proxyProbes work exe mode
    peer "actions" [work, work </> "threaded", supervisor]
  "stream" -> do
    forM_ modes $ \mode -> do
      exe <- build root work "Main" [] [] mode
      probe work exe [] [] 10 [mode, "Subscribed", "Right ()", "Subscribed", "bar", "Right ()"]
        (mode ++ " validation, runtime and replay, no network entry")
    peer "stream" [work, work </> "threaded", "basic", supervisor]
    let typed = work </> "typed"
    createDirectory typed
    copyFile (work </> "loopback.c") (typed </> "loopback.c")
    forM_ modes $ \mode -> do
      exe <- build root typed "Market" ["containers", "text", "time"] [] mode
      probe typed exe [] [] 10 ["Right ()", "Right ()"]
        (mode ++ " typed validation, runtime and replay, no network entry")
    peer "stream" [work, typed </> "threaded", "typed", supervisor]
  "history" -> forM_ modes $ \mode -> do
    exe <- build root work "History" ["time", "text", "containers"]
      ["-i" ++ (root </> "test/runtime"), "-optc-DHISTORY_PEER"] mode
    peer "history" [work, exe, mode]
  _ -> die "Unknown runtime suite"

-- Only the independent wire oracles launch under Python.
peer :: String -> [String] -> IO ()
peer suite args =
  callProcess "python3" (["scripts/check-" ++ suite ++ "-runtime.py", "--prepared"] ++ args)

probe :: FilePath -> FilePath -> [String] -> [(String, String)] -> Int -> [String] -> String -> IO ()
probe work exe args environment seconds expected label = do
  result <- timeout (seconds * 1000000) $
    readCreateProcessWithExitCode (proc exe args){cwd = Just work, env = Just environment} ""
  case result of
    Nothing -> die ("Timed out: " ++ label)
    Just (status, out, err) -> do
      when (status /= ExitSuccess || lines out /= expected || not (null err)) $
        die ("Unexpected consumer result: " ++ label ++ " (" ++ show status ++ ")")
      putStrLn ("PASS " ++ label)

proxyProbes :: FilePath -> FilePath -> String -> IO ()
proxyProbes work exe mode =
  forM_ ["bad-proxy", "bad-proxy-budget"] $ \scenario ->
    forM_ overrides $ \setting@(name, _) ->
      probe work exe [scenario] [setting] 2 expected
        (unwords [mode, scenario, name, "redacted without network entry"])
  where
    proxy = "test:CONFIG_MARKER@proxy.invalid:"
    overrides = [("HTTPS_PROXY", "https://" ++ proxy ++ "8080"),
                 ("https_proxy", "http://" ++ proxy ++ "8080/path"),
                 ("http_proxy", "http://" ++ proxy ++ "badport")]
    failure = if mode == "threaded" then "ActionTransportError" else "ActionRequiresThreadedRuntime"
    expected = map ("ActionResult <redacted> Left " ++) ["InvalidActionRequest", failure, failure]
