# Crypto, options, news and screeners

Import `Alpaca.Client` or `Alpaca.Client.History` and the relevant
`Alpaca.MarketData` modules below. Each `BasicCall` fixes the result type.
The [pinned API reference](https://hackage.haskell.org/package/alpaca-market-data-api-0.1.0.0/src/docs/BASIC-REST.md)
lists the paths, wire fields and limits. See the [chain example](../README.md#read-crypto-options-news-and-screeners).

```haskell
fetchBasic :: HistoryClient -> BasicCall a -> IO (Either HistoryError a)
replayBasic :: [HistoryReply] -> BasicCall a -> Either HistoryError a
replayBasicWithTargets :: [HistoryReply] -> BasicCall a -> Either HistoryError ([ByteString], a)
```

Pass raw symbols, underlying and tokens. The transport encodes each path
segment and query value once. A client with credentials sends them on
every GET. An anonymous client can fetch historical crypto bars, quotes
and trades. For the other 16 calls it returns `MissingHistoryCredentials`
before connecting. Replay needs only synthetic statuses, headers and
decoded bodies in order. Keep targets, query records and pages private.
They may contain tokens. Calls have redacted `Show` output.

## Paging and failures

The eight list results below take a positive page cap first. Set fixed
bounds when resuming. `Alpaca.MarketData.Common` supplies `defaultHistory`,
`DateOnly`, `AtUTC`, `Asc`, `Desc` and `Timeframe`. History bounds include
both ends. Crypto and option history accept 1–10,000 rows per page
across symbols. News and option snapshots have their own limits.

An empty page can have a continuation. A null cursor or the page cap
stops traversal. To resume, pass the last page's `cryptoPageToken`,
`optionPageToken` or `nextNewsToken` and the original query to
`nextHistoryPage`. For option snapshots and chains use `nextSnapshotPage`
with the last page and the original `SnapshotQuery`. Keep every other
argument fixed. Repeated cursors within a call, including the initial
token, yield `RepeatedPageToken`. Missing or empty cursors fail decoding.
Across separate calls the application tracks the overall cap and cycles.

Every request shares the [REST budget](../README.md#share-the-rest-request-budget)
with stocks and legacy bars. Each GET allows a 64 KiB encoded target,
15 seconds after admission and 8 MiB each for encoded and decoded bodies.
Only HTTP 200 selects the typed decoder. Invalid inputs return
`InvalidHistoryRequest`, invalid success payloads return `MalformedHistoryPage`
and HTTP 429 returns `RateLimited`. Other final statuses return
`HistoryStatus`. Errors discard prior pages. There are no automatic retries,
redirects or feed substitutions. Cancellation propagates to the caller.

## Crypto

Use `Alpaca.MarketData.Crypto`. Supply the location before the history
query or pair list, then the timeframe for bars. The peer checks all
eight operations with `Us`, `Us1`, `Eu1`, `Us2` and `Bs1`. The last two
are schema values whose service availability remains unverified. Historical
quotes at `Us1` start on 14 October 2025 per the pinned reference.
Response maps can omit pairs.

| Operation ID | Client constructor | API builder | Result | Synthetic check |
| --- | --- | --- | --- | --- |
| CryptoBars | `GetCryptoBars` | `cryptoBarsWith` | `[CryptoPage CryptoBar]` | Fractional volume, zero trades |
| CryptoQuotes | `GetCryptoQuotes` | `cryptoQuotesWith` | `[CryptoPage CryptoQuote]` | Fractional bid and ask sizes |
| CryptoTrades | `GetCryptoTrades` | `cryptoTradesWith` | `[CryptoPage CryptoTrade]` | Trade ID and taker side |
| CryptoLatestBars | `GetCryptoLatestBars` | `cryptoLatestBars` | `CryptoLatest CryptoBar` | Required VWAP |
| CryptoLatestOrderbooks | `GetCryptoLatestOrderbooks` | `cryptoLatestOrderbooks` | `CryptoLatest Orderbook` | Ordered levels, empty sides |
| CryptoLatestQuotes | `GetCryptoLatestQuotes` | `cryptoLatestQuotes` | `CryptoLatest CryptoQuote` | Missing pair |
| CryptoLatestTrades | `GetCryptoLatestTrades` | `cryptoLatestTrades` | `CryptoLatest CryptoTrade` | Required trade ID |
| CryptoSnapshots | `GetCryptoSnapshots` | `cryptoSnapshots` | `CryptoLatest CryptoSnapshot` | Sparse components |

## Options

Use `Alpaca.MarketData.Options` with 1–100 contracts or one underlying
for a chain. History takes no feed. End Basic history at least 15 minutes
ago. Select `Just Indicative` for latest ticks or set `snapshotFeed` on
`defaultSnapshotQuery`. Indicative quotes are modified and trades delayed.
Omitted feeds depend on the account. The peer checks a forbidden `Opra`
selection separately. Snapshots and chains accept an inclusive
`snapshotUpdatedSince` and 1–1,000 results per page. Start chain filters
with `defaultChainFilters`. Exact expiration must lie within any bounds.

| Operation ID | Client constructor | API builder | Result | Synthetic check |
| --- | --- | --- | --- | --- |
| optionBars | `GetOptionBars` | `optionBarsWith` | `[OptionPage OptionBar]` | Integral volume, currency |
| OptionTrades | `GetOptionTrades` | `optionTradesWith` | `[OptionPage OptionTrade]` | String condition |
| OptionLatestQuotes | `GetOptionLatestQuotes` | `optionLatestQuotes` | `OptionLatest OptionQuote` | Bid and ask venues |
| OptionLatestTrades | `GetOptionLatestTrades` | `optionLatestTrades` | `OptionLatest OptionTrade` | Contract keys |
| OptionSnapshots | `GetOptionSnapshots` | `optionSnapshots` | `[OptionSnapshots]` | Optional volatility and Greeks |
| OptionChain | `GetOptionChain` | `optionChain` | `[OptionSnapshots]` | Escaped underlying, call/put, strikes, dates, root |
| OptionMetaConditions | `GetOptionMetaConditions` | `optionMetaConditions` | `OptionConditions` | Trade and quote, no tape |
| OptionMetaExchanges | `GetOptionMetaExchanges` | `optionMetaExchanges` | `OptionExchanges` | Bare venue map |

## News and screeners

Use `Alpaca.MarketData.News` with `defaultHistory []` for all symbols
or supply a symbol list. News sorts by update time and takes 1–50 items
per page. `NewsContent` independently selects inclusion of article text
and exclusion of articles without content. Treat HTML as untrusted text.
Use `Alpaca.MarketData.Screener` for rankings. Most active accepts 1–100
stocks and movers accepts 1–50 per side.

| Operation ID | Client constructor | API builder | Result | Synthetic check |
| --- | --- | --- | --- | --- |
| News | `GetNews` | `newsArticlesWith` | `[NewsPage]` | Both switches, empty content and images, null URL |
| MostActives | `GetMostActives` | `mostActives` | `MostActives` | Volume and trade count |
| Movers | `GetMovers` | `movers` | `Movers` | Stocks and crypto, signed changes |

## Reproduce the checks

Follow the [build instructions](../README.md#build-and-test).
`stack test --lock-file error-on-write --ghc-options=-Werror` runs the
[typed replays](../test/BasicSpec.hs) and [clock tests](../test/PacingSpec.hs).
`python3 scripts/check-history-runtime.py` links the [installed-package
consumer](../test/runtime/Basic.hs) and uses [independent TLS peer cases](../scripts/basic_cases.py)
for each row. Both runtimes exercise populated GETs, including continuations.
The threaded run also checks minimal inputs, successful empty results,
malformed payloads, missing credentials and HTTP 400, 401, 403, 404, 429
and 500. Fixtures, including the news items, are invented for these tests.
All network checks use loopback. They establish no live access or entitlement.
