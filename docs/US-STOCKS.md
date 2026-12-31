# US stock GETs

Import `Alpaca.Client` or `Alpaca.Client.History` for the calls and
`Alpaca.MarketData.Stocks` for the input records and results. The
[API contracts](https://hackage.haskell.org/package/alpaca-market-data-api-0.1.0.1/src/docs/US-STOCKS.md)
describe the individual wire fields. Use the same call for HTTPS and
offline replay.

```haskell
fetchStock :: HistoryClient -> StockCall a -> IO (Either HistoryError a)
replayStock :: [HistoryReply] -> StockCall a -> Either HistoryError a
replayStockWithTargets :: [HistoryReply] -> StockCall a -> Either HistoryError ([ByteString], a)
```

All live calls require credentials. Replay accepts synthetic HTTP status,
headers and decoded body bytes, with no network or credentials. Keep
returned pages, query records and replay targets private. They can contain
opaque tokens. The client redacts the call's `Show` output and discards
raw HTTP errors, headers and response bodies from diagnostics.

## History

Pass a positive page cap, symbols (one `Text` for a single call, a list
otherwise) and a `StockHistory`. For bars, append a `Timeframe` from
`Alpaca.MarketData.Common` and a list of adjustments. An empty list omits
the key. Other lists produce one comma-separated value.

Start with `defaultStockHistory` to omit the optional parameters. Use
`stockStart` and `stockEnd` with `OnDate` or `AtTime` for stable inclusive
bounds. Set `stockLimit` to 1–10,000 rows across symbols, `stockSort` to
`Asc` or `Desc`, and `stockCurrency` to a three-letter uppercase code.
`stockAsOf = Just (AsOf day)` selects a symbol mapping date for renames.
`Just NoMapping` sends `asof=-`. Choose `stockFeed` explicitly. Use IEX for
current Basic history. End SIP history at least 15 minutes ago and use
sufficiently old BOATS data. Auctions require SIP.

| Operation ID | Client constructor | API builder | Result | Feed in peer test |
| --- | --- | --- | --- | --- |
| StockAuctions | `GetStockAuctions` | `stockAuctions` | `[StockPage DailyAuctions]` | SIP |
| StockAuctionSingle | `GetStockAuctionSingle` | `stockAuctionSingle` | `[SingleStockPage DailyAuctions]` | SIP |
| StockBars | `GetStockBars` | `stockBarsWith` | `[StockPage StockBar]` | BOATS |
| StockBarSingle | `GetStockBarSingle` | `stockBarSingle` | `[SingleStockPage StockBar]` | IEX |
| StockQuotes | `GetStockQuotes` | `stockQuotesWith` | `[StockPage StockQuote]` | IEX |
| StockQuoteSingle | `GetStockQuoteSingle` | `stockQuoteSingle` | `[SingleStockPage StockQuote]` | SIP |
| StockTrades | `GetStockTrades` | `stockTradesWith` | `[StockPage StockTrade]` | IEX |
| StockTradeSingle | `GetStockTradeSingle` | `stockTradeSingle` | `[SingleStockPage StockTrade]` | BOATS |

A page can be empty or cover just one symbol. Traversal stops at a null
token or the cap. To resume, pass the final `pageToken` or `singlePageToken`
and original filters to `nextStockPage`. Use the resulting history record
with the same symbols, timeframe and adjustments. Missing or empty tokens
fail decoding. A repeated cursor within a call, including the initial
`stockPageToken`, fails with `RepeatedPageToken`. An error discards earlier
pages. Each GET uses the [shared budget and transport limits](../README.md#share-the-rest-request-budget).

## Latest values, snapshots and metadata

Pass symbols followed by `LatestOptions`. Start with `defaultLatestOptions`
to omit both feed and currency. Pick `Latest Iex`, `DelayedSip` or
`Overnight` as appropriate for the instrument and account. A selector
does not establish access. A 403 returns `HistoryStatus 403` without
switching feeds. Maps can omit symbols. A snapshot can omit any component.
Conditions take a tick type and tape A, B or C. Exchanges take an optional
latest feed. These ten requests each return one result.

| Operation ID | Client constructor | API builder | Result | Selection in peer test |
| --- | --- | --- | --- | --- |
| StockLatestBars | `GetStockLatestBars` | `stockLatestBars` | `LatestStocks StockBar` | IEX |
| StockLatestBarSingle | `GetStockLatestBarSingle` | `stockLatestBarSingle` | `LatestStock StockBar` | IEX |
| StockLatestQuotes | `GetStockLatestQuotes` | `stockLatestQuotes` | `LatestStocks StockQuote` | Delayed SIP |
| StockLatestQuoteSingle | `GetStockLatestQuoteSingle` | `stockLatestQuoteSingle` | `LatestStock StockQuote` | Overnight |
| StockLatestTrades | `GetStockLatestTrades` | `stockLatestTrades` | `LatestStocks StockTrade` | Overnight |
| StockLatestTradeSingle | `GetStockLatestTradeSingle` | `stockLatestTradeSingle` | `LatestStock StockTrade` | Delayed SIP |
| StockSnapshots | `GetStockSnapshots` | `stockSnapshots` | `StockSnapshots` | Delayed SIP |
| StockSnapshotSingle | `GetStockSnapshotSingle` | `stockSnapshotSingle` | `StockSnapshot` | IEX |
| StockMetaConditions | `GetStockMetaConditions` | `stockMetaConditions` | `StockConditions` | Trade A, quote C |
| StockMetaExchanges | `GetStockMetaExchanges` | `stockMetaExchanges` | `StockExchanges` | IEX |

## Reproduce the checks

Use the [pinned sibling and toolchain](../README.md#build-and-test).
`stack test --lock-file error-on-write --ghc-options=-Werror` runs the
[typed replay cases](../test/StockSpec.hs) by operation ID, including
invalid inputs, missing credentials, precision, envelopes and pagination.
`python3 scripts/check-history-runtime.py` links the [public consumer](../test/runtime/Stocks.hs)
and compares its actual requests with [independent expectations](../scripts/stock_cases.py).
Each row covers a populated request, omission of optional inputs, a
malformed 200 and a forbidden request. History also follows an empty page
through an encoded cursor. All fixtures are synthetic. These checks use
only loopback TLS and make no live entitlement claims.
