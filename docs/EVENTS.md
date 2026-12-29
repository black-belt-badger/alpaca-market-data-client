# Event contracts and corporate actions

Import `Alpaca.Client` or `Alpaca.Client.History` and the API modules
below. Each `EventCall` fixes the result type. See the [catalog
example](../README.md#read-event-contracts-and-corporate-actions) and
the [pinned API reference](https://hackage.haskell.org/package/alpaca-market-data-api-0.1.0.0/src/docs/EVENTS.md)
for paths, wire types and limits.

```haskell
fetchEvent :: HistoryClient -> EventCall a -> IO (Either HistoryError a)
replayEvent :: [HistoryReply] -> EventCall a -> Either HistoryError a
replayEventWithTargets :: [HistoryReply] -> EventCall a -> Either HistoryError ([ByteString], a)
```

Use `newHistoryClient (Just credentials)` for HTTPS. All twelve calls
require authentication. An anonymous client returns
`MissingHistoryCredentials` before connecting. Supply raw values.
The Client encodes each query value once. Replay takes a final status,
headers and decoded body per GET in order. It needs no credentials.
Calls have redacted `Show` output. Keep query records, results and
targets private because they can contain cursors.

## Pricing and discovery

Import `Alpaca.MarketData.EventContracts`. Pricing takes `Kalshi`
and 1–1,000 case-sensitive symbols. For history, use `eventHistory`
with an inclusive UTC start. The inclusive end defaults to now.
The page limit is 1–10,000 rows across symbols, default 1,000.
Bars also take a `Timeframe` from `Alpaca.MarketData.Common`.
Use `decimalText` from `Alpaca.Decimal` to preserve trailing zeros.
Missing symbols can be absent from the returned maps.

| Operation ID | Client constructor | API builder | Result | Synthetic check |
| --- | --- | --- | --- | --- |
| EventContractBars | `GetEventContractBars` | `eventContractBars` | `[EventPage EventBar]` | Intervals, fractional volume |
| EventContractQuotes | `GetEventContractQuotes` | `eventContractQuotes` | `[EventPage EventQuote]` | All four price and size pairs |
| EventContractTrades | `GetEventContractTrades` | `eventContractTrades` | `[EventPage EventTrade]` | YES price for a NO taker |
| EventContractLatestBars | `GetEventContractLatestBars` | `eventContractLatestBars` | `EventLatest EventBar` | Decimal scale |
| EventContractLatestQuotes | `GetEventContractLatestQuotes` | `eventContractLatestQuotes` | `EventLatest EventQuote` | Zero bid and size |
| EventContractLatestTrades | `GetEventContractLatestTrades` | `eventContractLatestTrades` | `EventLatest EventTrade` | Nanoseconds and fractional size |
| EventContractSnapshots | `GetEventContractSnapshots` | `eventContractSnapshots` | `EventLatest EventSnapshot` | Full and sparse snapshots |
| ListEventContractCategories | `ListEventContractCategories` | `listEventContractCategories` | `Categories` | Bare category to tags map |
| ListEventContractSeries | `ListEventContractSeries` | `listEventContractSeries` | `[CatalogPage Series]` | Case-sensitive tags |
| ListEventContractEvents | `ListEventContractEvents` | `listEventContractEvents` | `[CatalogPage Event]` | Nested, empty and omitted contracts |
| ListEventContractContracts | `ListEventContractContracts` | `listEventContractContracts` | `[CatalogPage Contract]` | Status, parent filters and settlement |

Discovery uses `exchanges` instead of the pricing key `exchange`.
Empty lists omit filters. Start from `defaultSeries`, `defaultEvents`
or `defaultContracts`. Each catalog page takes 1–5,000 results, default
100. Categories have no cursor. Data access implies no trading rights.

## Corporate actions

| Operation ID | Client constructor | API builder | Result | Synthetic check |
| --- | --- | --- | --- | --- |
| CorporateActions | `GetCorporateActions` | `corporateActions` | `[ActionPage]` | All 16 groups, incomplete data and ID lookup |

Import `Alpaca.MarketData.CorporateActions`. Use `ByFilters` for symbols,
CUSIPs, action types, region, inclusive processing dates and data quality.
The defaults are US, today for both dates and `Complete`. Even processed
actions can lack an ex-date or CUSIP. `AllData` also requests incomplete
unprocessed records. To look up specific actions, use `parseActionId`
and `ByIds` with a nonempty UUID list. This excludes every filter.
Both modes accept a limit of 1–1,000 (default 100), page token and sort.

```haskell
module ActionExample where

import Alpaca.Client
import Alpaca.MarketData.CorporateActions
import Data.Time (Day)

onDay :: Day -> EventCall [ActionPage]
onDay day = GetCorporateActions 2 defaultActionQuery
  { actionSelection = ByFilters defaultActionFilters
      { actionStart = Just day, actionEnd = Just day
      , actionTypes = [CashDividendType], actionQuality = Just Complete } }
```

Look up a group in `actionGroups` and match on `actionDetails` for each
row. REST amounts are numeric. Unknown groups stay in `otherActionGroups`.
Use the [streaming reader](#stream-corporate-actions) for mutations.

## Paging and errors

The seven list results take a positive page cap first. An empty page
can have a continuation. A null cursor or the cap stops traversal.
To resume, pass the last page and original query to `nextEventPage`,
`nextCatalogPage` or `nextActionPage`. Set fixed bounds before the first
request and keep the interval for bars. A repeated token within one call,
including its initial token, yields `RepeatedPageToken`. Track the overall
budget and cycles across separate calls in your application.

Each GET shares the [REST budget](../README.md#share-the-rest-request-budget)
and allows a 64 KiB encoded target, 15 seconds after admission and 8 MiB
each for encoded and decoded bodies. Only HTTP 200 selects the typed
decoder. Invalid inputs return `InvalidHistoryRequest`. Invalid success
bodies, including missing or empty required cursors, return
`MalformedHistoryPage`. HTTP 429 returns `RateLimited`. Other final
statuses return `HistoryStatus`. Errors discard prior pages. Cancellation
propagates. The Client never retries automatically or follows redirects.

## Stream corporate actions

Import `Alpaca.Client` and `Alpaca.Streaming.CorporateActions`. For filter
constructors and payload fields import `Alpaca.MarketData.CorporateActions`.
See the [dividend consumer](../README.md#stream-corporate-actions).

```haskell
newActionClient :: Credentials -> IO ActionClient
newActionClientWithBudget :: HistoryBudget -> Credentials -> IO ActionClient
streamCorporateActions :: ActionClient -> Subscription -> Maybe EventId -> Int
                       -> (ActionNotice -> IO StreamControl) -> IO ActionResult
replayCorporateActions :: UTCTime -> [ActionReply] -> Subscription -> Maybe EventId -> Int
                       -> (ActionNotice -> IO StreamControl) -> IO ActionResult
```

`SubscribeToCorporateActionsEventsSSE` opens an authenticated GET to
`https://stream.data.alpaca.markets/v1beta1/events/corporate-actions`.
Only the production host is supported. Use `mkCredentials` and link with
`-threaded`. After validation the default runtime returns
`ActionRequiresThreadedRuntime` before connecting or invoking callbacks.
Redirects, protocol upgrades and automatic HTTP retries are disabled.

Both constructors read the HTTP proxy settings when creating the client.
If setup fails, a valid threaded call returns `ActionTransportError` with
the supplied checkpoint. It spends no quota, opens no socket and runs no
callbacks or retries. Correct the settings and create a new client.

Start with `liveActions` for new emissions. Set `streamTypes` to a list
of action types (empty selects all 16). The API renders the comma-separated
`type` query, including `equity_partial_call_corporateaction_event` for
`PartialCallType`. Set `streamRegion` to `Just US`, `Just NonUS` or
`Just AllRegions` (the default on omission). Both filters apply to
historical and live events. The Client rejects new events outside the
requested selection. The encoded path and query may total up to 64 KiB.

| `streamReplay` | First request without saved progress | After a successful callback and disconnect |
| --- | --- | --- |
| `Live` | New events only, unless a header starts replay | Send the saved ID in `Last-Event-Id` |
| `Since t Nothing` | `since` in UTC | Replace the timestamp with the ID header |
| `Since t (Just u)` | `since` through `until` | Repeat both timestamps and skip processed IDs |
| `SinceId i end` | `since_id` and optional `until_id` | Retain both query bounds and send the ID header |

Both ends are inclusive. Upper bounds must be ordered and cannot be in
the future. An explicit `lastEventId` header overrides `since_id` and
cannot accompany a timestamp. With `Nothing` as the checkpoint, the
first matching emission at the boundary is delivered. Pass `Just saved`
to mark prior progress for this same selection. It takes precedence over
an initial ID header and suppresses emissions up to and including that
ULID. Use `parseEventId` and `eventIdText` for storage. Reset the
checkpoint when changing selections.

1. `ActionOpened` reports quota after HTTP 200 and `text/event-stream`.
   The reader requests identity coding. Each SSE block before the blank
   separator can use 1 MiB including comments, fields and one byte per
   nonempty line ending. The initial UTF-8 BOM is excluded from this
   count. The limit also covers unfinished lines. SSE supports mixed
   CR, LF and CRLF, split UTF-8 and multiline data. The enclosing HTTP
   chunks require CRLF. Size lines and trailer fields allow 4 KiB each
   before the CRLF, with at most 99 trailer fields.
2. `ActionReceived` delivers each validated object or array member in
   order. Match `mutation` on `Insert`, `Update` or `Delete`. Use
   `actionId (eventAction event)` to identify the underlying action and
   `eventId event` for deduplication. Revisions of the same action have
   distinct emission IDs. SSE `id:` fields do not affect this cursor.
   The API validates the whole JSON record before delivery. A malformed
   known variant or unknown discriminator fails that record.
3. Keep callbacks short. Persist the mutation and its event ID atomically
   before returning `Continue` or `Stop`. Both decisions commit one emission
   in memory. A synchronous exception yields `ActionCallbackFailed` with
   the previous checkpoint. Asynchronous cancellation propagates and
   closes the stream. Recover from durable state after cancellation.
4. `ActionGap` reports a disconnect, timeout or truncation with the last
   successful checkpoint, even on the final attempt. Without progress the
   Client repeats the original request. A live-only reconnect can miss
   events. Replay retention is unknown. Reconcile gaps in your application.
   Returning `Stop` on any notice closes the stream successfully without
   further callbacks. Reaching `until_id` also stops delivery. A bounded
   window can finish at a complete chunked or length-delimited HTTP body.
   A socket close alone leaves completion uncertain and signals a gap.

Share one client per account. The default opening allowance is 20 per
rolling minute, based on a single earlier observation. Supply a separate
positive budget from `newHistoryBudget` to choose another ceiling or
share between clients. The [same pacing rules](../README.md#share-the-rest-request-budget)
apply to each open, including retries. Set a total of 0–5 reconnects.
Continuing after a gap waits 1, 2, 4, 8 and 16 seconds respectively,
subject to quota. SSE `retry:` fields cannot increase the budget or
shorten these waits. HTTP errors are terminal, including `ActionStatus 401`,
`ActionStatus 403` and `ActionRateLimited` on 429. Future opens honor the
cooldown. Opening allows 15 seconds after admission and individual body
reads allow 120 seconds. Use an outer timeout for a total deadline.

Read `actionOutcome` and `actionCheckpoint` even after failure. The
Client redacts its diagnostics. Keep original subscriptions, payloads,
IDs and application logs private. For offline replay provide a UTC clock
value and an `ActionReply` per connection with final status, headers
and arbitrary byte chunks. End of list models HTTP body completion.
Replay spends no quota, skips delays and needs no credentials.

## Reproduce the checks

Follow the [build instructions](../README.md#build-and-test).
Stack and Cabal run the [replays](../test/EventSpec.hs) and
[controlled clock tests](../test/PacingSpec.hs).
`sh scripts/check-runtimes.sh` links the [installed
consumer](../test/runtime/Events.hs) against an [independent TLS
peer](../scripts/event_cases.py). All payloads and selectors were
invented for these tests. Both runtimes exercise populated GETs and
continuations. The threaded run also checks defaults, empty results,
bad payloads, redirects, authorization failures, throttling and later
page failures. The [SSE consumer](../test/runtime/Actions.hs) checks
both runtimes. The [independent TLS peer](../scripts/check-actions-runtime.py)
sends invented data for all 16 discriminators. [Replay tests](../test/ActionSpec.hs)
exercise every byte split, failed callbacks and the block limit. All peer
traffic stays on loopback. Live access and replay retention remain unverified.
