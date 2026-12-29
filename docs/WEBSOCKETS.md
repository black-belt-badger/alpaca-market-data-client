# Stream Basic market data

Use `streamMarketData` from `Alpaca.Client` with an executable linked
with `-threaded`. The [pinned API guide](https://hackage.haskell.org/package/alpaca-market-data-api-0.1.0.0/src/docs/WEBSOCKETS.md)
describes the typed payloads, optional fields and wire contracts.

| Feed | Production path | Explicit channels exercised with a synthetic peer |
| --- | --- | --- |
| `StockIex` | `/v2/iex` | Trades, Quotes, Bars, DailyBars, UpdatedBars, Statuses, Lulds, Imbalances |
| `StockDelayedSip` | `/v2/delayed_sip` | Trades, Quotes, Bars, DailyBars, UpdatedBars, Statuses, Lulds, Imbalances |
| `StockOvernight` | `/v1beta1/overnight` | Trades, Quotes, Bars, DailyBars, UpdatedBars, Statuses, Lulds, Imbalances |
| `CryptoUs` | `/v1beta3/crypto/us` | Trades, Quotes, Bars, DailyBars, UpdatedBars, Orderbooks |
| `CryptoUs1` | `/v1beta3/crypto/us-1` | Trades, Quotes, Bars, DailyBars, UpdatedBars, Orderbooks |
| `CryptoEu1` | `/v1beta3/crypto/eu-1` | Trades, Quotes, Bars, DailyBars, UpdatedBars, Orderbooks |
| `OptionIndicative` | `/v1beta1/indicative` | Trades, Quotes |
| `StreamNews` | `/v1beta1/news` | News |
| `StreamKalshi` | `/v1/event_contracts/kalshi` | Trades, Quotes |
| `StreamTest` | `/v2/test` | Trades, Quotes, Bars with FAKEPACA |

The table shows offline wire coverage. The provider can restrict particular
channels or accounts. Derived overnight data offers indicative quotes and
delayed trades. Indicative options have derived quotes and delayed trades.
Synthetic peers exercise the indicative timestamp variants. The timestamp
representation of actual provider events still needs an authorized check.

```haskell
{-# LANGUAGE OverloadedStrings #-}
import Alpaca.Client
import Alpaca.Streaming.Events (MarketPayload (..), cryptoQuoteBidPrice)
import Alpaca.Streaming.MarketData (StreamChannel (Quotes))
import qualified Alpaca.Streaming.WebSocket as Session

listen :: Credentials -> IO (Either StreamFailure ())
listen credentials =
  streamMarketData credentials CryptoUs1 [(Quotes, ["BTC/USD"])] 2 $ \event _ ->
    case event of
      Session.Acknowledged -> putStrLn "Subscription confirmed" >> pure KeepSubscriptions
      Session.DataEvent Session.Matched (Session.Market (CryptoQuoteEvent quote)) _ ->
        print (cryptoQuoteBidPrice quote) >> pure StopSubscriptions
      Session.PossibleGap -> putStrLn "Check for missing quotes" >> pure KeepSubscriptions
      _ -> pure KeepSubscriptions
```

The callback receives the current intent and last complete confirmed
snapshot as `SubscriptionState`. Only `DataEvent Matched` means the data
matches that snapshot. Unsolicited data can arrive while a command is in
flight. Unknown tags carry their parsed object. Stock corrections and
cancellations or trade errors accompany trades and require no command.
A malformed known event rejects the entire message. Data and control
messages arrive separately under the typed session protocol.

The Client negotiates `application/msgpack` for `OptionIndicative` and uses
binary messages for authentication, commands, replies and data. Its
`OptionTradeData` and `OptionQuoteData` payloads preserve nanosecond
timestamps from RFC 3339 strings or MessagePack Timestamp extensions.
The other feeds use JSON text. News arrives as `Article`. A subscription
matches any of its symbols, and a wildcard includes articles without
symbols. Use the article ID and update time to distinguish revisions and
treat HTML content as untrusted text. Kalshi uses `KalshiTradeEvent` and
`KalshiQuoteEvent` under `Market`. Contract symbols are case-sensitive.
The trade price is for YES, including trades with a NO taker, and the
four bid and ask levels are independent.

Return `ReplaceSubscriptions` with all desired channel and symbol pairs
from any callback. An empty set unsubscribes everything. A new connection
can start with an empty set and choose its first subscriptions on
`Authenticated`. The client confirms removals before adding symbols and
checks the entire snapshot for each command. A recoverable update refusal
such as 405 yields `UpdateRejected` with the last confirmed state intact.
Continue reading with `KeepSubscriptions`, or supply an explicit replacement
to release the hold on further changes. The hold survives a reconnect.
Use `StopSubscriptions` on any event to exit, including partway through a
batch. Callbacks run synchronously, so a slow callback delays reads.

The Basic stock budget allows 30 distinct explicit symbols across channels.
Indicative options allow up to 200 explicit quote symbols. The quote limit
does not cap trades. Option trades, news and crypto accept API-valid
wildcards. The Client allows one live call per
feed in the process, shared with `streamBars`, even with different keys.
An overlapping call returns `StreamAlreadyRunning` before connecting.
Account limits also include connections in other processes. The provider's
405 and 406 are typed as symbol and connection limits. A rejected
credential, entitlement or connection limit ends the call. WebSocket
requests use their own connection and subscription limits.

Each socket has a 15-second open budget, 10 seconds for authentication,
15 seconds per subscription update and 120 seconds of read inactivity.
Frames and assembled messages are limited to 1 MiB. A failed connection
or retryable provider failure such as a slow-consumer refusal signals
`PossibleGap` after release, including on the final attempt. A budget of
0 to 5 reconnects controls backoff at 1, 2, 4, 8 and 16 seconds. A new
socket authenticates and reconciles the current intent before matching
data. The Client passes through duplicate events. Reconcile history
using the same feed where available. Drop local crypto books on a gap
and wait for a reset before applying deltas with `applyOrderbook`.

A voluntary stop initiates WebSocket Close 1000 and allows one second for
a reply before releasing TLS. Cancellation and callback exceptions
propagate after release. `replayMarketData` runs the same protocol with
one list of complete messages per connection. Supply MessagePack bytes for
indicative options and JSON bytes for the other feeds. It needs no credentials,
network or threaded runtime. Use the [packaged loopback checks](../scripts/check-stream-runtime.py)
to verify transport and shutdown. The [build and test instructions](../README.md#build-and-test)
describe the isolated environment and prerequisites.
