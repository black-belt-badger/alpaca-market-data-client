# 0.1.0.1

Return a sanitized `HistoryTransportError` on fetch after invalid REST proxy setup. Keep existing constructors and preserve cancellation.

# 0.1.0.0

- Execute and replay Basic indicative options, news and Kalshi WebSockets through the typed session. Indicative options use binary MessagePack controls, commands and data with nanosecond timestamps.
- Apply Basic subscription validation to the legacy minute-bar entry points. Validate REST and SSE response framing before accepting complete bodies.
- Stream corporate action mutations over authenticated HTTPS with `streamCorporateActions` and replay synthetic chunks with `replayCorporateActions`. Resume after successful callbacks, suppress inclusive duplicates and share a separate opening budget. Link network consumers with `-threaded`.
- Execute and replay all 11 event contract GETs and the corporate actions REST query through `EventCall`, `fetchEvent`, `replayEvent` and `replayEventWithTargets`. Share the existing REST budget and transport bounds.
- Execute and replay all 19 crypto, option, news and screener GETs through `BasicCall`, `fetchBasic`, `replayBasic` and `replayBasicWithTargets`. Share pacing, transport limits and errors with stocks and historical bars.
- Execute and replay all 18 US stock REST GETs through `StockCall`, `fetchStock`, `replayStock` and `replayStockWithTargets`. Keep the original `fetchBars` interface and share its budget, transport bounds and status handling.
- Pace all history pages and concurrent callers at 180 requests per rolling minute by default. Share a configurable `HistoryBudget` across clients and respect tighter server quotas without automatic retries.
- Read the final HTTP response after interim replies, cap encoded history targets at 64 KiB and redact request diagnostics. Enforce the 8 MiB response limit across all gzip members and on the encoded body.
- Group the public history request, reply, error and quota types in `Alpaca.Client.History.Types`. The existing `Alpaca.Client` and `Alpaca.Client.History` imports still work.
- Use the `alpaca-market-data-client` and `alpaca-market-data-api` package names with the same Haskell imports.
- Require `-threaded` for executables calling `streamBars`. A valid request on the default runtime returns `Left StreamRequiresThreadedRuntime` before connecting. Replay works with either runtime.
- Initiate a normal WebSocket Close on `Stop` and bound the wait for a peer reply.
- Read historical stock and crypto bars, follow opaque page tokens and replay HTTP replies.
- Execute typed Basic stock and crypto WebSocket subscriptions, including incremental changes, automatic stock trade events and bounded reconnects with visible gaps.
- Consume acknowledged WebSocket minute bars and report possible data gaps on reconnect.
