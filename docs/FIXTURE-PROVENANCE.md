# Synthetic test inputs

The Client contributors authored the test data below for this package under
the [MIT license](../LICENSE). These inputs are constructed test values.
The loopback peers generate certificates locally with OpenSSL. Paper and
production data, account information and credentials are outside this inventory.

| Source | Fixture and case identifiers |
| --- | --- |
| [Stock HTTPS cases](../scripts/stock_cases.py) | The 18 named rows of `cases`, with synthetic bar, trade, quote, auction and snapshot objects. |
| [Basic HTTPS cases](../scripts/basic_cases.py) | Crypto, option, news and screener rows of `cases`, including minimal replies and continuation bodies. |
| [Event HTTPS cases](../scripts/event_cases.py) | Event contract and corporate-action rows of `cases`, including the group map from `action_groups`. |
| [History peer](../scripts/check-history-runtime.py) | `EMPTY` and `MORE` pages and the response framing, gzip, pagination, status and cancellation variants in `main`. |
| [Market WebSocket peer](../scripts/check-stream-runtime.py) | `matrix` and `extended_matrix` for JSON feeds, plus `option_peer` and `pack_fixture` for binary options. Other session cases add synthetic control frames and connection interruptions. |
| [Corporate-action SSE peer](../scripts/check-actions-runtime.py) | `event` and `variants` construct disclosures for the variants, reconnect, filtering and refusal cases. Framing and malformed responses are composed by the peer around those records. |
| [Typed event runtime](../test/runtime/Events.hs) and [typed market runtime](../test/runtime/Market.hs) | Independently written expected observations and inline replay inputs. |
| Unit suites and other runtime drivers | The stock, Basic, event, WebSocket, SSE, history and pacing suites construct their own inline inputs, replies and simulated times. |

The Demo adapts selected cases as installed replay inputs. Its provenance
ledger identifies the origin of each packaged file and the Client revision
used for the adaptation.
