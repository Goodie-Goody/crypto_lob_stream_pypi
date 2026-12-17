# Output tables, column by column

[Back to the README](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#readme)

Every table's `timestamp_ms` is local receive time; several also carry a separate, nullable `exchange_ts` — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) for the distinction and why it matters.

## trades

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange | string | e.g. `binance` |
| asset | string | Native symbol, e.g. BTCUSDT |
| trade_id | int64 | Exchange trade ID (UUID-based IDs are hashed to a stable int) |
| price | float64 | |
| quantity | float64 | |
| buyer_maker | bool | True if the buyer was the maker |
| fill_count | int32 (nullable) | Fills the row stands for. OKX's `trades` channel merges the fills of one taker order at one price into one message; this is its `count`. Null on exchanges that send each fill (from 0.11.0) |

## depth (diff events)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange | string | |
| asset | string | |
| side | string | bid or ask |
| price | float64 | |
| quantity | float64 | 0.0 means the level was removed |
| first_update_id | int64 | Sequence start (exchange-specific; falls back to timestamp where no sequence id exists) |
| last_update_id | int64 | Sequence number for replay ordering |

## snapshots

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Snapshot time (Unix ms) |
| exchange | string | |
| asset | string | |
| side | string | bid or ask |
| price | float64 | |
| quantity | float64 | |
| last_update_id | int64 | Snapshot anchor for diff replay |

A snapshot is captured at the start of every connection (and after reconnects), and again automatically whenever a gap is detected and `resync_on_gap=True`. Binance fetches it via REST; the other exchanges deliver it over the WebSocket.

## gaps

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | When the gap was detected (Unix ms) |
| exchange | string | |
| asset | string | |
| expected_update_id | int64 | What the next message's first_update_id should have been |
| received_update_id | int64 | What it actually was |
| gap_size | int64 | Number of missed update ids |

## checksums

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | When the mismatch was detected (Unix ms) |
| exchange | string | Currently only `kraken` |
| asset | string | |
| expected | int64 | CRC32 computed from the live book mirror |
| received | int64 | Checksum the exchange sent |

Matches are not written (that would be a row per update); only mismatches are persisted, since they're the actionable signal.

## funding (futures/perps only)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange | string | |
| asset | string | |
| mark_price | float64 | `None` for `okx_swap` — see [Known limitations](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#known-limitations) |
| funding_rate | float64 | |
| next_funding_ms | int64 | Next funding settlement time (Unix ms) |

## liquidations (futures/perps only)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange | string | |
| asset | string | |
| side | string | As each exchange sends it: the side of the liquidation **order** on Binance and OKX (`sell` = a long was liquidated), the side of the liquidated **position** on Bybit (`buy` = a long was liquidated) |
| price | float64 | |
| quantity | float64 | |
| order_type | string (nullable) | e.g. `LIMIT` (from 0.10.0; `binance_futures` only) |
| time_in_force | string (nullable) | e.g. `IOC` (from 0.10.0; `binance_futures` only) |
| order_status | string (nullable) | Binance `X`, e.g. `FILLED` (from 0.10.0; `binance_futures` only) |
| avg_price | float64 (nullable) | Binance `ap`, average fill price (from 0.10.0) |
| last_filled_qty | float64 (nullable) | Binance `l` (from 0.10.0) |
| filled_qty_cum | float64 (nullable) | Binance `z`, cumulative filled quantity (from 0.10.0) |

Every row is a forced position closure — the most direct real-time signal of leveraged positions getting stretched, the actual stress event rather than just a precursor to one.

## open_interest (futures/perps only)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive/poll time (Unix ms) — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see [Timestamps](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#timestamps-timestamp_ms-vs-exchange_ts) |
| exchange | string | |
| asset | string | |
| open_interest | float64 | Total outstanding contracts/base currency |
| open_interest_value | float64 | In quote currency (e.g. USD), where the exchange provides it. `None` for `binance_futures` — see [Known limitations](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#known-limitations) |

Liquidations are the fire; open interest is the fuel — the two are meant to be read together for stress research, not separately.

## funding_settlements (binance_futures only, from 0.10.0)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local poll time (Unix ms) |
| exchange_ts | int64 | Settlement (funding) time |
| exchange | string | |
| asset | string | |
| funding_rate | float64 | The rate actually settled |
| mark_price | float64 (nullable) | Mark price at settlement, where provided |

Polled from Binance Futures' REST funding history (default hourly, `funding_history_poll_interval`) and deduplicated on settlement time. Distinct from `funding`, which records the per-second *predicted* rate.

## connections (from 0.10.0)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | When the event happened (Unix ms) |
| exchange | string | |
| asset | string | Always `ALL`: one connection serves all of an exchange's assets |
| feed | string | `main`, or `aux` for a second connection (e.g. Binance Futures' markPrice/forceOrder) |
| event | string | `connect` or `disconnect` |
| detail | string | The URL on connect; the reason on disconnect (an error, `closed`, or `stopped`) |

Coverage and downtime, recorded in the data itself: the interval between a `disconnect` and the next `connect` is time when nothing was captured.

## book_ticker (opt-in, from 0.10.0)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) |
| exchange_ts | int64 (nullable) | Event time — futures only; spot bookTicker carries none |
| exchange | string | `binance` or `binance_futures` |
| asset | string | |
| update_id | int64 | Binance `u` |
| bid_price, bid_qty, ask_price, ask_qty | float64 | Native best bid/offer and visible sizes |

Enable with `book_ticker=True` / `--book-ticker`. It fires on every top-of-book change, so it is high volume. Top of book can also be reconstructed from `depth/`; this table is the exchange's own view of it.

## raw (opt-in, from 0.10.0)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) |
| seq | int64 | Receive order within the process |
| exchange | string | |
| asset | string | Always `ALL` |
| feed | string | `main` or `aux` |
| payload | string | The WebSocket message exactly as received |

Enable with `keep_raw=True` / `--keep-raw`. Every other table is a parsed view; this one lets you re-parse later with fields the package doesn't extract. Storage-heavy — size the disk accordingly.
