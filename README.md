# crypto-lob-stream

[![PyPI](https://img.shields.io/pypi/v/crypto-lob-stream)](https://pypi.org/project/crypto-lob-stream/)
[![Python](https://img.shields.io/pypi/pyversions/crypto-lob-stream)](https://pypi.org/project/crypto-lob-stream/)
[![Downloads](https://static.pepy.tech/badge/crypto-lob-stream)](https://pepy.tech/projects/crypto-lob-stream)
[![Downloads per month](https://img.shields.io/pypi/dm/crypto-lob-stream)](https://pypistats.org/packages/crypto-lob-stream)
[![Tests](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/actions/workflows/test.yml/badge.svg)](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/actions/workflows/test.yml)
[![License: MIT](https://img.shields.io/pypi/l/crypto-lob-stream)](LICENSE)
[![Dataset on Hugging Face](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fhuggingface.co%2Fapi%2Fdatasets%2FGoooddy%2Fcrypto-lob-stream&query=%24.downloads&label=dataset%20downloads%20%2830%20days%29&logo=huggingface&color=yellow)](https://huggingface.co/datasets/Goooddy/crypto-lob-stream)
[![GitHub stars](https://img.shields.io/github/stars/Goodie-Goody/crypto_lob_stream_pypi?style=flat)](https://github.com/Goodie-Goody/crypto_lob_stream_pypi)

Stream Level 2 order book, trade, and funding-rate data from major crypto exchanges (spot and perpetual futures) to local disk or Google Cloud Storage, in analysis-ready Parquet.

**Supported exchanges:** Binance, Binance USDⓢ-M Futures, Coinbase, OKX, OKX swap, Kraken, Bybit, Bybit linear.

## Why this exists

High-quality, granular limit order book data is one of the biggest barriers to entry in high-frequency and microstructure research. For most markets the full depth-of-book feed is behind a paywall, licensed, time-limited, or never released publicly at all, which puts serious order-book research out of reach for many independent researchers, students, and small teams that cannot afford the resources required to surmount these challenges.

I experienced it as well, which is where the motivation to build this came from.

The focus on crypto is due to its unique exception compared to other asset classes: the major crypto exchanges publish full L2 order book and trade data over free, public WebSocket feeds. This package puts a single, consistent interface in front of several of them, so anyone can collect continuous, fully reconstructable order book data with one command (or several, concurrently, in one process) and store it in an open format. The goal is simple: lower the data barrier for high-frequency and market-microstructure research, at least in the one asset class where the raw feeds are genuinely open.

As a contribution back to the community, the order book, trade, and futures data recorded with this package across all supported exchanges are published freely every day on [Hugging Face](https://huggingface.co/datasets/Goooddy/crypto-lob-stream).

---

## Install

```bash
# Local output only
pip install crypto-lob-stream

# With Google Cloud Storage support
pip install crypto-lob-stream[gcs]

# Faster event loop (uvloop; Linux and macOS)
pip install crypto-lob-stream[fast]

# The export command (adds polars)
pip install crypto-lob-stream[export]

# Features and stress events (adds polars, numpy, numba)
pip install crypto-lob-stream[features]
```

Requires Python 3.10+.

**Windows users:** if you see a warning that the `Scripts` directory is not on PATH, add it via System Settings > Environment Variables > Path. Until then, run with `python -m crypto_lob_stream.cli` instead of `crypto-lob-stream`.

---

## Quickstart

### Python

```python
from crypto_lob_stream import LOBStreamer

streamer = LOBStreamer(
    assets=["BTCUSDT", "ETHUSDT", "SOLUSDT"],
    exchange="binance",
    output="local",
    output_dir="./lob_data",
)
streamer.run()
```

### CLI

```bash
crypto-lob-stream --assets BTCUSDT,ETHUSDT --output-dir ./data
```

Press Ctrl+C to stop cleanly. Parquet files start landing within a few minutes.

### Real-time callbacks

Hook into every trade, depth, gap, or checksum-failure event as it arrives, for live monitoring or piping into your own sink:

```python
def on_trade(record):
    print(f"{record['exchange']} {record['asset']} {record['price']} x {record['quantity']}")

def on_gap(record):
    print(f"GAP on {record['exchange']}/{record['asset']}: missed {record['gap_size']} updates")

streamer = LOBStreamer(
    assets=["BTCUSDT"],
    exchange="binance",
    on_trade=on_trade,
    on_gap=on_gap,
)
streamer.run()
```

See "Supported exchanges & features" below for symbol formats, futures/perps, and running multiple exchanges concurrently.

---

## Supported exchanges & features

| Exchange | `exchange=` | Type | Symbol format | Snapshot source | Gap detection | Checksum verification |
|---|---|---|---|---|---|---|
| Binance | `binance` | Spot | `BTCUSDT` | REST | Yes | No |
| Binance USDⓢ-M Futures | `binance_futures` | Perpetual | `BTCUSDT` | REST | Yes | No |
| Coinbase | `coinbase` | Spot | `BTC-USD` | WebSocket | No | No |
| OKX | `okx` | Spot | `BTC-USDT` | WebSocket | Yes | No¹ |
| OKX swap | `okx_swap` | Perpetual | `BTC-USDT` | WebSocket | Yes | No¹ |
| Kraken | `kraken` | Spot | `BTC/USD` | WebSocket | No | Yes |
| Bybit | `bybit` | Spot | `BTCUSDT` | WebSocket | Yes | No |
| Bybit linear | `bybit_linear` | Perpetual | `BTCUSDT` | WebSocket | Yes | No |

¹ OKX is deprecating its `books`-channel checksum in favor of `seqId`/`prevSeqId` validation, which this package already implements as gap detection for `okx`/`okx_swap` — see "Data integrity" below.

Symbols are normalised per exchange, so `BTCUSDT`, `BTC-USDT`, and `BTC/USDT` all resolve to the correct native form for whichever exchange you choose. `okx_swap` and `bybit_linear` automatically format the perpetual-contract symbol (`BTC-USDT-SWAP`, plain `BTCUSDT`) from whatever you pass in.

### Picking an exchange

```python
LOBStreamer(assets=["BTC-USD"], exchange="coinbase", output_dir="./data").run()
LOBStreamer(assets=["BTC-USDT"], exchange="okx", output_dir="./data").run()
LOBStreamer(assets=["BTC/USD"], exchange="kraken", output_dir="./data").run()
LOBStreamer(assets=["BTCUSDT"], exchange="bybit", output_dir="./data").run()
```

### Futures / perpetuals

Three adapters cover USDT-margined (or USDⓢ-M) perpetual contracts: `binance_futures`, `okx_swap`, `bybit_linear`. Each adds three Parquet tables alongside the usual `trades/`/`depth/` ones: `funding/` (mark price, funding rate, next funding time), `liquidations/` (forced position closures), and `open_interest/` (total outstanding leveraged exposure) — together, the standard set for studying leverage and liquidity stress:

```python
LOBStreamer(assets=["BTCUSDT"], exchange="binance_futures", output_dir="./futures_data").run()
```

### Multiple exchanges in one process

Run several exchanges — spot, perpetual, or a mix — concurrently inside a single process and event loop, instead of launching one process per exchange:

```python
streamer = LOBStreamer(
    exchanges=[
        {"exchange": "binance", "assets": ["BTCUSDT", "ETHUSDT"]},
        {"exchange": "kraken", "assets": ["BTC/USD"]},
        {"exchange": "binance_futures", "assets": ["BTCUSDT"]},
    ],
    output_dir="./lob_data",
)
streamer.run()
```

Each exchange keeps its own independent WebSocket connection and reconnect loop — one exchange having connection trouble doesn't affect the others. Output is identical in shape to running each exchange as a separate single-exchange process; this is purely about process count, not data shape. Symbol formats differ per exchange, so each entry carries its own asset list rather than sharing one across exchanges.

CLI equivalent:

```bash
crypto-lob-stream --exchanges "binance:BTCUSDT,ETHUSDT;kraken:BTC/USD;binance_futures:BTCUSDT" --output-dir ./data
```

---

## Data integrity

Two independent integrity checks run alongside data capture.

### Gap detection

On by default (`detect_gaps=True`) for exchanges with real sequence numbers (see table above). After every depth message, the new message's `first_update_id` is checked against the previous message's `last_update_id`; a mismatch means updates were missed and is logged plus written to a `gaps/` table (also checked at the very first live message after a connection, against the snapshot's own update id). Not meaningful for Coinbase/Kraken, which lack a real per-message sequence number — skipped automatically there rather than producing meaningless rows.

When a gap is detected and `resync_on_gap=True` (default), a fresh snapshot is fetched automatically wherever a REST endpoint exists (Binance, Binance Futures). For socket-snapshot exchanges (OKX, Bybit family) there's no independent way to re-fetch just a snapshot without a full reconnect, so today this case logs and records the gap; the next automatic reconnect re-establishes a clean snapshot.

### Checksum verification (Kraken)

Off by default (`verify_checksums=True` to enable). For Kraken, a live top-of-book mirror is maintained per asset and verified against the CRC32 checksum Kraken sends on every `book` message. This is a correctness check on the book reconstruction logic itself, independent of and complementary to gap detection. Mismatches are logged and written to a `checksums/` table.

```python
streamer = LOBStreamer(
    assets=["BTC/USD"],
    exchange="kraken",
    verify_checksums=True,
    on_checksum_fail=lambda r: print(f"mismatch: {r}"),
)
streamer.run()
```

### Auditing captured data for coverage gaps

Separate from the two live checks above, `audit_coverage()` inspects Parquet files already on disk and flags hours whose data looks suspiciously thin relative to the file's intended time window — the signature left behind by, for example, two writes colliding on the same output path (fixed in 0.9.2; see "Known limitations" below and the [0.9.2 release notes](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/releases/tag/v0.9.2) for the full story). Useful both as a one-time check on older data and as an ongoing spot-check against future regressions of the same shape.

```python
from crypto_lob_stream import audit_coverage, summarize

# window_seconds must match what a healthy file is actually expected to
# cover: 3600 for raw hour-named files, or your compact() granularity in
# seconds for already-compacted files (86400 for "day", etc.)
results = audit_coverage("./lob_data/trades/binance/BTCUSDT", window_seconds=3600)
print(summarize(results))
```

---

## Output structure

```
{output_dir}/
  trades/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet
  depth/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet
  snapshots/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet
  gaps/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet            # only written when a gap is detected
  checksums/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet       # only written on a mismatch
  funding/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet         # futures/perps only
  liquidations/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet    # futures/perps only
  open_interest/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet   # futures/perps only
  funding_settlements/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet  # binance_futures only
  connections/{exchange}/ALL/YYYY-MM-DD-HHMMSS.parquet         # every connect/disconnect
  book_ticker/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet     # only with book_ticker=True
  raw/{exchange}/ALL/YYYY-MM-DD-HHMMSS.parquet                 # only with keep_raw=True
```

All files are Snappy-compressed Parquet, flushed every 5 minutes by default (configurable with `--flush-interval`). Output is always partitioned by exchange first, then asset, so running multiple exchanges never collides, even for the same symbol on two different exchanges.

> **Note for users of pre-0.7.0 versions:** every Parquet table now carries an explicit `exchange` column, and paths are nested one level deeper (`{prefix}/{exchange}/{asset}/...` instead of `{prefix}/{asset}/...`). Existing data will sit alongside the new layout rather than merge into it — move it under an `{exchange}/` subfolder manually if you want one unified tree.

> **Note for users of pre-0.9.2 versions:** filenames changed from hour precision (`YYYY-MM-DD-HH.parquet`) to full second precision (`YYYY-MM-DD-HHMMSS.parquet`) for every table except `snapshots` (which already used second precision). This fixes a real issue where multiple flushes within the same hour could silently overwrite one another — see "Known limitations" below and the [0.9.2 release notes](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/releases/tag/v0.9.2) for the full explanation. Existing pre-0.9.2 files aren't renamed automatically; new files simply use the corrected format going forward.

---

## Schemas

Every table's `timestamp_ms` is local receive time; several also carry a separate, nullable `exchange_ts` — see "Timestamps" below for the distinction and why it matters.

### trades

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) — see "Timestamps" below |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see "Timestamps" below |
| exchange | string | e.g. `binance` |
| asset | string | Native symbol, e.g. BTCUSDT |
| trade_id | int64 | Exchange trade ID (UUID-based IDs are hashed to a stable int) |
| price | float64 | |
| quantity | float64 | |
| buyer_maker | bool | True if the buyer was the maker |
| fill_count | int32 (nullable) | Fills the row stands for. OKX's `trades` channel merges the fills of one taker order at one price into one message; this is its `count`. Null on exchanges that send each fill (from 0.11.0) |

### depth (diff events)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) — see "Timestamps" below |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see "Timestamps" below |
| exchange | string | |
| asset | string | |
| side | string | bid or ask |
| price | float64 | |
| quantity | float64 | 0.0 means the level was removed |
| first_update_id | int64 | Sequence start (exchange-specific; falls back to timestamp where no sequence id exists) |
| last_update_id | int64 | Sequence number for replay ordering |

### snapshots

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

### gaps

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | When the gap was detected (Unix ms) |
| exchange | string | |
| asset | string | |
| expected_update_id | int64 | What the next message's first_update_id should have been |
| received_update_id | int64 | What it actually was |
| gap_size | int64 | Number of missed update ids |

### checksums

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | When the mismatch was detected (Unix ms) |
| exchange | string | Currently only `kraken` |
| asset | string | |
| expected | int64 | CRC32 computed from the live book mirror |
| received | int64 | Checksum the exchange sent |

Matches are not written (that would be a row per update); only mismatches are persisted, since they're the actionable signal.

### funding (futures/perps only)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) — see "Timestamps" below |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see "Timestamps" below |
| exchange | string | |
| asset | string | |
| mark_price | float64 | `None` for `okx_swap` — see "Known limitations" below |
| funding_rate | float64 | |
| next_funding_ms | int64 | Next funding settlement time (Unix ms) |

### liquidations (futures/perps only)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) — see "Timestamps" below |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see "Timestamps" below |
| exchange | string | |
| asset | string | |
| side | string | Side of the liquidated position |
| price | float64 | |
| quantity | float64 | |
| order_type | string (nullable) | e.g. `LIMIT` (from 0.10.0; `binance_futures` only) |
| time_in_force | string (nullable) | e.g. `IOC` (from 0.10.0; `binance_futures` only) |
| order_status | string (nullable) | Binance `X`, e.g. `FILLED` (from 0.10.0; `binance_futures` only) |
| avg_price | float64 (nullable) | Binance `ap`, average fill price (from 0.10.0) |
| last_filled_qty | float64 (nullable) | Binance `l` (from 0.10.0) |
| filled_qty_cum | float64 (nullable) | Binance `z`, cumulative filled quantity (from 0.10.0) |

Every row is a forced position closure — the most direct real-time signal of leveraged positions getting stretched, the actual stress event rather than just a precursor to one.

### open_interest (futures/perps only)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive/poll time (Unix ms) — see "Timestamps" below |
| exchange_ts | int64 (nullable) | The exchange's own event time, where provided — see "Timestamps" below |
| exchange | string | |
| asset | string | |
| open_interest | float64 | Total outstanding contracts/base currency |
| open_interest_value | float64 | In quote currency (e.g. USD), where the exchange provides it. `None` for `binance_futures` — see "Known limitations" |

Liquidations are the fire; open interest is the fuel — the two are meant to be read together for stress research, not separately.

### funding_settlements (binance_futures only, from 0.10.0)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local poll time (Unix ms) |
| exchange_ts | int64 | Settlement (funding) time |
| exchange | string | |
| asset | string | |
| funding_rate | float64 | The rate actually settled |
| mark_price | float64 (nullable) | Mark price at settlement, where provided |

Polled from Binance Futures' REST funding history (default hourly, `funding_history_poll_interval`) and deduplicated on settlement time. Distinct from `funding`, which records the per-second *predicted* rate.

### connections (from 0.10.0)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | When the event happened (Unix ms) |
| exchange | string | |
| asset | string | Always `ALL`: one connection serves all of an exchange's assets |
| feed | string | `main`, or `aux` for a second connection (e.g. Binance Futures' markPrice/forceOrder) |
| event | string | `connect` or `disconnect` |
| detail | string | The URL on connect; the reason on disconnect (an error, `closed`, or `stopped`) |

Coverage and downtime, recorded in the data itself: the interval between a `disconnect` and the next `connect` is time when nothing was captured.

### book_ticker (opt-in, from 0.10.0)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) |
| exchange_ts | int64 (nullable) | Event time — futures only; spot bookTicker carries none |
| exchange | string | `binance` or `binance_futures` |
| asset | string | |
| update_id | int64 | Binance `u` |
| bid_price, bid_qty, ask_price, ask_qty | float64 | Native best bid/offer and visible sizes |

Enable with `book_ticker=True` / `--book-ticker`. It fires on every top-of-book change, so it is high volume. Top of book can also be reconstructed from `depth/`; this table is the exchange's own view of it.

### raw (opt-in, from 0.10.0)

| Field | Type | Notes |
|---|---|---|
| timestamp_ms | int64 | Local receive time (Unix ms) |
| seq | int64 | Receive order within the process |
| exchange | string | |
| asset | string | Always `ALL` |
| feed | string | `main` or `aux` |
| payload | string | The WebSocket message exactly as received |

Enable with `keep_raw=True` / `--keep-raw`. Every other table is a parsed view; this one lets you re-parse later with fields the package doesn't extract. Storage-heavy — size the disk accordingly.

---

## Timestamps: `timestamp_ms` vs `exchange_ts`

Every trade, depth, funding, liquidation, and open-interest record carries two independent timestamps:

- **`timestamp_ms`** — always this process's local receive time (or, for REST-polled data like `binance_futures` open interest, local parse time). Never populated from anything the exchange sends. Consistent across every exchange and record type, which makes it the right field to sort or join on when you need a single trustworthy clock across sources.
- **`exchange_ts`** — the exchange's own event timestamp, kept separately, where the exchange actually provides one. Honestly `null` when it doesn't — never silently backfilled with local time, so a `null` here is a real signal ("this exchange/message didn't carry one"), not missing data.

Keeping these separate — rather than blending them into one ambiguous `timestamp_ms`, as earlier versions of this package did for some record types — means `timestamp_ms` is reliable for ordering and joining across exchanges, while `exchange_ts` stays available for anything that specifically needs the exchange's own clock: cross-checking against exchange-side event logs, or measuring `timestamp_ms - exchange_ts` as an approximate per-exchange, per-message-type capture latency (network transit plus local processing) — a research angle this split makes newly possible.

Coinbase and Kraken have no real exchange-assigned sequence number for `first_update_id`/`last_update_id`, so those two fields fall back to local receive time specifically when the exchange's own timestamp fails to parse — a separate, deliberate design choice from `exchange_ts`, which stays `null` in that same case rather than being backfilled. `first_update_id`/`last_update_id` need *some* usable ordering value on every row; `exchange_ts` doesn't carry that obligation.

> **Note for users of pre-0.9.0 versions:** `timestamp_ms` semantics changed. Previously it was inconsistent — some record types on some exchanges (e.g. Binance trades) carried the exchange's own timestamp, others carried local receive time, with no way to tell which from the data alone. From 0.9.0 forward it's always local receive time, and `exchange_ts` is new. Data captured before this version may have `timestamp_ms` values that are actually exchange time for some exchange/record-type combinations — treat pre-0.9.0 `timestamp_ms` values with that in mind if precise local-vs-exchange timing matters for your analysis.

---

## LOB reconstruction

A snapshot is the full book frozen at one instant. A diff is one change since the last message: a price level's size went up, went down, or the level disappeared entirely. Replaying a snapshot plus every diff after it, in order, rebuilds the book at any point in between — that's the entire idea. Diffs are used instead of repeatedly re-sending a full snapshot because almost every update only touches one or two price levels; re-sending hundreds of unchanged levels every time would be enormously wasteful.

Reconstruct each exchange's book separately — never merge order books across exchanges. Binance's BTC/USDT and Kraken's BTC/USD are different markets with different participants and can briefly disagree on price; there's no single combined ladder to merge them into. Cross-exchange analysis means comparing books side by side, not collapsing them into one.

### The ghost-level problem

Every exchange in this package signals removal only one way: a diff explicitly setting a price level's quantity to `0`. None of them tell you when a level has simply drifted outside whatever depth you intend to track — it just stops sending updates for that price, and "nothing changed" looks identical to "this fell out of scope." A naive replay (apply every diff, remove only on `quantity == 0`) accumulates these **ghost levels** indefinitely: price levels that are no longer real but were never explicitly zeroed.

This isn't a quirk of one exchange. [An independent 25-hour test against Binance](https://dev.to/oliverzehentleitner) (gap-free, sequence-validated, no pruning) ended with 20,758 tracked bid levels against a real ~1,000-level book — only 24% still matched reality. The fix in both his case and ours is the same: after every update, actively prune the book back to the depth you intend to maintain, rather than waiting for the exchange to tell you when a level should be dropped — for a level that's merely fallen out of scope, it never will. This is the exact bug already found and fixed in this package's own Kraken checksum mirror (see "Data integrity" above); `reconstruct.py` applies the identical fix generally, for anyone reconstructing from any exchange's data.

How exposed each exchange is depends on how narrow its tracked window is — narrower means drift happens more often, not "doesn't happen." Worth separating two genuinely different situations here: some of these numbers are hard ceilings the exchange itself enforces; others are just a depth this package happened to choose, which the underlying live stream isn't actually restricted to.

| Exchange | What's actually captured | Is the ceiling exchange-enforced? |
|---|---|---|
| Kraken | `depth: 100` (25 up to 0.11.0) | Yes — a subscription parameter; the exchange will never send level 101 |
| Bybit | `orderbook.50` | Yes — same idea, baked into the subscribed topic name |
| Bybit linear | `orderbook.200` (`orderbook.50` up to 0.11.0) | Yes — same |
| OKX / OKX swap | `books` channel | Yes — confirmed via OKX's own docs: the channel itself is a fixed 400 levels, not something we requested |
| Binance / Binance Futures | REST snapshot requested at 1000 | **No** — 1000 is a depth *we* chose for the snapshot call; the live diff stream itself isn't capped, so without pruning the book can genuinely drift past 1000 over time |
| Coinbase | `level2_batch`, full book | No known ceiling documented anywhere — there's no number to enforce |

This applies identically across spot and futures — it's a property of the snapshot-plus-diff protocol shape every adapter shares, not something tied to market type.

### Using the built-in reconstruction helper

```python
from crypto_lob_stream import reconstruct

book = reconstruct("./lob_data", exchange="kraken", asset="BTC/USD")
bids, asks = book.top(n=10)   # best 10 levels per side, correctly pruned
```

`reconstruct()` loads the most recent snapshot plus every depth diff after it from your output directory, replays them, and returns a `BookReconstructor` already pruned to a sensible default depth for that exchange (the table above). Pass `max_depth=` to override it; pass `max_depth=None` to disable pruning entirely (not recommended, for the reasons above). Requesting a depth deeper than what was actually captured — e.g. more than 25 for Kraken, more than 50 for Bybit/Bybit linear — can't recover data that was never subscribed to; `book.top(n=...)` returns whatever depth is actually available in that case, and raises a `UserWarning` naming the exchange, its real captured depth, and a link back to this section, rather than silently handing back fewer rows than you asked for with no explanation.

This operates entirely offline, on Parquet files already on disk. It doesn't run live or connect to any exchange — that's a deliberate scope boundary, not an oversight: a live, continuously-maintained in-memory book is a different job (one ccxt.pro already does), and this package is about capturing the event stream, not maintaining a live one.

### Manual reconstruction

If you're not using Python, or want full control over the replay:

1. Load the nearest `snapshots/` file whose `timestamp_ms` precedes your target window. Its `last_update_id` is the anchor.
2. Discard depth diff rows at or before the snapshot anchor.
3. Apply remaining diffs in ascending `last_update_id` order. Each diff's `quantity` is the level's new total size, not a delta — set it directly, and remove the level when `quantity` is `0.0`.
4. **After every update, prune back to your intended depth.** This step is the fix for the ghost-level problem above — without it, you will reproduce it.
5. Cross-check against `gaps/` for that exchange/asset — any gap row covering your window means a contiguous diff sequence isn't available across that point. Treat the gap as a hard reset rather than reconstructing across it; a fresh snapshot is written immediately after every detected gap where `resync_on_gap=True` and a REST endpoint exists.

For exchanges with true sequence ids, the update ids give exact ordering and gap detection. For Coinbase and Kraken, the message timestamp is the ordering key, and Kraken's checksum table (if run with `verify_checksums=True`) is the integrity signal to check instead.

---

## Compacting Parquet files

By default, every `flush_interval` (5 minutes) produces a new small Parquet file. Over months of continuous capture that becomes tens of thousands of tiny files per exchange/asset — slow to query and slow to even list, especially in cloud storage where each file open carries real latency. This is a separate concern from reconstruction above: it's pure file consolidation, doesn't touch a single row of data, and is worth doing whether or not you ever reconstruct anything.

```python
from crypto_lob_stream import compact, compact_tree

# One (prefix, exchange, asset) leaf at a time:
compact("lob_data/depth/binance/BTCUSDT",
        "lob_data_compacted/depth/binance/BTCUSDT",
        granularity="month")

# Or the whole output_dir at once:
compact_tree("lob_data", "lob_data_compacted", granularity="month")
```

`granularity` is `"day"`, `"week"`, `"month"`, or `"year"` — pick whatever matches how you'll actually query the data later. Pass `delete_source=True` once you trust the result, to remove the small originals after merging; it defaults to `False` so the first run is non-destructive. `compact()`/`compact_tree()` tolerate a bucket spanning a schema change (e.g. a field added in a newer package version) by filling the missing column with `null` in the older rows, rather than raising.

---

## Auditing existing data for coverage gaps

Version 0.9.2 fixed a bug where, at any `flush_interval` under 3600 seconds (the default is 300), files named with hour-only precision could get silently overwritten by a later flush within the same hour — see the [0.9.2 release notes](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/releases/tag/v0.9.2) for the full explanation. `audit_coverage()` checks existing captured files for the timestamp-clustering signature that bug leaves behind: real data spread thin across a whole hour looks very different from a burst crammed into a few minutes with silence either side.

```python
from crypto_lob_stream import audit_coverage, summarize

# Point this at a single (prefix, exchange, asset) leaf, or a whole tree
results = audit_coverage("./lob_data/trades/binance/BTCUSDT", window_seconds=3600)
print(summarize(results))
```

`window_seconds` must match what a healthy file is actually expected to cover, or this produces noisy, meaningless results:

- **Raw, uncompacted files** (one file per `flush_interval`, the default output shape): pass `flush_interval` itself, e.g. `60` — each file only ever covers one flush's worth of time by design, so comparing it against a full hour will flag almost everything as suspicious even when nothing is wrong.
- **Compacted files** (after `compact()`/`compact_tree()`, one file per day/week/month/year bucket): pass that granularity in seconds, e.g. `86400` for `"day"` — these genuinely are expected to span close to their full bucket.
- **Legacy hour-named files from before 0.9.2**: the default `3600` is exactly right — this is what the tool was originally built to check.

`snapshots/` files are a special case worth knowing about: a snapshot is captured once per WebSocket connection, not spread continuously through an hour, so `audit_coverage()` will flag even a perfectly healthy snapshot file as "narrow" if pointed at it directly. Exclude `snapshots/` paths from this check entirely rather than trying to interpret its results there.

Useful both as a one-time check on older data and as an ongoing spot-check against future regressions of the same shape.

---

## Advanced: streaming to Google Cloud Storage

```bash
pip install crypto-lob-stream[gcs]
crypto-lob-stream setup   # one-time wizard, saves bucket + service-account key path
crypto-lob-stream --assets BTCUSDT --exchange binance --output gcs
```

Config is saved to `~/.crypto_lob_stream/config.json`, so credentials apply automatically on later runs. Check it with `crypto-lob-stream config`, or override per run with `--bucket` and `--credentials`.

---

## LOBStreamer parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| assets | list[str] | None | Symbols for the single-exchange form; normalised per exchange. Required unless `exchanges` is given. |
| exchange | str | `"binance"` | Single-exchange form — see the exchange table above for valid values. |
| exchanges | list[dict] | None | Multi-exchange form: `[{"exchange": ..., "assets": [...]}, ...]`. Overrides `assets`/`exchange` when given. |
| output | str | `"local"` | `"local"` or `"gcs"` |
| output_dir | str | `"./lob_data"` | Base directory for local output |
| bucket | str | None | GCS bucket (required when output="gcs") |
| flush_interval | int | `300` | Seconds between buffer flushes |
| open_interest_poll_interval | int | `30` | Seconds between open-interest polls, for exchanges with no WebSocket push for it (currently only `binance_futures`; has no effect for `okx_swap`/`bybit_linear`, which get it via their existing WebSocket channels) |
| on_trade | callable | None | Optional callback per trade record |
| on_depth | callable | None | Optional callback per depth record |
| on_gap | callable | None | Optional callback per detected gap |
| on_checksum_fail | callable | None | Optional callback per checksum mismatch |
| detect_gaps | bool | `True` | See "Data integrity" above |
| resync_on_gap | bool | `True` | Auto-resnapshot on gap, where a REST endpoint is available |
| verify_checksums | bool | `False` | See "Data integrity" above |
| log_dir | str | `"./logs"` | Directory for rotating log files |
| book_ticker | bool | `False` | Also capture the native bookTicker stream (Binance, Binance Futures) — see "Schemas" |
| silence_timeout | float | `10` | Seconds without a message before the exchange is pinged; a connection that does not answer within 5 seconds is replaced. `0` = off |
| max_silence | float | None | Reconnect after this many seconds without a message even if pings are answered. Only for connections that always carry a busy asset |
| keep_raw | bool | `False` | Also store every message exactly as received — see "Schemas" |
| funding_history_poll_interval | int | `3600` | Seconds between REST polls of settled funding (binance_futures) |

---

## Known limitations

- Binance depth files collected before **2026-06-03 14:38:49 UTC** do not contain sequence ids and cannot be used for full reconstruction.
- Files written before **package version 0.9.2** may have coverage gaps in some hours, due to a filename-collision issue that has since been fixed (unique per-second filenames plus a collision guard on every write). See the [0.9.2 release notes](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/releases/tag/v0.9.2) for the full explanation, and `audit_coverage()` (see "Data integrity" above) to check your own older data.
- `okx_swap` funding records have `mark_price=None` by design — a real value requires also subscribing to OKX's separate `mark-price` channel, which isn't wired up yet.
- `binance_futures` open-interest records have `open_interest_value=None` — Binance's REST endpoint provides a contract count but not a USD value (OKX and Bybit linear both provide one, since their open-interest data already carries it).
- OKX swap's `open-interest` channel payload fields (`oi`, `oiUsd`) are assumed to mirror OKX's confirmed REST response shape, per OKX's general consistency between REST and WS field naming — the WS push itself wasn't separately confirmed against a live connection. If `oiUsd` is ever absent in practice, `open_interest_value` will just come through as `None` rather than raising, but this is one to watch on first live run.
- `binance_futures` open interest is REST-polled (default every 30s, see `open_interest_poll_interval`), not pushed over WebSocket — confirmed there is no such push stream at all on Binance Futures, not just an oversight here (even Tardis.dev, a professional data vendor, polls the identical REST endpoint themselves).
- `reconstruct()` is opt-in, not automatic — the raw depth data is captured faithfully as-is, and nothing prunes it for you unless you call `reconstruct()` (or implement the pruning step yourself; see "LOB reconstruction" above). Querying raw `depth/` files directly without reconstruction risks exactly the ghost-level problem described there.
- Auto-resync-on-gap only works for REST-snapshot exchanges (Binance, Binance Futures). OKX/Bybit-family exchanges log and record the gap but need a full reconnect to get a fresh socket-delivered snapshot. Snapshots the exchange itself pushes mid-connection (its own "reset your book" signal) are stored and re-anchor gap detection from 0.9.3 on; before 0.9.3 they were dropped.
- A genuine exchange-side gap hasn't yet been observed in live testing; the detection logic itself is validated via synthetic/mocked sequence breaks (`tests/test_integration_mocked.py`).
- Multi-exchange mode (`exchanges=`) runs each exchange as an independent task in one process/event loop. One exchange's connection trouble doesn't affect the others, but a process-level crash takes every feed down together. For full fault isolation, separate processes per exchange are still the safer choice.
- Binance's WebSocket infrastructure is mid-migration to routed `/public`/`/market`/`/private` paths; further changes there could affect the Binance and Binance Futures adapters.
- Dated/quarterly futures contracts aren't supported — only perpetuals, for the three futures-capable exchanges.
- **Kraken Futures and Coinbase's institutional perpetuals (Coinbase International Exchange) are not covered.** Both are architecturally separate platforms from the spot APIs already integrated here — different WebSocket host, different auth, different protocol entirely — rather than a different instrument category on the same API the way Binance/OKX/Bybit futures are. Coinbase's perpetuals additionally require institutional eligibility and onboarding, independent of any engineering effort. Adding either would be comparable in scope to integrating a new exchange from scratch.

---

## Coverage manifests

Before sharing or downloading a capture, list exactly what it contains:

```bash
crypto-lob-stream manifest ./lob_data
# -> ./lob_data/MANIFEST.csv          one row per file: table, exchange, asset, bytes, rows, SHA-256, first/last timestamp
# -> ./lob_data/MANIFEST_by_day.csv   one row per UTC day x table x exchange x asset
```

```python
from crypto_lob_stream import build_manifest, summarize_by_day, write_manifest
rows = build_manifest("./lob_data")
write_manifest(summarize_by_day(rows), "./by_day.json")
```

Time spans come from Parquet statistics, so building a manifest doesn't read the data itself; checksums do read each file once.

---

## Features and stress events

From 0.11.0 the package builds research-grade features from your captures: one row per minute per series, with order-book depth within 2, 5 and 10 bps, spread, imbalance, realised volatility, order-flow imbalance, trade counts and sizes over 1, 5 and 15 minutes, and quality columns (`qc_*`) saying how far each minute's book can be trusted. It also finds liquidity-stress events: minutes where 2-bp depth falls below its own past-week 1st percentile for at least 2 minutes.

```bash
pip install "crypto-lob-stream[features]"
crypto-lob-stream features --src ./data --out ./work \
    --series binance.BTCUSDT bybit.ETHUSDT okx.SOLUSDT --start 2026-12-01 --end 2026-12-13 --events
```

This writes `work/features/{series}/{YYYY-MM}.parquet`, and with `--events`, `work/events/{series}.parquet` and `work/labels/{series}.parquet`. In Python:

```python
from datetime import date
from crypto_lob_stream.export import run_export
from crypto_lob_stream.features import build_features, read_features, stress_events

run_export("./data", "./work", ["binance.BTCUSDT"], date(2026, 11, 30), date(2026, 12, 13))
build_features("./work", "./work", ["binance.BTCUSDT"], date(2026, 12, 1), date(2026, 12, 13))
feats = read_features("./work", "binance.BTCUSDT")
labels, events = stress_events(feats)
```

Export one day before your first day: rolling windows and the book warm up on it (the CLI does this for you). Books are rebuilt month by month, each month starting from the book the previous one ended with, so a re-run skips finished months. Stress events need at least 3 days of history, and 7 to match the paper's past-week line.

### Every exchange, any coin

From 0.12.0 features work for all eight feeds: `binance`, `bybit`, `okx`, `coinbase`, `kraken`, `binance_futures`, `bybit_linear` and `okx_swap`. Write symbols without separators (`coinbase.BTCUSD`, `kraken.BTCUSD`, `okx_swap.BTCUSDT`), or give an exchange name, or `all`, to build every series found in `--src`:

```bash
crypto-lob-stream features --src ./data --out ./work --series all --start 2026-12-13 --end 2026-12-15
```

The same code computes the same columns everywhere, so a column means the same thing on each exchange. What differs is handled before it:

| Exchange | What is handled |
|---|---|
| `okx_swap` | Quantities are sent in contracts and converted to coins. The contract size is checked against OKX's own open interest (sent in contracts and in USD), and a mismatch is an error. For a coin the package doesn't know, the size is measured from open interest, or given with `--contract-size okx_swap.SYMBOL=SIZE` |
| `binance_futures` | Messages are chained by previous id, allowing for the normal overlap after a REST snapshot. Rows in the trade stream with zero price and size, which are not trades, are dropped |
| `kraken` | Levels pushed out of the recorded depth are removed from the book (Kraken doesn't announce them) |
| `coinbase`, `kraken` | There are no sequence ids, so a disconnect can't be seen in the updates. It is recognised from the silence before a fresh snapshot (3+ s), or any silence of a minute or more |

Every series also has `qc_book_outage_s`, the seconds of the minute lost to such an outage. Outside the three study venues those seconds give no book numbers; the study's own columns keep MAIC's rules. Trade columns are not blanked for outages shorter than an hour, so check it before reading a zero-trade minute as calm.

**Some books are shallow.** A depth band is left empty when the recorded levels don't reach it (see `qc_book_depth_2bps_coverage`). On 13 Dec 2026, BTC depth within 2 bps could be measured in 74% of seconds on Kraken (25 levels) and in under 1% on Bybit perpetuals (50 levels, one price tick apart), and in all of them on Binance, OKX and Coinbase. Stress events use 2-bp depth, so they are not usable for `bybit_linear.BTCUSDT`. From 0.12.0 the recorder takes 100 levels on Kraken and 200 on Bybit perpetuals, which should reach 2 bps; older captures stay shallow, and the package tells which is which from each snapshot. The columns built from the best 1, 5 and 10 levels work everywhere.

**Perpetuals** also get, per minute:

| Column | Meaning |
|---|---|
| `funding_rate`, `mark_price`, `mark_dev_bps` | latest predicted funding rate and mark price, and the mark's distance from the last trade (OKX sends no mark price) |
| `oi_base`, `oi_quote`, `oi_chg_{w}s` | open interest in coins and in quote currency, and its log change over each window |
| `liq_long_quote`, `liq_short_quote`, `liq_long_n`, `liq_short_n` | value and number of long and short **positions** liquidated. The exchanges' `side` fields mean different things; this is already resolved |
| `liq_long_quote_{w}s`, `liq_short_quote_{w}s`, `liq_share_{w}s` | the same over each window, and liquidated value as a share of traded value |
| `qc_funding_age_s`, `qc_oi_age_s`, `qc_liq_known` | age of the values used (empty after an hour), and whether the feed was alive, so that zero liquidations means none happened |

Binance sends at most one liquidation per symbol per second, so its liquidation totals are a lower bound.

### More columns (0.12.0)

After MAIC's columns, every exchange gets these. `{w}` is 60, 300 and 900; "quote" is USDT or USD. `--no-extra` (or `extra=False`) leaves them out.

| Columns | Meaning |
|---|---|
| `ofi_book_l1_quote`, `_l5_`, `_l10_`; `ofi_book_l{1,5,10}_{w}s` | **Order-book** order-flow imbalance ([Cont, Kukanov & Stoikov](https://arxiv.org/abs/1011.6402)) over the best 1, 5 and 10 levels: per minute, and per window divided by the average size of those levels |
| `bid_added_quote`, `bid_removed_quote`, `ask_added_quote`, `ask_removed_quote` | size added to and removed from the best 10 levels. Removed means cancelled **or** traded; the feeds don't say which |
| `imb_l{1,5,10}_{mean,last}`, `microprice_dev_bps_{mean,last}` | bid/ask size imbalance, and the size-weighted price against the mid |
| `{bid,ask}_depth_{2,5,10}bps_{mean,min}` | each side of `book_depth_*` |
| `slip_{buy,sell}_{10,100,500}k_bps_{mean,max}` | cost against the mid of a market order of 10k, 100k or 500k. Empty when the recorded book wasn't deep enough (`qc_slip_{n}k_coverage`), which is common for 500k on Bybit spot (50 levels) and on captures from before 0.12.0 of Kraken (25) and Bybit perpetuals (50) |
| `eff_spread_bps`, `eff_spread_bps_{w}s` | what traders paid: twice the distance of each trade from the mid just before it, weighted by value |
| `mid_open`, `mid_high`, `mid_low`, `mid_ret_{w}s` | mid price within the minute, and its log change |
| `jump_share_{300,900}s` | share of price variance that came in jumps (bipower variation on 10-second returns) |
| `trade_gap_cv_{w}s` | burstiness of trading: about 1 when trades arrive at random, higher in bursts |

**Two different OFIs.** MAIC's `OFI_{w}s` is the imbalance of *trades*. `ofi_book_*` is the imbalance of changes in the *order book*, which is what most papers call OFI.

Exchanges send book updates in batches (Binance every 100 ms), so changes that cancel out within a batch can't be seen. Compare `added`, `removed` and `ofi_book_*` across exchanges with that in mind.

The same batching affects `eff_spread_bps`. The mid "just before" a trade can be up to a batch old, so when the quoted spread is a single tick (BTC), most of this column is the price move since the last book update and it comes out far above `book_spread_bps_*` (0.25 against 0.002 bps on Binance BTC on 13 Dec 2026). Read it as how far trades ran from the last known mid, not as a fee-like cost.

Sums over a minute are empty when the book was valid for under 90% of it.

**Checked on real data:** BTC on all eight feeds, 13 Dec 2026. Books were valid and never crossed, the median mid was within 0.011 bps of the last trade, minute returns correlated 0.98 to 0.99 with Binance spot, and OKX's contract size matched its open interest.

`tools/check_all_venues.py` builds every series in a real capture and reports whether each book, price and open-interest figure holds up.

**Where the code comes from.** This is the feature pipeline of the MAIC liquidity-stress study ([github.com/Goodie-Goody/maic](https://github.com/Goodie-Goody/maic)), copied unchanged into `crypto_lob_stream/features/_maic` with only its import paths rewritten. A test (`tests/test_features_golden.py`) checks that the package's features equal, column for column, those MAIC itself builds from the same capture. On 8–13 Dec 2026, features built from our own capture matched those built from an independent archive (CryptoHFTData) for nine series: 2-bp depth rank correlation 0.999, median difference 0, and every stress event matched within two minutes. Trade counts agreed (rank correlation ≥ 0.99) except on OKX ETH and SOL, where OKX's merged fills (see `fill_count`) lower the count.

### Exporting only

`crypto-lob-stream export` (needs `[export]`) stops after the first step: hourly order-book and trade files in the raw layout MAIC and CryptoHFTData use, `DEST/raw/{binance_spot|bybit_spot|okx_spot}/{orderbook|trades}/{SYMBOL}/{YYYY-MM-DD}/{HH}.parquet`; the other exchanges use their own name as the folder, and perpetuals add daily `funding/`, `open_interest/` and `liquidations/` files. It reads flush files (`YYYY-MM-DD-HHMMSS.parquet`) and compacted daily files (`YYYY-MM-DD.parquet`, as in the Hugging Face dataset). Event times are the exchange's own (`exchange_ts`); rows keep receive order, with snapshots first on a tie.

## What changed in 0.12.2

- **Shorter outages.** After a dropped connection the recorder now reconnects at once (it used to wait 5 seconds every time); only repeated failures wait longer, 1, 2, 4 ... up to 60 seconds.
- **Dead connections are noticed in seconds.** After 10 seconds without a message the exchange is pinged; no answer within 5 seconds means the connection is dead, and it is replaced. This could take over 3 minutes before. A quiet market answers the ping and is left alone. See `silence_timeout` and `max_silence`.

## What changed in 0.12.1

- **Fixed: `export` and `features` could skip up to a second of data at the top of an hour** when reading the recorder's own files. File names are cut to the second, and a file named exactly on the hour was left out of the hour it ends in. The missing updates were noticed, so the book was marked not valid for the next 10 minutes: features built from such files are correct but have more empty minutes than they should. Captured data is not affected, nor are features built from daily files (such as the Hugging Face dataset's).

## What changed in 0.12.0

- **Fixed: Bybit linear funding.** Bybit sends only the ticker fields that changed, but a funding row was written only when the mark price, rate and next funding time came in one message, which left about six rows a day. The last known values are now kept, giving a row at every change of rate and up to one a second as the mark price moves. Funding captured with earlier versions stays sparse.
- **Deeper books.** Bybit linear: 200 levels per side, sent every 100 ms (was 50 every 20 ms). Kraken: 100 levels (was 25). Both were too shallow to measure BTC depth within 2 bps reliably.
- **Features for every exchange and any coin**: Coinbase, Kraken and the Binance, Bybit and OKX perpetuals join spot Binance, Bybit and OKX. `--series` also accepts an exchange name or `all`.
- **Funding, open-interest and liquidation columns** for perpetuals.
- **`export`** covers the same exchanges.
- **Fixed:** `features --out` and `manifest --out` were refused on Python 3.10 and 3.11. Options of the main command can no longer be shortened (write `--output-dir` in full).
- **Order-book OFI, depth per side, trading cost, effective spread and more** on every exchange (see above). MAIC's own columns are unchanged and still come first.

## What changed in 0.11.0

- **Features and stress events** (`[features]`): `crypto-lob-stream features` and `crypto_lob_stream.features`, the MAIC study's pipeline, tested equal to MAIC's own output (see above).
- **`export` command**: captures to MAIC's hourly raw layout.
- **Bybit subscriptions in batches of 10 topics.** Bybit spot ignores a subscribe request with more than 10 topics, so more than five coins on one connection got no data. Requests are now split, so any number of coins can share a connection.
- **OKX fill counts.** New nullable `fill_count` column in `trades`, so trade counts on OKX can be made exact.
- **uvloop** (opt-in, `[fast]`): used automatically when installed.

Older files without `fill_count` still merge (`compact()` fills it with null).

## What changed in 0.10.0

- **Native `bookTicker`** (opt-in) for Binance and Binance Futures.
- **Full liquidation fields** for Binance Futures: order type, time in force, status (`X`), average price (`ap`), last and cumulative filled quantity (`l`, `z`).
- **Funding settlements**: the settled rate, time and mark, polled from Binance Futures' REST history.
- **Connection log**: every WebSocket connect and disconnect, with the reason, in a `connections` table.
- **Raw message capture** (opt-in): every message exactly as received, with receive time and order.
- **Coverage manifests**: `crypto-lob-stream manifest DIR` writes per-file rows, sizes, SHA-256 checksums and time spans, plus a per-day summary.

New tables are additive and the new liquidation columns are nullable, so existing readers and older files keep working (`compact()` fills missing columns with null).

## What changed in 0.9.3

- **Mid-connection snapshots are kept.** Bybit and OKX can push a fresh snapshot on an open connection, meaning "reset your book". Earlier versions stored only the first snapshot per connection and dropped later ones, so later deltas could be replayed onto a stale book. They are now stored in `snapshots/` and re-anchor gap detection.
- **Counter resets are recorded.** An update id that goes backwards with no new snapshot is written to `gaps/` with a negative `gap_size`, instead of passing silently.
- **Exact chaining for OKX and Binance Futures.** These exchanges link messages by "previous id equals last id" (`prevSeqId`/`seqId`, `pu`/`u`), not "+1"; a gap of exactly one message is now caught.
- **Stable Bybit trade ids.** UUID trade ids were hashed with Python's per-process-salted `hash()`, so the same trade got a different id after every restart; they now use a stable hash. Contributed by Uchenna Ejike.
- **Writes off the event loop.** Periodic Parquet/GCS writes now run in a worker thread, so a slow write no longer pauses the WebSocket readers.

---

## Citing

If you use this package in research, please cite it; see `CITATION.cff` (GitHub shows a "Cite this repository" button for it).

---

## Hugging Face dataset

Order book, trade, and (for perpetual futures venues) funding, liquidation, and open-interest data across all eight supported exchanges are recorded with this package and published freely every day on Hugging Face, [`Goooddy/crypto-lob-stream`](https://huggingface.co/datasets/Goooddy/crypto-lob-stream) (DOI [10.57967/hf/12530](https://doi.org/10.57967/hf/12530)), with a daily data-quality report, checksums and a data dictionary. See the dataset card for current coverage and known limitations.

---

## Roadmap

- OKX mark price for `okx_swap` funding records
- Live confirmation of OKX swap's `open-interest` WS push field names (currently assumed from REST, see "Known limitations")
- Auto-resync-on-gap for socket-snapshot exchanges (OKX, Bybit) without requiring a full reconnect
- Dated/quarterly futures contracts
- Additional spot venues
- AWS S3 output target
- FX and equity venues, where data licensing permits (note: unlike crypto, full depth-of-book equity data is generally licensed and cannot be freely redistributed, so coverage there will be limited)

---

## Contributing

Issues and pull requests are welcome. Adding a new exchange means implementing one adapter class against the `Exchange` interface in `exchanges.py`; please include tests. The existing adapters are worked examples.

---

## License

MIT