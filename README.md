# crypto-lob-stream

[![PyPI](https://img.shields.io/pypi/v/crypto-lob-stream)](https://pypi.org/project/crypto-lob-stream/)
[![Python](https://img.shields.io/pypi/pyversions/crypto-lob-stream)](https://pypi.org/project/crypto-lob-stream/)
[![Downloads](https://static.pepy.tech/badge/crypto-lob-stream)](https://pepy.tech/projects/crypto-lob-stream)
[![Downloads per month](https://img.shields.io/pypi/dm/crypto-lob-stream)](https://pypistats.org/packages/crypto-lob-stream)
[![Tests](https://github.com/Goodie-Goody/crypto-lob-stream/actions/workflows/test.yml/badge.svg)](https://github.com/Goodie-Goody/crypto-lob-stream/actions/workflows/test.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Goodie-Goody/crypto-lob-stream/badge)](https://scorecard.dev/viewer/?uri=github.com/Goodie-Goody/crypto-lob-stream)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/18441/badge)](https://www.bestpractices.dev/projects/18441)
[![License: MIT](https://img.shields.io/pypi/l/crypto-lob-stream)](LICENSE)
[![Dataset on Hugging Face](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fhuggingface.co%2Fapi%2Fdatasets%2FGoooddy%2Fcrypto-lob-stream&query=%24.downloads&label=dataset%20downloads%20%2830%20days%29&logo=huggingface&color=yellow)](https://huggingface.co/datasets/Goooddy/crypto-lob-stream)
[![GitHub stars](https://img.shields.io/github/stars/Goodie-Goody/crypto-lob-stream?style=flat)](https://github.com/Goodie-Goody/crypto-lob-stream)

Record the order books, trades and futures data of major crypto exchanges to Parquet, then turn them into research-ready features. One command, no API keys, eight feeds.

- **Record:** every order-book update and trade from Binance, Bybit, OKX, Coinbase and Kraken, plus funding, open interest and liquidations from three perpetual-futures markets.
- **Trust:** missed updates are detected and written down wherever the exchange numbers them, dropped connections are replaced in seconds, and every row keeps both your clock and the exchange's.
- **Analyse:** rebuild the book at any moment, or build over 140 columns of one-minute features: depth, spread, trading cost, order-flow imbalance, volatility and liquidity stress.

**Just want the data?** Recordings made with this package are published free every day on Hugging Face: [raw order books and trades](https://huggingface.co/datasets/Goooddy/crypto-lob-stream) and [ready-made features](https://huggingface.co/datasets/Goooddy/crypto-lob-stream-features).

## Install

```bash
pip install crypto-lob-stream
```

Requires Python 3.10+. Extras: `"crypto-lob-stream[features]"` for features and stress events, `[export]` for the export command, `[hub]` to download the published dataset, `[gcs]` for Google Cloud Storage, `[fast]` for a faster event loop on Linux and macOS.

On Windows, if `crypto-lob-stream` isn't found, use `python -m crypto_lob_stream.cli` instead.

## Quickstart

```bash
crypto-lob-stream --assets BTCUSDT,ETHUSDT --exchange binance --output-dir ./lob_data
```

Or in Python:

```python
from crypto_lob_stream import LOBStreamer

LOBStreamer(assets=["BTCUSDT", "ETHUSDT"], exchange="binance", output_dir="./lob_data").run()
```

Files start landing within a few minutes. Press Ctrl+C to stop cleanly.

**Several exchanges at once**, each with its own connection, so trouble on one doesn't touch the others:

```bash
crypto-lob-stream --exchanges "binance:BTCUSDT,ETHUSDT;kraken:BTC/USD;binance_futures:BTCUSDT" --output-dir ./lob_data
```

```python
LOBStreamer(
    exchanges=[
        {"exchange": "binance", "assets": ["BTCUSDT", "ETHUSDT"]},
        {"exchange": "kraken", "assets": ["BTC/USD"]},
        {"exchange": "binance_futures", "assets": ["BTCUSDT"]},
    ],
    output_dir="./lob_data",
).run()
```

You can also [run your own code on every trade, update or gap](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/PARAMETERS.md#real-time-callbacks) as it arrives. Only `assets` and `exchange` are needed to start; here is [every parameter and its default](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/PARAMETERS.md).

## Supported exchanges & features

| Exchange | `exchange=` | Type | Symbol | Book depth recorded | Missed updates detected by |
|---|---|---|---|---|---|
| Binance | `binance` | Spot | `BTCUSDT` | every change | sequence ids |
| Binance USDⓢ-M Futures | `binance_futures` | Perpetual | `BTCUSDT` | every change | sequence ids |
| Bybit | `bybit` | Spot | `BTCUSDT` | 50 levels | sequence ids |
| Bybit linear | `bybit_linear` | Perpetual | `BTCUSDT` | 200 levels | sequence ids |
| OKX | `okx` | Spot | `BTC-USDT` | 400 levels | sequence ids |
| OKX swap | `okx_swap` | Perpetual | `BTC-USDT` | 400 levels | sequence ids |
| Coinbase | `coinbase` | Spot | `BTC-USD` | full book | no sequence ids sent |
| Kraken | `kraken` | Spot | `BTC/USD` | 100 levels | checksum (opt-in) |

`BTCUSDT`, `BTC-USDT` and `BTC/USDT` all work; each is turned into the exchange's own format.

## What you get

```
lob_data/{table}/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet
```

| Table | One row is |
|---|---|
| `trades` | a trade |
| `depth` | a changed price level in the order book |
| `snapshots` | a price level of a full order book |
| `gaps` | a break in the message sequence |
| `connections` | a connect or disconnect |
| `maintenance` | opt-in: maintenance announced by Kraken or OKX |
| `funding`, `funding_settlements` | a predicted funding rate; a settled one (Binance futures) |
| `open_interest`, `liquidations` | an open-interest reading; a forced liquidation (futures) |
| `checksums` | a checksum mismatch (Kraken) |
| `book_ticker`, `raw` | opt-in: best bid and offer (Binance); every message as received |

`timestamp_ms` is always your receive time, so it is safe to sort and join on. `exchange_ts` is the exchange's own time, and stays empty when the exchange sent none. Here is [every column explained](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/SCHEMAS.md), and how to [merge the small files, list what you have, or copy files to the cloud](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/FILES.md).

## Using the published data

Months of recordings are free on Hugging Face ([Goooddy/crypto-lob-stream](https://huggingface.co/datasets/Goooddy/crypto-lob-stream), CC BY-NC-SA 4.0). Download days of one series, checked against the published checksums, into a folder every command here can read:

```python
from crypto_lob_stream import download, load, reconstruct

root = download("binance", "BTCUSDT", "2026-12-01", "2026-12-03", dest="./dec1-3")   # depth, snapshots, trades
book = reconstruct(root, "binance", "BTCUSDT")
trades = load("trades", "kraken", "BTC/USD", "2026-12-01")          # a pyarrow Table
```

Or `crypto-lob-stream download --exchange binance --asset BTCUSDT --start 2026-12-01 --end 2026-12-03 --out ./dec1-3`. Use a folder of its own for each piece of work: `reconstruct` and the other tools read everything in the folder they are given. Needs `pip install "crypto-lob-stream[hub]"`; no Hugging Face account or token is needed, and its warning about unauthenticated requests can be ignored.

The recorder takes a snapshot only when it connects, so a day on its own may have none before the time you want: download the day before too. To check books on downloaded days, add the checkpoints: `--tables depth,snapshots,checkpoints`.

## Features and stress events

```bash
crypto-lob-stream features --src ./lob_data --out ./work \
    --series binance.BTCUSDT kraken.BTCUSD --start 2026-12-13 --end 2026-12-15
```

One row per minute, with the same columns on every exchange and for any coin, and a quality flag for every minute. Perpetuals add funding, open interest and liquidations, and `--events` labels liquidity-stress events. Here is [how to use it, and every column](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/FEATURES.md).

## LOB reconstruction

With `checkpoint_interval` set, `crypto-lob-stream check-books` rebuilds the book at every checkpoint and compares the two, so you can see where a recording can be trusted.

```python
from crypto_lob_stream import reconstruct

book = reconstruct("./lob_data", exchange="kraken", asset="BTC/USD")
bids, asks = book.top(n=10)   # best 10 levels per side
```

Don't replay `depth` by hand without reading about [ghost levels](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/ORDER_BOOKS.md#the-ghost-level-problem) first. Exchanges don't announce levels that drift out of range, so a simple replay slowly fills with orders that no longer exist. `reconstruct()` removes them.

## Data integrity

Gap detection is on by default, and Kraken's checksums can be verified with `verify_checksums=True`. `audit_coverage()` checks files you already have. Here is [how each check works](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/DATA_QUALITY.md).

## Known limitations

- After a gap, Binance books are repaired at once. Bybit and OKX books have to wait for the exchange's next snapshot or a reconnect.
- Coinbase and Kraken send no sequence ids, so a lost message can't be seen in the updates themselves.
- OKX funding has no mark price, and Binance open interest has no USD value.
- Only perpetual futures are covered, not dated ones.

The [full list, notes for files from old versions, and the roadmap](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/LIMITATIONS.md) are in the docs. Every release is in the [changelog](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/CHANGELOG.md).

## Why this exists

High-quality, granular limit order book data is one of the biggest barriers to entry in high-frequency and microstructure research. For most markets the full depth-of-book feed is behind a paywall, licensed, time-limited, or never released publicly at all, which puts serious order-book research out of reach for many independent researchers, students, and small teams that cannot afford the resources required to surmount these challenges.

I experienced it as well, which is where the motivation to build this came from.

The focus on crypto is due to its unique exception compared to other asset classes: the major crypto exchanges publish full L2 order book and trade data over free, public WebSocket feeds. This package puts a single, consistent interface in front of several of them, so anyone can collect continuous, fully reconstructable order book data with one command (or several, concurrently, in one process) and store it in an open format. The goal is simple: lower the data barrier for high-frequency and market-microstructure research, at least in the one asset class where the raw feeds are genuinely open.

As a contribution back to the community, the order book, trade, and futures data recorded with this package across all supported exchanges are published freely every day on [Hugging Face](https://huggingface.co/datasets/Goooddy/crypto-lob-stream).

## Citing

If you use this package in research, please cite it: GitHub's "Cite this repository" button uses [`CITATION.cff`](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/CITATION.cff). The raw dataset has its own DOI, [10.57967/hf/12530](https://doi.org/10.57967/hf/12530).

## Contributing

Issues and pull requests are welcome. Adding an exchange means writing one adapter class against the `Exchange` interface in `exchanges.py`, with tests; the existing adapters are worked examples.

See [CONTRIBUTING.md](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/CONTRIBUTING.md) for how to report a bug, make a change, and what a change needs.

## License

MIT
