# Data quality checks

[Back to the README](https://github.com/Goodie-Goody/crypto-lob-stream#readme)

Two independent checks run while data is captured, and a third can be run on files already on disk.

## Gap detection

On by default (`detect_gaps=True`) for exchanges with real sequence numbers (see the [table of exchanges](https://github.com/Goodie-Goody/crypto-lob-stream#supported-exchanges--features)). After every depth message, the new message's `first_update_id` is checked against the previous message's `last_update_id`; a mismatch means updates were missed and is logged plus written to a `gaps/` table (also checked at the very first live message after a connection, against the snapshot's own update id). Not meaningful for Coinbase/Kraken, which lack a real per-message sequence number — skipped automatically there rather than producing meaningless rows.

When updates were missed and `resync_on_gap=True` (default), a fresh snapshot is requested automatically wherever a REST endpoint exists (Binance, Binance Futures). The request can fail, so check that a later snapshot is there. A negative `gap_size` means the exchange's counter went backwards; that is recorded, but no snapshot is requested. For socket-snapshot exchanges (OKX, Bybit family) there's no independent way to re-fetch just a snapshot without a full reconnect, so today this case logs and records the gap; the next automatic reconnect re-establishes a clean snapshot.

## Checksum verification (Kraken)

Off by default (`verify_checksums=True` to enable). For Kraken, a live top-of-book mirror is maintained per asset and verified against the CRC32 checksum Kraken sends on every `book` message. This is a correctness check on the book reconstruction logic itself, independent of and complementary to gap detection. Mismatches are logged and written to a `checksums/` table.

```python
from crypto_lob_stream import LOBStreamer

streamer = LOBStreamer(
    assets=["BTC/USD"],
    exchange="kraken",
    verify_checksums=True,
    on_checksum_fail=lambda r: print(f"mismatch: {r}"),
)
streamer.run()
```

## Auditing files for thin coverage

`audit_coverage()` reads Parquet files already on disk and flags those whose data covers much less time than it should. That is the mark left by, for example, two writes landing on the same file name (fixed in 0.9.2; [full story](https://github.com/Goodie-Goody/crypto-lob-stream/releases/tag/v0.9.2)). Use it once on older data, or now and then on new data.

```python
from crypto_lob_stream import audit_coverage, summarize

# One (table, exchange, asset) folder, or a whole tree
results = audit_coverage("./lob_data/trades/binance/BTCUSDT", window_seconds=300)
print(summarize(results))
```

Use it on tables that fill all the time, such as `trades` and `depth`. Tables with a row only when something happens (`gaps`, `connections`, `maintenance`) always look suspicious to it.

`window_seconds` is the time a healthy file should cover. The wrong value flags good files:

| Files | `window_seconds` |
|---|---|
| As recorded, from 0.9.2 on | your `flush_interval` (300 unless you changed it) |
| After `compact()` or `compact_tree()` | the granularity: 86400 for `"day"`, and so on |
| Named by the hour, from before 0.9.2 | 3600 (the function's default) |

A flag is a reason to look, not proof of lost data: the check compares the first and last row of each file, so a quiet market can be flagged too.

Leave `snapshots/` out. A snapshot is taken once per connection, so a healthy one always looks thin.

## Compared with a second recording

The published dataset is also checked against independent recordings of the same markets. BTC, ETH and SOL spot on Binance, Bybit and OKX were compared for six days in December 2026 ([method and results](https://github.com/Goodie-Goody/maic/tree/v2/docs/results/source_check)). The rules for the perpetuals, Coinbase and Kraken were fixed before any of their data was downloaded: [second recording: pass rules](SECOND_RECORDING.md).
