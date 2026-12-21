# Files on disk

[Back to the README](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#readme)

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
  maintenance/{exchange}/ALL/YYYY-MM-DD-HHMMSS.parquet         # only with maintenance_interval
  book_ticker/{exchange}/{asset}/YYYY-MM-DD-HHMMSS.parquet     # only with book_ticker=True
  raw/{exchange}/ALL/YYYY-MM-DD-HHMMSS.parquet                 # only with keep_raw=True
```

All files are Snappy-compressed Parquet, flushed every 5 minutes by default (configurable with `--flush-interval`). Output is always partitioned by exchange first, then asset, so running multiple exchanges never collides, even for the same symbol on two different exchanges.

## Compacting small files

By default, every `flush_interval` (5 minutes) produces a new small Parquet file. Over months of continuous capture that becomes tens of thousands of tiny files per exchange/asset — slow to query and slow to even list, especially in cloud storage where each file open carries real latency. This is pure file consolidation: it doesn't touch a single row of data, and is worth doing whether or not you ever reconstruct anything.

```python
from crypto_lob_stream import compact, compact_tree

# One (prefix, exchange, asset) leaf at a time:
compact("lob_data/depth/binance/BTCUSDT",
        "lob_data_compacted/depth/binance/BTCUSDT",
        granularity="month")

# Or the whole output_dir at once:
compact_tree("lob_data", "lob_data_compacted", granularity="month")
```

`granularity` is `"day"`, `"week"`, `"month"`, or `"year"` — pick whatever matches how you'll actually query the data later. Pass `delete_source=True` once you trust the result, to remove the small originals after merging; it defaults to `False` so the first run is non-destructive. Running it again is safe: each output file records which flush files it holds, so nothing is added twice, and new files are put in time order. `compact()`/`compact_tree()` tolerate a bucket spanning a schema change (e.g. a field added in a newer package version) by filling the missing column with `null` in the older rows, rather than raising.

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

## Copying files to the cloud

Record to local disk, and copy the folder up on a timer. The recording then never waits for an upload, and if one fails, the next run copies what is missing. For example, every 10 minutes with cron (`crontab -e`):

```bash
# Google Cloud
*/10 * * * * gcloud storage rsync --recursive --exclude=".*[.](tmp|lock)$" /home/me/lob_data gs://my-bucket/recorder-1
# or Amazon S3
*/10 * * * * aws s3 sync --exclude "*.tmp" --exclude "*.lock" /home/me/lob_data s3://my-bucket/recorder-1
```

- **Give each recorder its own folder in the bucket** (`recorder-1`, `recorder-2`). Two recorders can use the same file names, and one copy would replace the other.
- From 0.14.0 a file gets its `.parquet` name only once it is complete, so a half-written one is never copied. With an older version, copy only files that are a few minutes old.
- **Before you delete local files**, check that the copy has the same size or checksum, not only that it is there.

## Streaming to Google Cloud Storage

**This will be removed in 1.0.** Use the way above instead: direct upload has [known problems after a failed upload](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/issues/35). If you need it, please say so there.

```bash
pip install crypto-lob-stream[gcs]
crypto-lob-stream setup   # one-time wizard, saves bucket + service-account key path
crypto-lob-stream --assets BTCUSDT --exchange binance --output gcs
```

Config is saved to `~/.crypto_lob_stream/config.json`, so credentials apply automatically on later runs. Check it with `crypto-lob-stream config`, or override per run with `--bucket` and `--credentials`.
