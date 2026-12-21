# LOBStreamer parameters

[Back to the README](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#readme)

| Parameter | Type | Default | Description |
|---|---|---|---|
| assets | list[str] | None | Symbols for the single-exchange form; normalised per exchange. Required unless `exchanges` is given. |
| exchange | str | `"binance"` | Single-exchange form — see [Supported exchanges](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#supported-exchanges--features) for valid values. |
| exchanges | list[dict] | None | Multi-exchange form: `[{"exchange": ..., "assets": [...]}, ...]`. Overrides `assets`/`exchange` when given. |
| output | str | `"local"` | `"local"`, or `"gcs"` (to be removed in 1.0, see [copying files to the cloud](FILES.md#copying-files-to-the-cloud)) |
| output_dir | str | `"./lob_data"` | Base directory for local output |
| bucket | str | None | GCS bucket (required when output="gcs") |
| flush_interval | int | `300` | Seconds between buffer flushes |
| open_interest_poll_interval | int | `30` | Seconds between open-interest polls, for exchanges with no WebSocket push for it (currently only `binance_futures`; has no effect for `okx_swap`/`bybit_linear`, which get it via their existing WebSocket channels) |
| on_trade | callable | None | Optional callback per trade record |
| on_depth | callable | None | Optional callback per depth record |
| on_gap | callable | None | Optional callback per detected gap |
| on_checksum_fail | callable | None | Optional callback per checksum mismatch |
| detect_gaps | bool | `True` | See [Data integrity](DATA_QUALITY.md) |
| resync_on_gap | bool | `True` | Auto-resnapshot on gap, where a REST endpoint is available |
| verify_checksums | bool | `False` | See [Data integrity](DATA_QUALITY.md) |
| log_dir | str | `"./logs"` | Directory for rotating log files |
| book_ticker | bool | `False` | Also capture the native bookTicker stream (Binance, Binance Futures) — see [Output tables](SCHEMAS.md) |
| silence_timeout | float | `10` | Seconds without a message before the exchange is pinged; a connection that does not answer within 5 seconds is replaced. `0` = off |
| checkpoint_interval | int | `0` | Also save each full order book every this many seconds (`3600` = every hour) to a `checkpoints` table. `0` = off |
| maintenance_interval | int | `0` | Every this many seconds (`900` = 15 minutes), save the maintenance announced by Kraken and OKX to a `maintenance` table. `0` = off |
| max_buffer_rows | int | None | If writes keep failing (e.g. a full disk), drop a table's oldest buffered rows past this many, logging an error, instead of growing until the process runs out of memory. None keeps everything (from 0.14.1) |
| max_silence | float | None | Reconnect after this many seconds without a message even if pings are answered. Only for connections that always carry a busy asset |
| keep_raw | bool | `False` | Also store every message exactly as received — see [Output tables](SCHEMAS.md) |
| funding_history_poll_interval | int | `3600` | Seconds between REST polls of settled funding (binance_futures) |

## Real-time callbacks

Hook into every trade, depth, gap, or checksum-failure event as it arrives, for live monitoring or piping into your own sink:

```python
from crypto_lob_stream import LOBStreamer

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
