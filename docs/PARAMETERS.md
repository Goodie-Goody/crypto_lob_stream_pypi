# LOBStreamer parameters

[Back to the README](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#readme)

| Parameter | Type | Default | Description |
|---|---|---|---|
| assets | list[str] | None | Symbols for the single-exchange form; normalised per exchange. Required unless `exchanges` is given. |
| exchange | str | `"binance"` | Single-exchange form — see [Supported exchanges](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#supported-exchanges--features) for valid values. |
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
| detect_gaps | bool | `True` | See [Data integrity](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#data-integrity) |
| resync_on_gap | bool | `True` | Auto-resnapshot on gap, where a REST endpoint is available |
| verify_checksums | bool | `False` | See [Data integrity](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#data-integrity) |
| log_dir | str | `"./logs"` | Directory for rotating log files |
| book_ticker | bool | `False` | Also capture the native bookTicker stream (Binance, Binance Futures) — see "Schemas" |
| silence_timeout | float | `10` | Seconds without a message before the exchange is pinged; a connection that does not answer within 5 seconds is replaced. `0` = off |
| max_silence | float | None | Reconnect after this many seconds without a message even if pings are answered. Only for connections that always carry a busy asset |
| keep_raw | bool | `False` | Also store every message exactly as received — see "Schemas" |
| funding_history_poll_interval | int | `3600` | Seconds between REST polls of settled funding (binance_futures) |
