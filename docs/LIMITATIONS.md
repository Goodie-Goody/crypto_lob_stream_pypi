# Known limitations and roadmap

[Back to the README](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#readme)

## Limitations

- Binance depth files collected before **2026-06-03 14:38:49 UTC** do not contain sequence ids and cannot be used for full reconstruction.
- Files written before **package version 0.9.2** may have coverage gaps in some hours, due to a filename-collision issue that has since been fixed (unique per-second filenames plus a collision guard on every write). See the [0.9.2 release notes](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/releases/tag/v0.9.2) for the full explanation, and `audit_coverage()` (see [Data quality](DATA_QUALITY.md#auditing-files-for-thin-coverage)) to check your own older data.
- `okx_swap` funding records have `mark_price=None` by design — a real value requires also subscribing to OKX's separate `mark-price` channel, which isn't wired up yet.
- `binance_futures` open-interest records have `open_interest_value=None` — Binance's REST endpoint provides a contract count but not a USD value (OKX and Bybit linear both provide one, since their open-interest data already carries it).
- `binance_futures` open interest is REST-polled (default every 30s, see `open_interest_poll_interval`), not pushed over WebSocket — confirmed there is no such push stream at all on Binance Futures, not just an oversight here (even Tardis.dev, a professional data vendor, polls the identical REST endpoint themselves).
- `reconstruct()` is opt-in, not automatic — the raw depth data is captured faithfully as-is, and nothing prunes it for you unless you call `reconstruct()` (or implement the pruning step yourself; see [Rebuilding the order book](ORDER_BOOKS.md)). Querying raw `depth/` files directly without reconstruction risks exactly the ghost-level problem described there.
- Auto-resync-on-gap only works for REST-snapshot exchanges (Binance, Binance Futures). OKX/Bybit-family exchanges log and record the gap but need a full reconnect to get a fresh socket-delivered snapshot. Snapshots the exchange itself pushes mid-connection (its own "reset your book" signal) are stored and re-anchor gap detection from 0.9.3 on; before 0.9.3 they were dropped.
- Multi-exchange mode (`exchanges=`) runs each exchange as an independent task in one process/event loop. One exchange's connection trouble doesn't affect the others, but a process-level crash takes every feed down together. For full fault isolation, separate processes per exchange are still the safer choice.
- Binance's WebSocket infrastructure is mid-migration to routed `/public`/`/market`/`/private` paths; further changes there could affect the Binance and Binance Futures adapters.
- Dated/quarterly futures contracts aren't supported — only perpetuals, for the three futures-capable exchanges.
- **Kraken Futures and Coinbase's institutional perpetuals (Coinbase International Exchange) are not covered.** Both are architecturally separate platforms from the spot APIs already integrated here — different WebSocket host, different auth, different protocol entirely — rather than a different instrument category on the same API the way Binance/OKX/Bybit futures are. Coinbase's perpetuals additionally require institutional eligibility and onboarding, independent of any engineering effort. Adding either would be comparable in scope to integrating a new exchange from scratch.

## If you have files from an old version

- **Before 0.7.0:** every Parquet table now carries an explicit `exchange` column, and paths are nested one level deeper (`{prefix}/{exchange}/{asset}/...` instead of `{prefix}/{asset}/...`). Existing data will sit alongside the new layout rather than merge into it — move it under an `{exchange}/` subfolder manually if you want one unified tree.
- **Before 0.9.2:** filenames changed from hour precision (`YYYY-MM-DD-HH.parquet`) to full second precision (`YYYY-MM-DD-HHMMSS.parquet`) for every table except `snapshots` (which already used second precision). This fixes a real issue where multiple flushes within the same hour could silently overwrite one another — see the [0.9.2 release notes](https://github.com/Goodie-Goody/crypto_lob_stream_pypi/releases/tag/v0.9.2) for the full explanation. Existing pre-0.9.2 files aren't renamed automatically; new files simply use the corrected format going forward.
- **Before 0.9.0:** `timestamp_ms` semantics changed. Previously it was inconsistent — some record types on some exchanges (e.g. Binance trades) carried the exchange's own timestamp, others carried local receive time, with no way to tell which from the data alone. From 0.9.0 forward it's always local receive time, and `exchange_ts` is new. Data captured before this version may have `timestamp_ms` values that are actually exchange time for some exchange/record-type combinations — treat pre-0.9.0 `timestamp_ms` values with that in mind if precise local-vs-exchange timing matters for your analysis.

## Roadmap

- OKX mark price for `okx_swap` funding records
- Auto-resync-on-gap for socket-snapshot exchanges (OKX, Bybit) without requiring a full reconnect
- Dated/quarterly futures contracts
- Additional spot venues
- AWS S3 output target
- FX and equity venues, where data licensing permits (note: unlike crypto, full depth-of-book equity data is generally licensed and cannot be freely redistributed, so coverage there will be limited)
