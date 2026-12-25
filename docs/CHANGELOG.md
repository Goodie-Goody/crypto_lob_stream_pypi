# What changed in each version

[Back to the README](https://github.com/Goodie-Goody/crypto-lob-stream#readme)

## Unreleased

- **Docs:** the pass rules for comparing the perpetuals, Coinbase and Kraken with a second recording ([SECOND_RECORDING.md](SECOND_RECORDING.md)), fixed before any data is downloaded, with two levels for each rule and every measured value published.
- **Python 3.11 or newer.** Python 3.10 reached its end of life in October 2026, and the fixed versions of some dependencies no longer support it. The package is now tested on every Python it supports, 3.11 to 3.15, where before it was tested on 3.10 and 3.12 only.
- **CI:** the locked test dependencies were remade for the new Pythons: filelock 4.7.0, with the security fix that needs Python 3.11, numpy 2.5.5 and pyarrow 27.0.0, which have wheels for 3.14 and 3.15. Python 3.11 has a lock of its own, since numpy 2.5 no longer installs there.

## 0.15.0 (25 December 2026)

- **New: `download()`, `load()` and `crypto-lob-stream download`** fetch days of the published dataset ([Goooddy/crypto-lob-stream](https://huggingface.co/datasets/Goooddy/crypto-lob-stream)) into a folder laid out like the recorder's own, so `reconstruct`, `export`, `features` and `manifest` work on it as they are. Every file is checked against the SHA-256 in that day's manifest, and a file already there with the right checksum isn't downloaded again. A file already there that differs (your own recording, say) is never replaced unless you ask (`overwrite=True`, `--overwrite`). Each call stages its files in a folder of its own, so two downloads into one folder don't disturb each other. `load()` returns one table over a range of days as a pyarrow Table, reading only files checked against the manifest. Assets may be written either way (`BTCUSDT` becomes `BTC-USDT` on OKX, `BTC/USD` on Kraken), exchange names may be in capitals, names that could reach outside the folder are refused, and a time with a time zone counts as its UTC day. `clear_cache()` deletes only the files `download()` placed, and only while each is still the file it placed (a small checksum file for each is kept under `.lob-downloads`, written before the file is placed). It never touches your own recordings in the same table folders or anything reached through a symbolic link, and leaves the staging of a download still running (each holds a lock on its staging folder). Downloads and `clear_cache()` take turns on one lock for the folder (`.lob-downloads.lock`), so cleanup never sees a download half done. Needs `pip install crypto-lob-stream[hub]`.
- **New: `check_books()` and `crypto-lob-stream check-books`** rebuild the book at every checkpoint and compare it with the checkpoint: best prices, how many of the top levels agree, crossed books. One row per checkpoint, a summary, and an optional CSV. See [Checking a book against checkpoints](ORDER_BOOKS.md#checking-a-book-against-checkpoints).
- `reconstruct()` can rebuild the book as it was at a given time (`until_ms`), and on Binance up to a given update id (`until_id`). The book says which snapshot it started from (`book.snapshot_ms`). The time is cut where the updates, in the order received, first pass it, so a clock set back can't let a later update in; on Binance the cut is by id alone. Binance and Kraken snapshots are chosen by the exchange's own ids, which never go back. Files wholly after the cut are not read.
- **`reconstruct()` and `check_books()` work on a downloaded day.** A depth file is read 50,000 rows at a time, so a day from the dataset (one file per table, millions of rows) is rebuilt in the same memory as a short file, some 80 MB. Before, the whole file was held as Python rows: one Kraken day took more than 10 GB. The books come out exactly as before. A Binance file stored out of id order is sorted as it is read, holding back only the updates that come ahead of their turn.
- **`check_books()` works on a downloaded day.** With no snapshot before a checkpoint (the recorder takes one only when it connects, so a day on its own may have none), a Binance or Binance Futures checkpoint is rebuilt from the one before it by id, which carries the same counter; a new column, `started_from`, says which, and the summary counts them. Other exchanges start only from a snapshot, as the order-book guide says, and say to download the day before. No checkpoints at all says how to download them.
- `crypto-lob-stream download` says how many files it downloaded and how many were already there, and a table named twice is fetched once.
- **Windows:** `features`, `export` and `all` now install `tzdata` there, since Windows has no time zone files: before, every features month failed on Windows with "No time zone found with key UTC". On a disk without hard links, a writer that finds another's lock file still being deleted waits for it instead of failing the write. The whole test suite now runs on Windows and macOS as well as Linux.
- **The repository is now `Goodie-Goody/crypto-lob-stream`**, the same name as the PyPI package and the dataset. Old links and clones keep working: GitHub sends them on to the new name.
- **Signed releases:** each GitHub release carries the wheel and sdist with a Sigstore signature for each (`.sigstore.json`), signed with the release workflow's own GitHub identity, so anyone can check a file came from this repository's release. Any change to the release workflow is tried first in a dry run that builds and signs but publishes nothing.
- **CI:** each workflow token has only what its job needs: write access is given to the one job that uses it, never to a whole workflow, and publishing is split so the job that builds the package can't write to the repository; a small job after it creates the GitHub Release. A test keeps it so.
- **Pull requests:** a required check (`PR description`) makes every pull request follow the template: a linked issue (`Closes #N`), 'What and why' filled in, and each checklist box ticked or marked 'n/a' with a reason. Dependabot's are exempt.
- **CI:** macOS is tested once a week and before each release, not on every commit: GitHub often has no Mac free, and a job it cancels for that marked the commit as failing
- **CI:** a pull request that changes the version (every release PR) is tested on macOS too.

## 0.14.1 (21 December 2026)

- **Stopping the recorder no longer loses data.** `systemctl stop`, `docker stop` and `kill` send SIGTERM, which nothing handled, so the last flush never ran and every stop or restart lost up to `flush_interval` seconds of rows. SIGTERM now stops it the same way as Ctrl+C, saving everything buffered.
- A write still under way when the recorder stops is finished, and anything that failed is retried by the final flush instead of being dropped.
- A second SIGTERM while it is saving is logged and ignored instead of cutting the save short, and Ctrl+C on Python 3.10 (which cancels every task at once) no longer drops a write under way. The SIGTERM handler is removed when `run()` returns.
- Flushing uses a steady clock, so the computer's clock being set back no longer delays it.
- **A stale snapshot after a gap no longer starts a loop.** On Binance, a resync snapshot older than the live stream rewound the sequence, so every later update looked like a gap and fetched another snapshot. The live position is now kept, and only one resync runs at a time per asset. A snapshot too old to cover the missed updates, or one that could not be fetched or read, is not saved but asked for again (up to 4 times), since a book rebuilt from it would silently lack them. Each connection starts afresh: what an old connection was waiting for, and its unfinished resyncs, are dropped, and a gap across a reconnect is still recorded.
- **One unreadable message or reply no longer drops a connection or stops the recorder.** It is skipped and logged (once a minute per exchange). Before, a bad reply from the open-interest or funding poller stopped every feed in the process.
- **Errors from the exchange are logged.** A rejected subscription (a mistyped or delisted symbol) used to record nothing with no message at all, on every exchange.
- Messages from the file writer (failed writes, name collisions) now reach `streamer.log`, not just the console.
- A snapshot that could not be saved is reported as such, not as "stored". All snapshots, REST and socket (Coinbase's can be megabytes), are written without pausing the feeds, one at a time in the order received. A checksum message that can't be read is skipped and logged; a socket snapshot that can't be read makes the recorder reconnect for a fresh one, rather than record updates nothing can be rebuilt from.
- A row that doesn't fit its table (e.g. a number too big) is set aside in `_unwritable/` as JSON instead of blocking its whole table from being saved. New `max_buffer_rows` caps what is kept in memory while writes keep failing. Bad rows are found by halving the batch (about 18 tries for 200,000 rows), and set aside only once the rest is saved; if setting them aside fails, the saved rows are not saved again.
- Google Cloud output (still being removed in 1.0): an outage no longer uploads rows twice, fallback files for `binance_futures`, `okx_swap`, `bybit_linear`, `open_interest` and the other names with `_` go back to the right place, Kraken's are no longer missed, repeated name clashes get `_dup1`, `_dup2`..., and no temporary files are left behind; an upload error that merely mentions "412" is retried, not taken for a name clash (which could loop for ever); fallback files saved in the same second no longer overwrite each other; 0.14.0's Kraken fallbacks are found too; and fallbacks left from before are tried once each at start, without waiting, so the feeds connect straight away.
- **Coinbase:** the trade Coinbase repeats on every connect (`last_match`) is no longer saved again. It is kept only when it is a trade missed while reconnecting. Updates with an unknown side or no product are skipped, not saved as asks.
- **Funding settlements** already saved are no longer saved again after a restart (the poll returns the last 10).
- **OKX:** an empty field (`""`, OKX's way of saying "no value") no longer drops the row or the connection.
- **Bybit:** trade ids too big for the table are hashed like text ids instead of blocking the trade file. A linear open-interest reading is saved even when its value didn't come with it (as Bybit's docs say, a missing field means unchanged, so the last value Bybit sent is used).
- **Binance Futures:** an error reply from the funding or open-interest poller is logged as an error, not taken for "no data". Depth updates without `pu` no longer look like gaps.
- **Kraken:** the book checksum reads numbers written with an exponent (`1e-05`), and the trade subscription says "no snapshot" outright.
- Times with other than 3 or 6 decimal places are read on Python 3.10 too.
- **Rebuilding books (`reconstruct`)**:
  - A compacted snapshot file holds many snapshots; only the last one is used now. Before, older snapshots' levels were mixed in and old updates replayed on top.
  - On exchanges that send only the top N levels (Kraken, Bybit, OKX), the book is cut to N after every update message, as those exchanges ask. Cutting once per file let a level that fell out of view and came back in the same file reappear as a "ghost". (Whole messages: a message can add a new best level before removing another.)
  - Updates from before the snapshot are no longer replayed. On OKX and Bybit the replay follows the chain: it starts at the update that links to the snapshot (its previous id is the snapshot's, received within a minute of it; the last such update if there are several), then takes each update that links to the one before. Updates from before a sequence reset (Bybit restarting at 1), or a second connection repeating ids, are left out with a warning. If nothing links, the book is the snapshot alone, with a warning (it used to replay updates by time, which could bring back pre-reset prices). Our clock being set back by more than a minute right after a snapshot can still hide the link; that is warned about too. Kraken and Binance go by the exchange's own ids (Kraken's are its times; Binance never restarts its counter), so our clock plays no part. Long recordings are replayed a file at a time, so memory stays flat.
  - Files are read in time order, not name order (a compacted `2026-06-01` used to be read after `2026-06-01-180500`), and the newest snapshot is found by the times the files hold.
  - Files that can't hold anything after the snapshot are skipped instead of read, so rebuilding the latest book of a long recording no longer reads every file since day one. For Kraken and Binance that is decided by the ids stored in each file; for OKX and Bybit, by when it was saved (with a minute's slack).
- **Compacting (`compact`, `compact_tree`)**:
  - Running it again keeps what an earlier run wrote. With `delete_source=True`, a second run used to destroy the first run's rows. Each output file records the flush files it holds, by name and content (another folder's file of the same name is still new; a copied file is still the same one), passed on when compacted files are compacted again. If every row in the output is in the files given, it is written again from them; otherwise the new files are added. Either way nothing is added twice: not a file run again, nor a daily file that grew since its month was made.
  - Rows stay in time order: files are merged by their first time, not their name (a daily file and a flush file, or `_dup2` and `_dup10`, used to be swapped), and a file that arrives late is put where it belongs. `reconstruct()` takes the last snapshot in a file, so the order matters.
  - Nothing is deleted unless it is in the output and unchanged since it was read. Files that would repeat rows (an output from 0.14.0 or earlier, which has no list of its sources, or a file only partly in the output already) are skipped with a warning, and kept.
  - `compact_tree` skips its own output when it is inside the source folder (it used to compact it into a folder below and delete it).
  - Year (`2026`) and week (`2026-W23`) files can be compacted again; a name with an impossible date is skipped instead of stopping the run.
  - Output is written one row group at a time (never a whole month in memory, including the existing output) and only takes its name when complete. Columns a file lacks are filled with nulls even where another file declares them non-nullable.
  - Kraken folders (`BTC/USD` is two folders) are no longer skipped.
  - The source and destination must be different folders, however they are spelled (it used to be possible to delete the output).
  - Daily files (its own output, or files from the dataset) can be compacted again into months or years.
- **Manifest:** Kraken pairs are named in full (`BTC/USD`, not `BTC`), so `BTC/USD` and `BTC/EUR` are no longer merged; a missing folder is an error, not an empty manifest; the by-day file gets the right header.
- **Export:** a recorder that saves less often than every 20 minutes no longer loses the end of each hour (including `_dup` files saved in the same second); a Binance Futures snapshot arriving just after :15, :30 or :45 stays in order, even when our clock and Binance's disagree; and a failed re-run no longer deletes the hour it was replacing.
- **Command line:** options typed before `stream` are no longer silently replaced by defaults; `--credentials` wins over `GOOGLE_APPLICATION_CREDENTIALS`, as its help says; `features --events` skips a series with nothing built instead of stopping.
- `audit_coverage` works out time spans without loading every timestamp as a Python object.
- **Extra feature columns** (`_maic/`, the study's columns, are unchanged, and the golden tests confirm those still match the study). The extra columns change around gaps, missing hours and month boundaries; on continuously recorded data they stay the same, except `trade_gap_cv_*`, which now counts the gap across every hour boundary (so it changes slightly in each hour's first window):
  - **Bybit linear liquidations** are no longer blanked in calm stretches. Whether the feed was up was judged from open interest, which Bybit only sends when it changes; it now counts as up when either funding or open interest arrived in the last 10 minutes (same connection), and a bar with a liquidation in it always counts as known.
  - **A missing order-book hour** now shows `qc_book_outage_s` = the bar's length on Coinbase, Kraken and the three perpetual feeds (it was empty), and the month's outage total counts it.
  - Trades are only priced against a book that can be trusted: not while it heals after a lost message, not when it is crossed or one side is empty, and not across a missing hour. Before, `eff_spread_bps` could show values like -6,600 bps. When healing ends between two book messages, trades from that moment on are priced again.
  - `jump_share` no longer treats the price change across a missing hour as one 10-second return.
  - `eff_spread_bps*` and `trade_gap_cv_*` are empty where the hour's trade file is missing, like the study's trade columns.
  - `trade_gap_cv_*` counts the gap between the last trade of one hour and the first of the next (none is added when the next hour's first trade carries an earlier time).
  - Months continue seamlessly: the first message, mid, 10-second mids and trade gap of a month follow on from the month before, a trade stamped just after midnight no longer gives the next month a duplicate bar (it is counted once, in the next month's first bar), and an outage just before midnight is marked.
  - Months join up exactly as if built in one go: a trade the exchange stamped before midnight that arrived after it is added to the month before's last bar; order-book flow counted after a month's last second is carried into the next; and a month continues only from one built up to its first day (otherwise it starts from a lead-in day, as a first month does).
  - No order flow is counted against a book that lost a message (it could put flow from before a gap into the second a fresh snapshot arrived).
  - A month without a single order-book hour reports its outage (`qc_book_outage_s` and the month's outage total) like any other.
  - A month with trades but no order books gets empty extra columns instead of stopping the build of every later month. A raw file that fails to read is reported as an error, not as a month without books.
  - `bar_seconds` must divide 900 (it is checked up front instead of silently losing part of a bar).
  - **Outages no longer blank book numbers with hindsight.** A silence is only known to be an outage afterwards, so blanking all of it let a later reconnect show up in earlier rows. Book numbers and trade mids are now blanked only once a silence has lasted a minute, as a live system would know. `qc_book_outage_s` still counts the whole outage, and is documented as a quality check, not a model input. This changes the extra columns and, outside the three study venues, the book columns during outages.
  - **New column `book_age_s`:** seconds since the last order-book message, known at the time, to tell a model that a feed has gone quiet.

## 0.14.0

- **New: `maintenance_interval` saves the maintenance that Kraken and OKX announce**, to a new `maintenance` table, so that a quiet period can be told apart from a missed one. One row when a notice appears and one each time it changes. Off by default. See [maintenance](SCHEMAS.md#maintenance-opt-in-from-0140).
- **Times without a time zone are read as UTC**, never as the computer's local time (Kraken and Coinbase message times, and maintenance times).
- **Local files appear only once complete.** A copy job can no longer pick up half a file, and two recorders writing the same name at the same moment can no longer replace each other's file. File names are unchanged.
- **Google Cloud output (`output="gcs"`) will be removed in 1.0**, and now shows a warning. It still works. Save locally and [copy the files up](FILES.md#copying-files-to-the-cloud) instead. If you need it, please say so on [#35](https://github.com/Goodie-Goody/crypto-lob-stream/issues/35).

## 0.13.0

- **New: `checkpoint_interval` saves each full order book at a regular interval** (3600 = every hour), to a new `checkpoints` table. Snapshots are only taken when a connection opens or after missed updates, so a steady recording could go a day or more without one. Checkpoints are an independent book to compare a rebuilt one with, and on Binance and Coinbase also a starting point for each day (corrected on 19 December: on Kraken, Bybit and OKX, start from a snapshot). They are fetched separately (REST on Binance, a short second connection elsewhere): the recording is not interrupted, and the `snapshots` table and features are unchanged. Off by default. See [Starting from a checkpoint](ORDER_BOOKS.md#starting-from-a-checkpoint).
- **Fixed: `reconstruct()` left out Kraken updates with the same time, to the millisecond, as the snapshot.** Kraken has no sequence ids, only times, so such an update can be newer than the snapshot. If Kraken ever sends a snapshot without its time, updates are now replayed in the order received, as on Coinbase. Recorded files and features were not affected.
- **Fixed: one folder that can't be written no longer stops the saving of everything else.** The error is logged and that table is tried again at the next save.

## 0.12.4

- **Fixed: `next_funding_ms` on `okx_swap` was one settlement too late.** It was filled from OKX's `nextFundingTime`, which is the settlement after the coming one; it now comes from `fundingTime`. The funding rate itself was right, and features don't use this column. **Files recorded with 0.12.3 or earlier:** subtract one funding interval, normally 8 hours. You can tell them apart without knowing the version: in an old file the time is more than one interval ahead of `timestamp_ms`.

## 0.12.3

- **Fixed: `reconstruct()` could leave out Coinbase updates that arrived just after the snapshot.** Coinbase has no sequence ids, and its snapshot was stamped with our clock but its updates with the exchange's, so updates sent in the moments before the snapshot arrived were dropped. Those levels stayed wrong until they next changed. Coinbase books are now replayed in the order received, with a warning if a row has an earlier receive time than the one before it, the sign that the recorder's clock was set back. A correction smaller than the gap between two rows leaves no such sign. Recorded files were not affected. Nor were features: they are built in order of receive time, which is the order of arrival unless the clock was set back.

## 0.12.2

- **Shorter outages.** After a dropped connection the recorder now reconnects at once (it used to wait 5 seconds every time); only repeated failures wait longer, 1, 2, 4 ... up to 60 seconds.
- **Dead connections are noticed in seconds.** After 10 seconds without a message the exchange is pinged; no answer within 5 seconds means the connection is dead, and it is replaced. This could take over 3 minutes before. A quiet market answers the ping and is left alone. See `silence_timeout` and `max_silence`.

## 0.12.1

- **Fixed: `export` and `features` could skip up to a second of data at the top of an hour** when reading the recorder's own files. File names are cut to the second, and a file named exactly on the hour was left out of the hour it ends in. The missing updates were noticed, so the book was marked not valid for the next 10 minutes: features built from such files are correct but have more empty minutes than they should. Captured data is not affected, nor are features built from daily files (such as the Hugging Face dataset's).

## 0.12.0

- **Fixed: Bybit linear funding.** Bybit sends only the ticker fields that changed, but a funding row was written only when the mark price, rate and next funding time came in one message, which left about six rows a day. The last known values are now kept, giving a row at every change of rate and up to one a second as the mark price moves. Funding captured with earlier versions stays sparse.
- **Deeper books.** Bybit linear: 200 levels per side, sent every 100 ms (was 50 every 20 ms). Kraken: 100 levels (was 25). Both were too shallow to measure BTC depth within 2 bps reliably.
- **Features for every exchange and any coin**: Coinbase, Kraken and the Binance, Bybit and OKX perpetuals join spot Binance, Bybit and OKX. `--series` also accepts an exchange name or `all`.
- **Funding, open-interest and liquidation columns** for perpetuals.
- **`export`** covers the same exchanges.
- **Fixed:** `features --out` and `manifest --out` were refused on Python 3.10 and 3.11. Options of the main command can no longer be shortened (write `--output-dir` in full).
- **Order-book OFI, depth per side, trading cost, effective spread and more** on every exchange (see [Features](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/FEATURES.md)). MAIC's own columns are unchanged and still come first.

## 0.11.0

- **Features and stress events** (`[features]`): `crypto-lob-stream features` and `crypto_lob_stream.features`, the MAIC study's pipeline, tested equal to MAIC's own output (see above).
- **`export` command**: captures to MAIC's hourly raw layout.
- **Bybit subscriptions in batches of 10 topics.** Bybit spot ignores a subscribe request with more than 10 topics, so more than five coins on one connection got no data. Requests are now split, so any number of coins can share a connection.
- **OKX fill counts.** New nullable `fill_count` column in `trades`, so trade counts on OKX can be made exact.
- **uvloop** (opt-in, `[fast]`): used automatically when installed.

Older files without `fill_count` still merge (`compact()` fills it with null).

## 0.10.0

- **Native `bookTicker`** (opt-in) for Binance and Binance Futures.
- **Full liquidation fields** for Binance Futures: order type, time in force, status (`X`), average price (`ap`), last and cumulative filled quantity (`l`, `z`).
- **Funding settlements**: the settled rate, time and mark, polled from Binance Futures' REST history.
- **Connection log**: every WebSocket connect and disconnect, with the reason, in a `connections` table.
- **Raw message capture** (opt-in): every message exactly as received, with receive time and order.
- **Coverage manifests**: `crypto-lob-stream manifest DIR` writes per-file rows, sizes, SHA-256 checksums and time spans, plus a per-day summary.

New tables are additive and the new liquidation columns are nullable, so existing readers and older files keep working (`compact()` fills missing columns with null).

## 0.9.3

- **Mid-connection snapshots are kept.** Bybit and OKX can push a fresh snapshot on an open connection, meaning "reset your book". Earlier versions stored only the first snapshot per connection and dropped later ones, so later deltas could be replayed onto a stale book. They are now stored in `snapshots/` and re-anchor gap detection.
- **Counter resets are recorded.** An update id that goes backwards with no new snapshot is written to `gaps/` with a negative `gap_size`, instead of passing silently.
- **Exact chaining for OKX and Binance Futures.** These exchanges link messages by "previous id equals last id" (`prevSeqId`/`seqId`, `pu`/`u`), not "+1"; a gap of exactly one message is now caught.
- **Stable Bybit trade ids.** UUID trade ids were hashed with Python's per-process-salted `hash()`, so the same trade got a different id after every restart; they now use a stable hash. Contributed by Uchenna Ejike.
- **Writes off the event loop.** Periodic Parquet/GCS writes now run in a worker thread, so a slow write no longer pauses the WebSocket readers.
