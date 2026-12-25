# Rebuilding the order book

[Back to the README](https://github.com/Goodie-Goody/crypto-lob-stream#readme)

A snapshot is the full book frozen at one instant. A diff is one change since the last message: a price level's size went up, went down, or the level disappeared entirely. Replaying a snapshot plus every diff after it, in order, rebuilds the book at any point in between — that's the entire idea. Diffs are used instead of repeatedly re-sending a full snapshot because almost every update only touches one or two price levels; re-sending hundreds of unchanged levels every time would be enormously wasteful.

Reconstruct each exchange's book separately — never merge order books across exchanges. Binance's BTC/USDT and Kraken's BTC/USD are different markets with different participants and can briefly disagree on price; there's no single combined ladder to merge them into. Cross-exchange analysis means comparing books side by side, not collapsing them into one.

## The ghost-level problem

Every exchange in this package signals removal only one way: a diff explicitly setting a price level's quantity to `0`. None of them tell you when a level has simply drifted outside whatever depth you intend to track — it just stops sending updates for that price, and "nothing changed" looks identical to "this fell out of scope." A naive replay (apply every diff, remove only on `quantity == 0`) accumulates these **ghost levels** indefinitely: price levels that are no longer real but were never explicitly zeroed.

This isn't a quirk of one exchange. [An independent 25-hour test against Binance](https://dev.to/oliverzehentleitner) (gap-free, sequence-validated, no pruning) ended with 20,758 tracked bid levels against a real ~1,000-level book — only 24% still matched reality. The fix in both his case and ours is the same: after every update, actively prune the book back to the depth you intend to maintain, rather than waiting for the exchange to tell you when a level should be dropped — for a level that's merely fallen out of scope, it never will. This is the exact bug already found and fixed in this package's own Kraken checksum mirror (see [Data quality](DATA_QUALITY.md#checksum-verification-kraken)); `reconstruct.py` applies the identical fix generally, for anyone reconstructing from any exchange's data.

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

## Using the built-in reconstruction helper

```python
from crypto_lob_stream import reconstruct

book = reconstruct("./lob_data", exchange="kraken", asset="BTC/USD")
bids, asks = book.top(n=10)   # best 10 levels per side, correctly pruned
```

`reconstruct()` loads the most recent snapshot plus every depth diff after it from your output directory, replays them, and returns a `BookReconstructor` already pruned to a sensible default depth for that exchange (the table above). For Kraken and Bybit linear, whose depth changed in 0.12.0, the depth is inferred from the size of the snapshot: one of 25 levels or fewer (Kraken), or 50 or fewer (Bybit linear), is taken for an older capture. Pass `max_depth=` if a thin book makes that wrong; pass `max_depth=None` to disable pruning entirely (not recommended, for the reasons above). Requesting a depth deeper than what was actually captured — e.g. more than 100 for Kraken, 200 for Bybit linear or 50 for Bybit — can't recover data that was never subscribed to; `book.top(n=...)` returns whatever depth is actually available in that case, and raises a `UserWarning` naming the exchange, its real captured depth, and a link to the README, rather than silently handing back fewer rows than you asked for with no explanation.

This operates entirely offline, on Parquet files already on disk. It doesn't run live or connect to any exchange — that's a deliberate scope boundary, not an oversight: a live, continuously-maintained in-memory book is a different job (one ccxt.pro already does), and this package is about capturing the event stream, not maintaining a live one.

## Manual reconstruction

If you're not using Python, or want full control over the replay:

1. Load the nearest `snapshots/` file whose `timestamp_ms` precedes your target window. A compacted file holds many snapshots one after another: take only the rows of the last one (the same `timestamp_ms` and `last_update_id`). Its `last_update_id` is the anchor. Order files by the times they hold, not by name: a compacted `2026-06-01` sorts after `2026-06-01-180500` by name.
2. **OKX and Bybit:** don't filter by id, as Bybit restarts at 1 and ids come round again. Start at the update that links to the snapshot (`first_update_id` − 1 = anchor on Bybit, `first_update_id` = anchor on OKX, received within a minute of it; if several do, the last one), then take each message, in the order stored, whose `first_update_id` links to the previous message's `last_update_id`, and leave out any that don't (from before a reset, or a second connection repeating ids). If nothing links, the book is the snapshot alone. **Other exchanges:** discard depth diff rows at or before the snapshot anchor. On Binance, keep updates received up to a minute before the snapshot whose ids are newer: its snapshot is fetched over REST while the stream runs. On Kraken keep rows equal to it: ids there are times, and an update can share the snapshot's millisecond. Coinbase is different, because its snapshot is stamped by our clock and its updates by the exchange's: keep every row from the first one whose `timestamp_ms` is at or after the snapshot's, or whose `exchange_ts` is later than the snapshot's `timestamp_ms`. Do the same on Kraken if the snapshot's `last_update_id` equals its `timestamp_ms`: Kraken sent no time, so ours was used. `reconstruct()` does the same, and warns if a row has an earlier receive time than the row before it. That means the recorder's clock was set back, and it is no longer certain which rows came after the snapshot. A small correction can leave no trace, and files are read in the order of their names, which also come from that clock, so keep the recording machine's clock synchronised.
3. Apply remaining diffs in ascending `last_update_id` order (on Coinbase, Kraken, OKX and Bybit, in the order the rows are stored, which is the order they arrived). Each diff's `quantity` is the level's new total size, not a delta — set it directly, and remove the level when `quantity` is `0.0`.
4. **Prune back to your intended depth after every message** (the rows sharing `first_update_id`, `last_update_id` and `timestamp_ms`; on Kraken a bid after an ask also starts a new one) on Kraken, Bybit and OKX, which send only their top N levels. Not after every row: a message can add a new best level before removing another. On Binance, once per batch is enough. This step is the fix for the ghost-level problem above — without it, you will reproduce it.
5. Cross-check against `gaps/` for that exchange/asset — any gap row covering your window means a contiguous diff sequence isn't available across that point. Treat the gap as a hard reset rather than reconstructing across it; start again from the next snapshot, after checking that there is one. Binance and Binance Futures request a snapshot after missed updates, but the request can fail, and none is made when the exchange's counter goes backwards (a negative `gap_size`).

For exchanges with true sequence ids, the update ids give exact ordering and gap detection. Coinbase and Kraken rows are ordered by arrival, and Kraken's checksum table (if run with `verify_checksums=True`) is the integrity signal to check instead.

## Checking a book against checkpoints

With `checkpoint_interval` set, every checkpoint is an independent copy of the book. `check-books` rebuilds the book at each one (from the last snapshot before it) and compares the two:

```bash
crypto-lob-stream check-books --src ./lob_data --exchange binance --asset BTCUSDT \
    --start 2026-12-01 --end 2026-12-01 --out check.csv
```

```python
from crypto_lob_stream import check_books
rows = check_books("./lob_data", "kraken", "BTC/USD", levels=10)
```

Each checkpoint is rebuilt from the last snapshot before it. With none (as on a day downloaded on its own), a Binance or Binance Futures checkpoint is rebuilt from the checkpoint before it by id, which, as below, starts a book exactly as a snapshot does; `started_from` says which. Other exchanges start only from a snapshot: download the day before. For each checkpoint: whether the best bid and ask agree, how many of the top levels agree in price and size, and whether the rebuilt book is crossed. On Binance the two share one counter, so the book is rebuilt to exactly the checkpoint's id, whatever the recorder's clock did; they should agree, apart from the one update message that spans that id, and a level that was outside the recorded depth (and so pruned) before moving into the top. Elsewhere the checkpoint comes over another connection and can be a moment ahead or behind, so a few levels near the top may differ in a busy second. A book that is really wrong differs at the best prices, or in most levels, checkpoint after checkpoint.

`reconstruct(..., until_ms=...)` rebuilds the book as it was at any receive time, which is what `check-books` uses. Each checkpoint is rebuilt from scratch, so on a busy book check a day or two at a time.

## Starting from a checkpoint

With `checkpoint_interval` set, the `checkpoints` table holds each full book once per interval. What you can use it for depends on the exchange.

**Kraken, Bybit and OKX: use checkpoints to check your book, and start it from a snapshot.** They send a fixed number of levels, and one that drops out is not always announced. Started from a checkpoint, an order that no longer exists can stay in the book, and even become its best price later.

**Binance and Binance Futures:** a checkpoint carries the same counter as the updates, so treat it exactly like a snapshot: take the rows of one `timestamp_ms`, then apply the `depth` rows with a `last_update_id` above the checkpoint's, in that order.

**Coinbase:**

1. Take the rows of one `timestamp_ms`.
2. Apply the `depth` rows received (`timestamp_ms`) from **the whole interval before it** onwards, in the order they are stored: for an hourly checkpoint taken at 14:00:10, from 14:00:00.
3. Use the book from 10 seconds after the checkpoint's `timestamp_ms`, going by the rows' `timestamp_ms`. If you prune, start only then: pruning earlier can drop a level that is still real.

Coinbase's checkpoint comes over a separate connection, so it can be a moment ahead of the recorded one or behind. The 10 seconds on each side cover that, and both times are from the recorder's clock. Updates the checkpoint already holds are applied twice, which changes nothing in the end: every `quantity` is the new total size of its level. If either connection ran more than 10 seconds behind, some levels can be wrong: where you need certainty, start from a snapshot.

On every exchange, stop at a row in `gaps` or a reconnect in `connections`: the book is unknown until the next snapshot or usable checkpoint. A higher `last_update_id` does not mean nothing was missed.
