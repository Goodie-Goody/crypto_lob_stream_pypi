"""
Reconstruct a live book from a snapshot and a stream of depth diffs.

Why books are cut to a depth ("pruning"): most exchanges send only the top N levels
(Kraken 100, Bybit 50 or 200, OKX 400). When a level is pushed below the top N, the exchange
stops sending updates for it, and does not say it was removed. Kept, such a level would be
stale, and would come back into view as a "ghost" when the price returns. So on those
exchanges the book is cut to N after every update, exactly as the exchanges tell clients to
do. Binance's stream is not limited (the 1000 is what our snapshot asks for), so there the
book is cut once per batch, only to stop it growing without end.
"""

import copy
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import warnings

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

DOCS_URL = "https://github.com/Goodie-Goody/crypto-lob-stream#lob-reconstruction"

# Sensible default max_depth per exchange, matching what each exchange's
# subscription actually delivers (see README "Known limitations" for the
# reasoning). These fall into two genuinely different categories:
#
#   - Exchange-enforced hard ceilings: kraken (100), bybit (50) and
#     bybit_linear (200) are subscription parameters -- the exchange will never send a
#     level beyond that number, full stop.
#   - OKX/OKX swap's "books" channel is also a fixed, exchange-defined
#     ceiling (400), confirmed via OKX's own docs -- but it's not
#     something *we* chose, it's just what that channel is. Previously
#     mislabeled None ("unbounded") here, which was wrong: 400 is a real,
#     known number, not an absence of one.
#   - binance/binance_futures' 1000 is the opposite case: a depth *we*
#     requested in our REST snapshot call, not an exchange-enforced wall.
#     The live diff stream itself is not capped at 1000 -- without
#     pruning, the book can organically drift past 1000 over time, which
#     is the exact setup of the external 25-hour test referenced in the
#     README ("LOB reconstruction").
#
# None means "no known ceiling, don't prune by default" -- currently only
# true for coinbase, where no fixed maximum is documented anywhere.
DEFAULT_MAX_DEPTH: Dict[str, Optional[int]] = {
    "kraken": 100,        # 25 up to package version 0.11.0 (see captured_depth)
    "bybit": 50,
    "bybit_linear": 200,  # 50 up to 0.11.0
    "binance": 1000,
    "binance_futures": 1000,
    "okx": 400,
    "okx_swap": 400,
    "coinbase": None,
}

# Exchanges that send only the top N levels and drop the rest without saying so:
# their books are cut to N after every single update.
FIXED_DEPTH = {"kraken", "bybit", "bybit_linear", "okx", "okx_swap"}

# Exchanges whose snapshot comes from a REST request racing the live stream: updates
# received up to this long before the snapshot can still be newer than it.
REST_SNAPSHOT = {"binance", "binance_futures"}
REST_RACE_MS = 60_000

# Socket-snapshot exchanges with sequence ids: the first update after a snapshot links to it
# (its previous id is the snapshot's), so the replay starts there and follows the chain.
CHAINED = {"okx", "okx_swap", "bybit", "bybit_linear"}
# A file saved this long before the snapshot can't hold updates that follow it, even if the
# recorder's clock was stepped back a little in between.
FILE_SLACK_MS = 60_000

_FLUSH_NAME = re.compile(r"^(\d{4})-(\d{2})-(\d{2})-(\d{2})(\d{2})(\d{2})")

# Every depth this package has ever subscribed to, where it changed.
SUBSCRIBED_DEPTHS: Dict[str, Tuple[int, ...]] = {"kraken": (25, 100), "bybit_linear": (50, 200)}


def captured_depth(exchange: str, snapshot_levels: int) -> Optional[int]:
    """Levels per side a capture was recorded with, told from the size of its
    snapshot's larger side: the smallest subscription that could hold it. Needed
    because older files were recorded shallower: cutting a 25-level Kraken book
    at 100 would keep levels that Kraken had long dropped without saying so."""
    options = SUBSCRIBED_DEPTHS.get(exchange)
    if options is None:
        return DEFAULT_MAX_DEPTH.get(exchange)
    return next((d for d in options if snapshot_levels <= d), options[-1])


def _format_depth_table() -> str:
    """Human-readable one-liner of DEFAULT_MAX_DEPTH, used in the
    over-request warning so the listed depths can never drift out of
    sync with the actual table."""
    parts = [
        f"{exch}={depth if depth is not None else 'unbounded'}"
        for exch, depth in DEFAULT_MAX_DEPTH.items()
    ]
    return ", ".join(parts)


class BookReconstructor:
    """
    Replays a snapshot and a stream of depth-diff rows into a live,
    correctly-pruned book. Pure in-memory state machine, no I/O -- use
    this directly if you already have snapshot/diff rows from your own
    query. Use reconstruct() below for the common case of reading
    straight from a LOBStreamer output directory.
    """

    def __init__(self, max_depth: Optional[int] = None, exchange: Optional[str] = None):
        self.max_depth = max_depth
        # Names the exchange in top()'s over-request warning, and decides how the book
        # is cut: on the exchanges in FIXED_DEPTH, after every message (see apply_diffs).
        # Pass it when using BookReconstructor directly with your own rows.
        self.exchange = exchange
        # cut after every update on exchanges that drop levels past their depth unannounced
        self.cut_each_update = exchange in FIXED_DEPTH
        self.bids: Dict[float, float] = {}
        self.asks: Dict[float, float] = {}

    def load_snapshot(self, rows) -> None:
        """rows: iterable of dict-like rows with 'side', 'price', 'quantity'."""
        self.bids.clear()
        self.asks.clear()
        for r in rows:
            book = self.bids if r["side"] == "bid" else self.asks
            book[float(r["price"])] = float(r["quantity"])
        self._prune()

    def apply_diff(self, side: str, price: float, quantity: float) -> None:
        """Apply a single price-level update. quantity is the level's new
        total size (an absolute replacement), not a delta -- quantity 0
        means the exchange explicitly removed this exact price level."""
        book = self.bids if side == "bid" else self.asks
        if quantity == 0:
            book.pop(price, None)
        else:
            book[price] = quantity

    def apply_diffs(self, rows, end: bool = True) -> None:
        """Apply a batch of diff rows (already sorted by last_update_id), then
        prune. On fixed-depth exchanges (FIXED_DEPTH) the book is also cut after
        every message (the rows sharing an update id): cutting only at the end
        would let a level that fell out of the top N and came back in the same
        batch survive as a ghost. Not after every row: a message can add a new
        best level before it removes another, and cutting in between would
        throw away a level that is still in the top N.

        ``end=False`` says more rows of the same batch follow in the next call:
        the book isn't pruned yet, and a message cut in two between the calls is
        still one message. The result is the same as one call with all the rows."""
        cut = self.cut_each_update and self.max_depth is not None
        msg, side = getattr(self, "_open", None) or (object(), None)
        for r in rows:
            # one message: same ids and receive time, bids then asks (Kraken's ids are times in
            # ms, so two of its messages can share them; a bid after an ask starts a new one)
            this = (r.get("first_update_id"), r.get("last_update_id"), r.get("timestamp_ms"))
            if cut and (this != msg or (side == "ask" and r["side"] == "bid")):
                self._prune()
            msg, side = this, r["side"]
            self.apply_diff(r["side"], float(r["price"]), float(r["quantity"]))
        if end:
            self._open = None
            self._prune()
        else:
            self._open = (msg, side)

    def _prune(self) -> None:
        if self.max_depth is None:
            return
        if len(self.bids) > self.max_depth:
            top = sorted(self.bids.items(), reverse=True)[: self.max_depth]
            self.bids = dict(top)
        if len(self.asks) > self.max_depth:
            top = sorted(self.asks.items())[: self.max_depth]
            self.asks = dict(top)

    def top(
        self, n: Optional[int] = None
    ) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]]]:
        """Return (bids, asks) as (price, quantity) pairs -- bids sorted
        highest price first, asks sorted lowest price first -- optionally
        limited to the top n levels per side.

        If n exceeds max_depth, a UserWarning is raised (not an exception
        -- this still returns the best max_depth levels available, since
        that's the most useful thing to do) explaining that the requested
        depth was never captured for this exchange, rather than silently
        handing back fewer rows than asked for with no explanation."""
        if n is not None and self.max_depth is not None and n > self.max_depth:
            exch = self.exchange or "this exchange"
            warnings.warn(
                f"Requested top {n} levels per side, but {exch} data was only "
                f"ever captured to depth {self.max_depth} -- returning "
                f"{self.max_depth} levels instead, not {n}. "
                f"Captured depth per exchange: {_format_depth_table()}. "
                f"See {DOCS_URL} for details.",
                UserWarning,
                stacklevel=2,
            )
        bids = sorted(self.bids.items(), reverse=True)
        asks = sorted(self.asks.items())
        if n is not None:
            bids = bids[:n]
            asks = asks[:n]
        return bids, asks


def reconstruct(
    output_dir: str,
    exchange: str,
    asset: str,
    max_depth=...,
    until_ms: Optional[int] = None,
    until_id: Optional[int] = None,
    _start=None,
) -> BookReconstructor:
    """
    Load the most recent snapshot and every depth diff after it from a
    LOBStreamer output directory (the same output_dir/exchange/asset you
    streamed into), and replay them into a correctly pruned
    BookReconstructor reflecting the book at the end of that data.

    Parameters
    ----------
    output_dir : the same output_dir you passed to LOBStreamer.
    exchange, asset : which captured stream to reconstruct, e.g.
        "binance", "BTCUSDT".
    until_ms : rebuild the book as it was at this receive time (ms, the
        recorder's clock): the last snapshot and updates received at or before
        it. Default: the end of the data.
    until_id : on Binance and Binance Futures, also leave out updates with a
        higher ``last_update_id`` (a REST checkpoint holds exactly the updates
        up to its id).
    max_depth : number of price levels to retain per side after each
        update. Defaults to the depth this capture was recorded with.
        Pass None explicitly to disable pruning -- not recommended; see
        the module docstring for why. Requesting a depth deeper than what
        was actually subscribed to (e.g. >100 for kraken, >50 for
        bybit) can't recover data that was never captured;
        it just returns whatever depth was actually available.

    Raises
    ------
    FileNotFoundError if no snapshot exists yet for that exchange/asset
    (LOBStreamer writes one on every connect, so this should only happen
    if it was never run, or output_dir/exchange/asset is wrong).
    """
    base = Path(output_dir)
    snapshot_dir = base / "snapshots" / exchange / asset
    depth_dir = base / "depth" / exchange / asset

    if _start is not None:
        # check_books(): a full book to start from instead of a snapshot (a checkpoint, when
        # no snapshot comes before the one it checks)
        snapshot_rows = list(_start)
    else:
        snapshot_files = sorted(snapshot_dir.glob("*.parquet"), key=_newest_last)
        if not snapshot_files:
            raise FileNotFoundError(
                f"No snapshot files found in {snapshot_dir}. "
                f"Reconstruction needs at least one snapshot as a starting anchor."
            )

        # Put in order of the latest time each file holds, so the last one holds the most recent
        # snapshot -- the anchor we replay diffs forward from. (By name, a compacted
        # "2026-06-01" sorts after "2026-06-01-180500", which may hold a later snapshot.)
        snapshot_rows = []
        by_id = until_id is not None and exchange in REST_SNAPSHOT
        if until_ms is None and not by_id:
            snapshot_rows = pq.read_table(str(snapshot_files[-1])).to_pylist()
        else:
            # The latest snapshot at or before the time (and, on Binance, the id) asked for,
            # whichever file it is in: a compacted file can also hold later ones.
            # Binance's and Kraken's ids never go back, so they order snapshots even when our
            # clock was set back; elsewhere the time received does.
            by_exchange_id = exchange in REST_SNAPSHOT or exchange == "kraken"
            best = None
            for i, sf in enumerate(snapshot_files):
                if until_ms is not None and _all_after(sf, until_ms):
                    continue        # every snapshot in it is later (its stored statistics)
                if by_id and (_min_id(sf) or 0) > until_id:
                    continue
                for r in pq.read_table(str(sf)).to_pylist():
                    if until_ms is not None and r["timestamp_ms"] > until_ms:
                        continue
                    if by_id and r["last_update_id"] > until_id:
                        continue
                    key = (r["last_update_id"], r["timestamp_ms"], i) if by_exchange_id \
                        else (r["timestamp_ms"], i, r["last_update_id"])
                    if best is None or key > best[0]:
                        best = (key, [r])
                    elif key == best[0]:
                        best[1].append(r)
            snapshot_rows = best[1] if best else []
        if not snapshot_rows:
            if until_ms is not None or by_id:
                limit = " and ".join(x for x in (f"time {until_ms}" if until_ms is not None else "",
                                                  f"id {until_id}" if by_id else "") if x)
                raise FileNotFoundError(f"No {exchange}/{asset} snapshot at or before {limit}.")
            raise ValueError(f"Snapshot file {snapshot_files[-1]} is empty.")
    # A compacted file holds many snapshots one after another: use only the last one.
    last = snapshot_rows[-1]
    snapshot_rows = [r for r in snapshot_rows
                     if r["timestamp_ms"] == last["timestamp_ms"] and r["last_update_id"] == last["last_update_id"]]
    snapshot_anchor_id, snapshot_ts = last["last_update_id"], last["timestamp_ms"]
    if max_depth is ...:
        sides = [r["side"] for r in snapshot_rows]
        max_depth = captured_depth(exchange, max(sides.count("bid"), sides.count("ask")))

    book = BookReconstructor(max_depth=max_depth, exchange=exchange)
    book.load_snapshot(snapshot_rows)
    book.snapshot_ms = snapshot_ts      # which snapshot the book was rebuilt from

    # Is the snapshot stamped by our clock? Always on Coinbase; on Kraken only if its own time was missing.
    our_clock = exchange == "coinbase" or (exchange == "kraken" and snapshot_anchor_id == snapshot_ts)
    # Only updates received after the snapshot can follow it. A REST snapshot races the live
    # stream, so updates received a little before it may still be newer (their ids say which).
    # Without this, updates from before a sequence reset (Bybit restarting at 1) were replayed
    # on top of the new book.
    earliest = snapshot_ts - (REST_RACE_MS if exchange in REST_SNAPSHOT else 0)
    offset = _link_offset(exchange)
    last_ts, started, clock_set_back = 0, False, False
    # CHAINED: the snapshot as loaded, to start again from when a later update links to it
    base = copy.deepcopy(book) if exchange in CHAINED else None
    chain, msg, take, broken, unlinked, stepped = None, object(), False, False, False, False
    # With until_ms, the cut is where the rows (in the order received) first pass it: a row
    # after that is after the time asked for, even if our clock was set back and stamps it
    # earlier. Binance is cut by id instead, so its order doesn't matter.
    past = False
    for f in sorted(depth_dir.glob("*.parquet"), key=_name_order):
        if our_clock:
            pass                # Coinbase (and Kraken without its times): every file is read
        elif exchange == "kraken" or exchange in REST_SNAPSHOT:
            # The exchange's own ids decide (Kraken's are its times; Binance's never restart),
            # read from the file's stored statistics, so our clock is never trusted here.
            top = _max_id(f)
            if top is not None and (top < snapshot_anchor_id if exchange == "kraken" else top <= snapshot_anchor_id):
                continue
        else:
            flushed = _flush_time_ms(f)
            if flushed is not None and flushed + 1000 + FILE_SLACK_MS <= earliest:
                continue        # saved well before the snapshot: nothing in it can come after
        if until_id is not None and exchange in REST_SNAPSHOT and (_min_id(f) or 0) > until_id:
            continue            # every update in it is newer than the id asked for
        if until_ms is not None and exchange not in CHAINED and _all_after(f, until_ms):
            continue            # every row was received after the time asked for (its stored statistics)
        if until_ms is not None and exchange in CHAINED and _all_after(f, max(until_ms, snapshot_ts) + FILE_SLACK_MS):
            continue            # nor can the update that links to the snapshot be in it
        # Read in batches of PIECE rows and turned into Python rows a batch at a time: a day
        # file from the published dataset holds millions of rows, too many to hold at once.
        by_id = not (our_clock or exchange == "kraken" or exchange in CHAINED)     # replayed in id order
        # where the rows pass the time asked for, counted over the whole file (None: not yet)
        cut = 0 if until_ms is not None and past and exchange not in REST_SNAPSHOT else None
        applied, at = False, 0
        for t in _depth_batches(f, by_id):
            size = t.num_rows
            if exchange in REST_SNAPSHOT:
                # Binance never restarts its counter, so the ids alone decide: an update newer than
                # the snapshot follows it, however our clock moved meanwhile.
                keep = pc.greater(t["last_update_id"], snapshot_anchor_id)
                if until_ms is not None:
                    keep = pc.and_(keep, pc.less_equal(t["timestamp_ms"], until_ms))
                if until_id is not None:
                    keep = pc.and_(keep, pc.less_equal(t["last_update_id"], until_id))
                t = t.filter(keep)
            elif until_ms is not None:
                if cut is None:
                    first_after = pc.index(pc.greater(t["timestamp_ms"], until_ms), True).as_py()
                    if first_after >= 0:
                        cut, past = at + first_after, True
                if exchange not in CHAINED and cut is not None:
                    t = t.slice(0, max(cut - at, 0))
            if not our_clock and exchange == "kraken":
                # Its ids are Kraken's times in milliseconds: no resets, so the ids alone decide
                # (no clock of ours involved). An update can share the snapshot's millisecond, so
                # keep it (sizes are absolute, applying one twice is harmless). Rows are already
                # in the order received.
                t = t.filter(pc.greater_equal(t["last_update_id"], snapshot_anchor_id))
            elif by_id and exchange not in REST_SNAPSHOT:
                # any other exchange with sequence ids: received after the snapshot, newer ids
                t = t.filter(pc.and_(pc.greater_equal(t["timestamp_ms"], earliest),
                                     pc.greater(t["last_update_id"], snapshot_anchor_id)))
            rows = t.to_pylist()
            after = cut if cut is not None else float("inf")
            if our_clock:
                # The updates carry the exchange's time and the snapshot ours, so the ids can't
                # be compared. Replay in the order received, which is the order of the rows,
                # from the first one that either clock puts after the snapshot. (Both clocks are
                # used on purpose: if ours was set back, the exchange's still shows what is new.)
                received = []
                for r in rows:
                    ts = r["timestamp_ms"]
                    if not started and (ts >= snapshot_ts or (r.get("exchange_ts") or 0) > snapshot_ts):
                        started, last_ts = True, snapshot_ts
                    clock_set_back = clock_set_back or ts < last_ts
                    last_ts = ts
                    if started:
                        received.append(r)
                rows = received
            elif exchange in CHAINED:
                # Follow the chain: start at the update that links to the snapshot (its previous id
                # is the snapshot's), then take each message that links to the one before, in the
                # order received. Anything that doesn't link is left out: updates from before a
                # sequence reset, or a second connection's copies of updates already applied.
                # If another update links to the snapshot later (an earlier reset or connection
                # sent the same id first), start again from the snapshot there: the last one is
                # the right one. The linking update must be from around the snapshot's time (a
                # minute's slack for our clock), as an id comes round again after each reset.
                mine = []
                for k, r in enumerate(rows, start=at):
                    ts, first = r["timestamp_ms"], r.get("first_update_id")
                    stepped = stepped or (last_ts - ts > 1000)
                    last_ts = max(last_ts, ts)
                    this = (first, r["last_update_id"], ts)
                    if this != msg:
                        msg = this
                        linked = first is not None and chain is not None and first - offset == chain
                        if not linked and first is not None and first - offset == snapshot_anchor_id \
                                and ts >= snapshot_ts - FILE_SLACK_MS \
                                and (until_ms is None or ts <= snapshot_ts + FILE_SLACK_MS):
                            book, mine, broken, applied = copy.deepcopy(base), [], False, False   # (again) from the snapshot
                            linked = True
                        take = linked
                        if take:
                            chain = r["last_update_id"]
                        elif k >= after:
                            pass                     # after the time asked for: says nothing about the book then
                        elif chain is not None and r["last_update_id"] > chain:
                            broken = True            # a newer update that doesn't follow on: one was lost
                        elif chain is None and ts >= snapshot_ts and r["last_update_id"] > snapshot_anchor_id:
                            unlinked = True
                    # rows after the time asked for still show where the chain starts (a later
                    # update linking to the snapshot means an earlier one was from before it),
                    # but are not applied
                    if take and k < after:
                        mine.append(r)
                rows = mine
            if rows:
                book.apply_diffs(rows, end=False)          # more of this file may follow
                applied = True
            at += size
            if exchange not in CHAINED and cut is not None and at >= cut:
                break                                      # the rest is after the time asked for
        if applied:
            book.apply_diffs([])                           # the end of the file's batch: prune, as before
    if exchange in CHAINED and chain is None and unlinked:
        warnings.warn(
            f"No {exchange}/{asset} update links to the last snapshot (the one right after it was lost, or "
            f"the recorder's clock was set back more than a minute), so the book is the snapshot alone.",
            UserWarning, stacklevel=2)
    elif exchange in CHAINED and broken:
        warnings.warn(
            f"Some {exchange}/{asset} updates after the last snapshot don't follow on from the ones before "
            f"(a message was lost, or they are from before a sequence reset) and were left out. "
            f"The book may be missing changes{' (the recorder clock was also set back)' if stepped else ''}.",
            UserWarning, stacklevel=2)

    if clock_set_back:
        warnings.warn(
            f"The recorder's clock was set back during this {exchange}/{asset} recording, and {exchange} "
            f"sends no sequence ids, so it isn't certain which updates came after the snapshot. "
            f"Some price levels may be wrong.", UserWarning, stacklevel=2)
    return book


_NAME_TIME = re.compile(r"^(\d{4})(?:-(\d{2})(?:-(\d{2})(?:-(\d{2})(\d{2})?(\d{2})?)?)?)?(?!\d)")
_DUP = re.compile(r"_dup(\d+)$")


def _name_order(path: Path) -> tuple:
    """Sort key: the time a file's name starts at ("2026-06-01" before "2026-06-01-180500",
    which plain name order reverses), then its _dupN number as a number, then its name."""
    m = _NAME_TIME.match(path.stem)
    parts = tuple(int(x or 0) for x in m.groups()) if m else ()
    dup = _DUP.search(path.stem)
    return (parts, int(dup.group(1)) if dup else 0, path.name)


def _all_after(path: Path, t_ms: int) -> bool:
    """Whether every row of a file was received after ``t_ms``, by its stored statistics
    (False when it has none)."""
    try:
        meta = pq.ParquetFile(str(path)).metadata
        col = meta.schema.to_arrow_schema().get_field_index("timestamp_ms")
        stats = [meta.row_group(g).column(col).statistics for g in range(meta.num_row_groups)] if col >= 0 else []
        return bool(stats) and all(st is not None and st.has_min_max and st.min > t_ms for st in stats)
    except Exception:  # noqa: BLE001 - unreadable: read it, and let that raise
        return False


def _newest_last(path: Path) -> tuple:
    """Sort key for snapshot files: the latest receive time a file holds (from its stored
    statistics), then its name order."""
    top = None
    try:
        meta = pq.ParquetFile(str(path)).metadata
        col = meta.schema.to_arrow_schema().get_field_index("timestamp_ms")
        stats = [meta.row_group(g).column(col).statistics for g in range(meta.num_row_groups)] if col >= 0 else []
        if stats and all(st is not None and st.has_min_max for st in stats):
            top = max(st.max for st in stats)
    except Exception:  # noqa: BLE001 - an unreadable file sorts by name; reading it later raises
        top = None
    return (top is not None, top or 0, _name_order(path))


def _flush_time_ms(path: Path) -> Optional[int]:
    """When a LOBStreamer flush file was written, from its name (UTC), or None for other
    names (compacted files), which are always read."""
    m = _FLUSH_NAME.match(path.stem)
    if not m:
        return None
    return int(datetime(*map(int, m.groups()), tzinfo=timezone.utc).timestamp() * 1000)


# Depth files are read, and turned into Python rows, this many rows at a time.
PIECE = 50_000
# What the replay reads of a depth file; the other columns would only take memory.
DEPTH_COLUMNS = ("timestamp_ms", "exchange_ts", "side", "price", "quantity", "first_update_id", "last_update_id")


def _depth_batches(path: Path, in_id_order: bool):
    """A depth file's rows, about PIECE at a time, as tables of the columns the replay uses
    (those it has: old files lack some), in the order stored. With ``in_id_order``, in order
    of last_update_id, exactly as one stable sort of the whole file would put them, without
    holding the file: see _in_id_order."""
    # pre_buffer off: by default the reader buffers the whole file ahead, which is what
    # reading in batches is here to avoid
    pf = pq.ParquetFile(str(path), pre_buffer=False)
    columns = [c for c in DEPTH_COLUMNS if c in pf.schema_arrow.names]
    batches = (pa.Table.from_batches([b]) for b in pf.iter_batches(batch_size=PIECE, columns=columns))
    if in_id_order:
        batches = _in_id_order(batches, _lowest_ids(pf))
    yield from batches


def _lowest_ids(pf) -> List[float]:
    """For each batch of a file, the lowest last_update_id from there to the end of the file
    (reading only that column). Empty ids don't count: the replay leaves those rows out."""
    lows = []
    for batch in pf.iter_batches(batch_size=PIECE, columns=["last_update_id"]):
        low = pc.min(batch.column(0)).as_py()
        lows.append(float("inf") if low is None else low)
    for j in range(len(lows) - 2, -1, -1):
        lows[j] = min(lows[j], lows[j + 1])
    return lows


def _in_id_order(batches, lows: List[float]):
    """Batches in order of last_update_id, as one stable sort of the file gives. Each batch is
    sorted together with the rows held back from before it (which came earlier in the file, so
    they stay first among equal ids); a row is passed on once no row still to come can have a
    lower id, and held back otherwise. A recording is in id order, so almost nothing is held."""
    held = None
    for j, t in enumerate(batches):
        if held is not None:
            t = pa.concat_tables([held, t])
        t = t.take(pc.sort_indices(t, [("last_update_id", "ascending")]))
        after = lows[j + 1] if j + 1 < len(lows) else float("inf")
        ready = t.num_rows if after == float("inf") else pc.sum(pc.less_equal(t["last_update_id"], after)).as_py() or 0
        held = t.slice(ready) if ready < t.num_rows else None
        yield t.slice(0, ready)
    if held is not None:
        yield held


def _link_offset(exchange: str) -> int:
    from .exchanges import _EXCHANGES
    cls = _EXCHANGES.get(exchange)
    return getattr(cls, "sequence_link_offset", 1) if cls else 1


def _min_id(path: Path) -> Optional[int]:
    """The smallest last_update_id in a file, from its row-group statistics, or None."""
    try:
        meta = pq.ParquetFile(str(path)).metadata
        col = meta.schema.to_arrow_schema().get_field_index("last_update_id")
        if col < 0 or meta.num_row_groups == 0:
            return None
        lows = []
        for g in range(meta.num_row_groups):
            st = meta.row_group(g).column(col).statistics
            if st is None or not st.has_min_max:
                return None
            lows.append(st.min)
        return min(lows)
    except Exception:  # noqa: BLE001 - unreadable statistics: read the file instead
        return None


def _max_id(path: Path) -> Optional[int]:
    """The largest last_update_id in a file, from its row-group statistics (nothing is read),
    or None if a file doesn't store them."""
    try:
        meta = pq.ParquetFile(str(path)).metadata
        col = meta.schema.to_arrow_schema().get_field_index("last_update_id")
        if col < 0 or meta.num_row_groups == 0:
            return None
        tops = []
        for g in range(meta.num_row_groups):
            st = meta.row_group(g).column(col).statistics
            if st is None or not st.has_min_max:
                return None
            tops.append(st.max)
        return max(tops)
    except Exception:
        return None
