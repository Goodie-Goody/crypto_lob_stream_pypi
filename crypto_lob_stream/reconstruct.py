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

import pyarrow.parquet as pq

DOCS_URL = "https://github.com/Goodie-Goody/crypto_lob_stream_pypi#lob-reconstruction"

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
# (its previous id is the snapshot's), so the replay starts there, whatever the clocks say.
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

    def apply_diffs(self, rows) -> None:
        """Apply a batch of diff rows (already sorted by last_update_id), then
        prune. On fixed-depth exchanges (FIXED_DEPTH) the book is also cut after
        every message (the rows sharing an update id): cutting only at the end
        would let a level that fell out of the top N and came back in the same
        batch survive as a ghost. Not after every row: a message can add a new
        best level before it removes another, and cutting in between would
        throw away a level that is still in the top N."""
        cut = self.cut_each_update and self.max_depth is not None
        msg, side = object(), None
        for r in rows:
            # one message: same ids and receive time, bids then asks (Kraken's ids are times in
            # ms, so two of its messages can share them; a bid after an ask starts a new one)
            this = (r.get("first_update_id"), r.get("last_update_id"), r.get("timestamp_ms"))
            if cut and (this != msg or (side == "ask" and r["side"] == "bid")):
                self._prune()
            msg, side = this, r["side"]
            self.apply_diff(r["side"], float(r["price"]), float(r["quantity"]))
        self._prune()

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

    snapshot_files = sorted(snapshot_dir.glob("*.parquet"))
    if not snapshot_files:
        raise FileNotFoundError(
            f"No snapshot files found in {snapshot_dir}. "
            f"Reconstruction needs at least one snapshot as a starting anchor."
        )

    # Snapshot filenames sort chronologically (YYYY-MM-DD-HHmmss), so the
    # last one is the most recent snapshot -- the anchor we replay diffs
    # forward from.
    snapshot_table = pq.read_table(str(snapshot_files[-1]))
    snapshot_rows = snapshot_table.to_pylist()
    if not snapshot_rows:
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

    # Is the snapshot stamped by our clock? Always on Coinbase; on Kraken only if its own time was missing.
    our_clock = exchange == "coinbase" or (exchange == "kraken" and snapshot_anchor_id == snapshot_ts)
    # Only updates received after the snapshot can follow it. A REST snapshot races the live
    # stream, so updates received a little before it may still be newer (their ids say which).
    # Without this, updates from before a sequence reset (Bybit restarting at 1) were replayed
    # on top of the new book.
    earliest = snapshot_ts - (REST_RACE_MS if exchange in REST_SNAPSHOT else 0)
    offset = _link_offset(exchange)
    last_ts, started, clock_set_back = 0, False, False
    # CHAINED exchanges are replayed two ways at once, a file at a time, until it is clear which
    # applies: from the update that links to the snapshot (book), or by time (alt, used only
    # if nothing linked)
    alt = copy.deepcopy(book) if exchange in CHAINED and not our_clock else None
    for f in sorted(depth_dir.glob("*.parquet")):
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
        rows = pq.read_table(str(f)).to_pylist()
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
            if received:
                book.apply_diffs(received)
        elif exchange == "kraken":
            # Its ids are Kraken's times in milliseconds: no resets, so the ids alone decide
            # (no clock of ours involved). An update can share the snapshot's millisecond, so
            # keep it (sizes are absolute, applying one twice is harmless). Rows are already
            # in the order received.
            rows = [r for r in rows if r["last_update_id"] >= snapshot_anchor_id]
            if rows:
                book.apply_diffs(rows)
        elif exchange in CHAINED:
            # Replay from the update that links to the snapshot, in the order received: that
            # leaves out everything from before it (a sequence reset included, even in the
            # same millisecond) without trusting our clock. Received order is used rather than
            # id order once started, as both are the same on one connection.
            # The linking update must also be from around the snapshot's time (a minute's slack
            # for our clock): an id can come round again after a reset, and a compacted file
            # holds weeks of them.
            mine = []
            for r in rows:
                if not started and r.get("first_update_id") is not None \
                        and r["first_update_id"] - offset == snapshot_anchor_id \
                        and r["timestamp_ms"] >= snapshot_ts - FILE_SLACK_MS:
                    started, alt = True, None
                if started and r["last_update_id"] > snapshot_anchor_id:
                    mine.append(r)
            if mine:
                book.apply_diffs(mine)
            if alt is not None:
                alt.apply_diffs(sorted((r for r in rows if r["timestamp_ms"] >= earliest
                                        and r["last_update_id"] > snapshot_anchor_id), key=lambda r: r["last_update_id"]))
        elif exchange in REST_SNAPSHOT:
            # Binance never restarts its counter, so the ids alone decide: an update newer than
            # the snapshot follows it, however our clock moved meanwhile.
            rows = [r for r in rows if r["last_update_id"] > snapshot_anchor_id]
            rows.sort(key=lambda r: r["last_update_id"])
            if rows:
                book.apply_diffs(rows)
        else:                   # any other exchange with sequence ids: received after the snapshot, newer ids
            rows = [r for r in rows if r["timestamp_ms"] >= earliest and r["last_update_id"] > snapshot_anchor_id]
            rows.sort(key=lambda r: r["last_update_id"])
            if rows:
                book.apply_diffs(rows)
    if alt is not None:
        # Nothing linked to the snapshot (the update right after it was lost): fall back to
        # the updates received after it.
        book = alt

    if clock_set_back:
        warnings.warn(
            f"The recorder's clock was set back during this {exchange}/{asset} recording, and {exchange} "
            f"sends no sequence ids, so it isn't certain which updates came after the snapshot. "
            f"Some price levels may be wrong.", UserWarning, stacklevel=2)
    return book


def _flush_time_ms(path: Path) -> Optional[int]:
    """When a LOBStreamer flush file was written, from its name (UTC), or None for other
    names (compacted files), which are always read."""
    m = _FLUSH_NAME.match(path.stem)
    if not m:
        return None
    return int(datetime(*map(int, m.groups()), tzinfo=timezone.utc).timestamp() * 1000)


def _link_offset(exchange: str) -> int:
    from .exchanges import _EXCHANGES
    cls = _EXCHANGES.get(exchange)
    return getattr(cls, "sequence_link_offset", 1) if cls else 1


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
