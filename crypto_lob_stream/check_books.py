"""
Check rebuilt order books against the recorder's checkpoints.

With ``checkpoint_interval`` set, the recorder saves each full book once per interval,
fetched separately from the live stream (REST on Binance, a short second connection
elsewhere). Each one is an independent copy of the book at that moment: rebuilding
the book from the snapshot and updates to the same moment, and comparing the two,
shows whether the recording can be trusted there.

    from crypto_lob_stream import check_books
    rows = check_books("./lob_data", "binance", "BTCUSDT")

One row per checkpoint: whether the best bid and ask agree, how many of the top
``levels`` levels per side match (price and size; ``levels_compared`` says how many
there were), and whether the rebuilt book is crossed (best bid above best ask).
On Binance the checkpoint and the updates share one counter, so the book is rebuilt
to exactly its id; they should agree, apart from the levels in the one update message
that spans the id, and a level that was outside the recorded depth (and so pruned)
before moving into the top. Elsewhere the checkpoint comes over another connection and can be a moment
ahead or behind, so a few levels near the top may differ in a busy second; a book
that is wrong differs in most levels, or at the best prices, checkpoint after
checkpoint.

Each checkpoint is rebuilt from scratch, from the last snapshot before it, so a long
recording of a busy book is slow to check: pass ``start_ms``/``end_ms`` to check a
part of it. With no snapshot before it (the recorder takes one only when it connects, so
a day downloaded on its own may have none), a Binance or Binance Futures checkpoint is
rebuilt from the one before it by id, which carries the same counter; ``started_from``
says which. Other exchanges start only from a snapshot (docs/ORDER_BOOKS.md).
"""

import warnings
from pathlib import Path
from typing import Dict, List, Optional

import pyarrow.parquet as pq

from .reconstruct import REST_SNAPSHOT, reconstruct

FIELDS = ["checkpoint_ms", "checkpoint_id", "snapshot_ms", "started_from", "best_bid_match", "best_ask_match",
          "levels", "levels_compared", "levels_matching", "share_matching", "crossed", "status", "detail"]


def _checkpoints(path: Path, start_ms: Optional[int], end_ms: Optional[int]) -> List[List[dict]]:
    """The checkpoints in a folder, each as its rows (one timestamp_ms and id)."""
    groups: Dict[tuple, List[dict]] = {}
    for f in sorted(path.glob("*.parquet")):
        for r in pq.read_table(str(f)).to_pylist():
            t = r["timestamp_ms"]
            if (start_ms is not None and t < start_ms) or (end_ms is not None and t > end_ms):
                continue
            groups.setdefault((t, r["last_update_id"]), []).append(r)
    return [groups[k] for k in sorted(groups)]


def _top(levels: Dict[float, float], n: int, bids: bool) -> List[tuple]:
    return sorted(levels.items(), reverse=bids)[:n]


def check_books(
    output_dir: str,
    exchange: str,
    asset: str,
    start_ms: Optional[int] = None,
    end_ms: Optional[int] = None,
    levels: int = 10,
    max_depth=...,
) -> List[dict]:
    """Rebuild the book at each checkpoint between ``start_ms`` and ``end_ms`` (receive
    times, ms) and compare the two. Returns one dict per checkpoint (keys in ``FIELDS``);
    ``status`` is ``match`` (best prices and every compared level agree), ``differs``,
    or ``no book`` (no snapshot before the checkpoint, or the rebuild failed: see
    ``detail``). ``max_depth`` is passed to reconstruct()."""
    if not isinstance(levels, int) or levels < 1:
        raise ValueError(f"levels must be a whole number of at least 1, not {levels!r}")
    base = Path(output_dir)
    # all of them: one before the window can still be where the window's first starts
    every = _checkpoints(base / "checkpoints" / exchange / asset, None, None)
    found = [c for c in every if (start_ms is None or c[0]["timestamp_ms"] >= start_ms)
             and (end_ms is None or c[0]["timestamp_ms"] <= end_ms)]
    if not found:
        raise FileNotFoundError(f"No checkpoints for {exchange}/{asset} in {base / 'checkpoints'}"
                                + (" in that time range" if start_ms or end_ms else "")
                                + ". Days downloaded from the dataset have them only if asked for: "
                                  "--tables depth,snapshots,checkpoints (tables= in download()).")
    out = []
    for rows in found:
        t, cid = rows[0]["timestamp_ms"], rows[0]["last_update_id"]
        row = dict.fromkeys(FIELDS)
        row.update(checkpoint_ms=t, checkpoint_id=cid, levels=levels)
        try:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                # same counter on Binance: the updates up to its id, whatever our clock did meanwhile
                limit = {"until_id": cid} if exchange in REST_SNAPSHOT else {"until_ms": t}
                try:
                    book = reconstruct(str(base), exchange, asset, max_depth=max_depth, **limit)
                    row["started_from"] = "snapshot"
                except FileNotFoundError as e:
                    # No snapshot before it: the recorder takes one only when it connects, so a
                    # day downloaded on its own may have none. On Binance a checkpoint carries
                    # the updates' own counter, so the one before it (by id, whatever the clock
                    # did) starts the book exactly as a snapshot would (docs/ORDER_BOOKS.md).
                    # Elsewhere a checkpoint can check a book but not start one.
                    if exchange not in REST_SNAPSHOT:
                        raise FileNotFoundError(f"{e} A {exchange} book is started only from a snapshot: "
                                                "for a downloaded day, download the day before too.") from None
                    before = [c for c in every if c[0]["last_update_id"] < cid]
                    if not before:
                        raise FileNotFoundError(f"{e} Nothing before this checkpoint to start from: "
                                                "for a downloaded day, download the day before too.") from None
                    start = max(before, key=lambda c: c[0]["last_update_id"])
                    book = reconstruct(str(base), exchange, asset, max_depth=max_depth, _start=start, **limit)
                    row["started_from"] = "checkpoint"
        except (FileNotFoundError, ValueError) as e:
            row.update(status="no book", detail=str(e))
            out.append(row)
            continue
        ck_bids = {float(r["price"]): float(r["quantity"]) for r in rows if r["side"] == "bid" and r["quantity"] > 0}
        ck_asks = {float(r["price"]): float(r["quantity"]) for r in rows if r["side"] == "ask" and r["quantity"] > 0}
        mine_b, mine_a = _top(book.bids, levels, True), _top(book.asks, levels, False)
        theirs_b, theirs_a = _top(ck_bids, levels, True), _top(ck_asks, levels, False)
        # a level matches when both books have it at the same price with the same size
        same = len(set(mine_b) & set(theirs_b)) + len(set(mine_a) & set(theirs_a))
        compared = max(len(mine_b), len(theirs_b)) + max(len(mine_a), len(theirs_a))
        row.update(
            snapshot_ms=getattr(book, "snapshot_ms", None),
            # a side empty in both agrees
            best_bid_match=bool(mine_b and theirs_b and mine_b[0][0] == theirs_b[0][0]) or not (mine_b or theirs_b),
            best_ask_match=bool(mine_a and theirs_a and mine_a[0][0] == theirs_a[0][0]) or not (mine_a or theirs_a),
            levels_compared=compared,
            levels_matching=same,
            share_matching=round(same / compared, 4) if compared else None,
            crossed=bool(mine_b and mine_a and mine_b[0][0] > mine_a[0][0]),     # equal is locked, not crossed
            detail="; ".join(str(w.message) for w in caught) or None,
        )
        row["status"] = "match" if row["best_bid_match"] and row["best_ask_match"] and same == compared \
            else "differs"
        out.append(row)
    return out


def summarize(rows: List[dict]) -> Dict[str, object]:
    """Counts over a check_books() result."""
    checked = [r for r in rows if r["status"] != "no book"]
    shares = [r["share_matching"] for r in checked if r["share_matching"] is not None]
    return {
        "checkpoints": len(rows),
        "match": sum(r["status"] == "match" for r in rows),
        "differs": sum(r["status"] == "differs" for r in rows),
        "no_book": len(rows) - len(checked),
        "from_checkpoint": sum(r.get("started_from") == "checkpoint" for r in checked),
        "best_prices_agree": sum(bool(r["best_bid_match"] and r["best_ask_match"]) for r in checked),
        "crossed": sum(bool(r["crossed"]) for r in checked),
        "mean_share_matching": round(sum(shares) / len(shares), 4) if shares else None,
    }
