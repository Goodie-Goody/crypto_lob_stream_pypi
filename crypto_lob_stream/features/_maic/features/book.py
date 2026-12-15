"""Order-book (L2) reconstruction and book features.

How it works, in plain terms:

1. Replay the venue's book messages in file order. A ``snapshot`` row block
   replaces the whole book; ``update`` rows change one price level
   (quantity 0 = remove the level).
2. If the update IDs jump (a message was lost), the book is marked INVALID
   until the next snapshot arrives. Invalid moments produce no numbers.
3. Every ``sample_seconds`` (default 1 s) take a photo of the book using only
   messages strictly BEFORE that instant (causal).
4. Each bar (default 60 s, ending at time T) summarises the photos taken in
   (T - bar, T]: mean / min / max of spread and depth, last imbalance, and
   the share of photos where the book was valid or crossed.

replay() runs a compiled (numba) version of these rules; replay_reference()
is the plain-Python original, kept as the readable specification and tested
to give identical photos. The state (book + last update id + time of the
last snapshot) can be carried across hours and months.

Depth is measured in QUOTE currency (USDT) within k basis points of the mid
price, so BTC, ETH and SOL are on the same scale. Feeds only carry a limited
number of levels (e.g. 50 on Bybit spot), so each photo also records
``reach_bps``: how far the known book extends from mid. Depth within k bps is
complete only when reach_bps >= k; check this before choosing k.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import numpy as np
import polars as pl

DEPTH_BPS = (1, 2, 5, 10, 25)


@dataclass
class BookState:
    bids: dict = field(default_factory=dict)
    asks: dict = field(default_factory=dict)
    valid: bool = False
    last_final_id: int | None = None
    n_snapshots: int = 0
    n_gaps: int = 0
    n_rows: int = 0
    last_snapshot_us: int = -1          # time of the last snapshot (µs since epoch), -1 = none yet
    expected_hour: datetime | None = None   # next hour file expected (carried across months)
    bids_t: dict = field(default_factory=dict)   # price -> time (µs) the level last changed
    asks_t: dict = field(default_factory=dict)
    heal_until_us: int = -1             # self-healing: book not trusted before this time
    n_repairs: int = 0                  # crossed-book repairs (phantom levels removed)
    n_heals: int = 0                    # gaps healed instead of waiting for a snapshot


def photo_schema(depth_bps=DEPTH_BPS) -> dict:
    """Column types of a photo (besides time), so an hour with no valid book
    (e.g. no snapshot yet) still has every column, just empty."""
    sch = {"valid": pl.Boolean, "best_bid": pl.Float64, "best_ask": pl.Float64, "mid": pl.Float64,
           "spread_bps": pl.Float64, "crossed": pl.Boolean, "n_bid_levels": pl.Int64, "n_ask_levels": pl.Int64,
           "reach_bps": pl.Float64, "snapshot_age_s": pl.Float64}
    for k in depth_bps:
        sch[f"bid_{k}"] = pl.Float64
        sch[f"ask_{k}"] = pl.Float64
    return sch


def _photo(state: BookState, depth_bps=DEPTH_BPS) -> dict:
    out = {"valid": state.valid and bool(state.bids) and bool(state.asks)}
    if not out["valid"]:
        return out                                  # other columns filled as null by replay()
    bp = np.fromiter(state.bids.keys(), float); bq = np.fromiter(state.bids.values(), float)
    ap = np.fromiter(state.asks.keys(), float); aq = np.fromiter(state.asks.values(), float)
    bb, ba = bp.max(), ap.min()
    mid = (bb + ba) / 2
    out.update(best_bid=bb, best_ask=ba, mid=mid, spread_bps=(ba - bb) / mid * 1e4, crossed=bb >= ba)
    # How far the known book reaches from mid on each side. Depth within k bps is
    # only complete when that side reaches k bps; otherwise it is left blank (NaN)
    # instead of silently undercounting (e.g. Bybit spot carries only 50 levels).
    bid_reach = (mid - bp.min()) / mid * 1e4
    ask_reach = (ap.max() - mid) / mid * 1e4
    out.update(n_bid_levels=len(bp), n_ask_levels=len(ap), reach_bps=min(bid_reach, ask_reach))
    for k in depth_bps:
        lo, hi = mid * (1 - k / 1e4), mid * (1 + k / 1e4)
        out[f"bid_{k}"] = float((bp[bp >= lo] * bq[bp >= lo]).sum()) if bid_reach >= k else float("nan")
        out[f"ask_{k}"] = float((ap[ap <= hi] * aq[ap <= hi]).sum()) if ask_reach >= k else float("nan")
    return out


CHUNK_ROWS = 200_000


def replay_reference(book: pl.DataFrame, sample_seconds: float = 1.0, start: datetime | None = None,
                     end: datetime | None = None, state: BookState | None = None,
                     depth_bps=DEPTH_BPS) -> tuple[pl.DataFrame, BookState]:
    """Plain-Python replay: the readable reference that the compiled replay()
    is tested against. Same rules, much slower. Replay normalised book rows
    and return one photo per sample time.

    ``state`` carries the book across hourly files: pass the state returned by
    the previous hour. Sample times are multiples of ``sample_seconds`` in
    [start, end); by default the span of the rows.
    """
    state = state or BookState()
    if book.is_empty() and (start is None or end is None):
        return pl.DataFrame(), state
    step = timedelta(seconds=sample_seconds)
    t0 = start or book["time"][0].replace(microsecond=0) + step
    t_end = end or book["time"][-1] + step

    photos = []
    next_t = t0
    prev_msg = None
    skip = False
    # Work through the rows in slices: Python lists of a whole 2-4 million-row
    # hour cost ~1-2 GB; slices keep memory flat. State carries across slices.
    for chunk in book.iter_slices(n_rows=CHUNK_ROWS):
        times = chunk["time"].to_list()
        etype = chunk["event_type"].to_list(); side = chunk["side"].to_list()
        price = chunk["price"].to_list(); qty = chunk["qty"].to_list()
        first = chunk["first_update_id"].to_list(); final = chunk["final_update_id"].to_list()
        prevf = chunk["prev_final_update_id"].to_list()
        for i, t in enumerate(times):
            while next_t <= t and next_t < t_end:       # photo uses rows strictly before next_t
                photos.append({"time": next_t, **_photo(state, depth_bps)})
                next_t += step
            state.n_rows += 1
            msg = (t, etype[i], final[i])
            if msg != prev_msg:                          # first row of a new message
                skip = False
                if etype[i] == "snapshot":
                    state.bids.clear(); state.asks.clear()
                    state.n_snapshots += 1
                    state.valid = True
                else:
                    last = state.last_final_id
                    if final[i] is not None and last is not None and final[i] <= last:
                        skip = True                      # stale update already covered by the snapshot
                    elif state.valid and last is not None:
                        gap = (prevf[i] is not None and prevf[i] != last) or \
                              (prevf[i] is None and first[i] is not None and first[i] > last + 1)
                        if gap:
                            state.valid = False
                            state.n_gaps += 1
                if final[i] is not None and not skip:
                    state.last_final_id = final[i]
                prev_msg = msg
            if skip:
                continue
            levels = state.bids if side[i] == "bid" else state.asks
            if qty[i] == 0:
                levels.pop(price[i], None)
            else:
                levels[price[i]] = qty[i]
        del times, etype, side, price, qty, first, final, prevf
    while next_t < t_end:
        photos.append({"time": next_t, **_photo(state, depth_bps)})
        next_t += step
    if not photos:
        return pl.DataFrame(), state
    sch = photo_schema(depth_bps)
    df = pl.DataFrame(photos, infer_schema_length=None)
    return df.with_columns([pl.col(c).cast(t) if c in df.columns else pl.lit(None, dtype=t).alias(c)
                            for c, t in sch.items()]), state


def _typed(levels, times=False):
    from crypto_lob_stream.features._maic.features.book_fast import new_side, new_times
    if type(levels).__name__ == "Dict" and type(levels).__module__.startswith("numba"):
        return levels
    d = new_times() if times else new_side()
    for p, q in levels.items():
        d[float(p)] = int(q) if times else float(q)
    return d


def _ids(book: pl.DataFrame, col: str) -> np.ndarray:
    return book[col].fill_null(-1).cast(pl.Int64).to_numpy() if col in book.columns else \
        np.full(book.height, -1, dtype=np.int64)


def replay(book: pl.DataFrame, sample_seconds: float = 1.0, start: datetime | None = None,
           end: datetime | None = None, state: BookState | None = None,
           depth_bps=DEPTH_BPS, heal_seconds: float = 0.0, repair: bool = False,
           chain_mode: int = 0) -> tuple[pl.DataFrame, BookState]:
    """Replay normalised book rows and return one photo per sample time (compiled).

    Same contract as replay_reference: ``state`` carries the book across
    calls; sample times are multiples of ``sample_seconds`` in [start, end).
    With the defaults it gives exactly the reference's photos. Options (see
    book_fast): heal_seconds > 0 = self-heal after a lost message instead of
    waiting for a snapshot; repair = remove phantom levels when the book is
    crossed; chain_mode 1 = ids link by final id + 1 (Bybit).
    """
    from crypto_lob_stream.features._maic.features.book_fast import N_SCAL, replay_kernel
    state = state or BookState()
    if book.is_empty() and (start is None or end is None):
        return pl.DataFrame(), state
    step = int(round(sample_seconds * 1e6))
    tz = book.schema["time"].time_zone if not book.is_empty() else "UTC"
    t_us = book["time"].dt.epoch("us").to_numpy() if not book.is_empty() else np.zeros(0, np.int64)
    to_us = lambda d: int(d.timestamp() * 1_000_000) if d.tzinfo else \
        int(d.replace(tzinfo=timezone.utc).timestamp() * 1_000_000)  # noqa: E731
    t0 = to_us(start) if start is not None else (int(t_us[0]) // 1_000_000) * 1_000_000 + step
    t_end = to_us(end) if end is not None else int(t_us[-1]) + step
    n_out = max(0, -(-(t_end - t0) // step))
    bands = np.asarray(depth_bps, dtype=np.float64)
    out_t = np.zeros(n_out, np.int64)
    out_f = np.full((n_out, 6 + 2 * len(bands)), np.nan)
    out_i = np.zeros((n_out, 2), np.int64)
    out_valid = np.zeros(n_out, np.bool_)
    out_crossed = np.zeros(n_out, np.bool_)
    state.bids, state.asks = _typed(state.bids), _typed(state.asks)
    state.bids_t, state.asks_t = _typed(state.bids_t, True), _typed(state.asks_t, True)
    scal = np.zeros(N_SCAL, dtype=np.int64)
    scal[:10] = [1 if state.valid else 0, -1 if state.last_final_id is None else state.last_final_id,
                 0, 0, 0, 0, 0, state.n_snapshots, state.n_gaps, state.last_snapshot_us]
    scal[10:13] = [state.heal_until_us, state.n_repairs, state.n_heals]
    n = book.height
    et = (book["event_type"] == "snapshot").cast(pl.Int8).to_numpy() if n else np.zeros(0, np.int8)
    sd = (book["side"] == "bid").cast(pl.Int8).to_numpy() if n else np.zeros(0, np.int8)
    pr = book["price"].cast(pl.Float64).to_numpy() if n else np.zeros(0)
    qt = book["qty"].cast(pl.Float64).to_numpy() if n else np.zeros(0)
    from crypto_lob_stream.features._maic.features.book_fast import new_side as _ns
    bn, an = _ns(), _ns()                            # near copy: rebuilt at the first photo of each call
    fs = np.array([0.0, 0.0, 0.0, np.inf, -np.inf])
    fl = np.zeros(3, dtype=np.int64)
    j, _ = replay_kernel(t_us.astype(np.int64), et, sd, pr, qt, _ids(book, "first_update_id"),
                         _ids(book, "final_update_id"), _ids(book, "prev_final_update_id"),
                         state.bids, state.asks, state.bids_t, state.asks_t, scal, t0, step, t_end, bands,
                         out_t, out_f, out_i, out_valid, out_crossed,
                         int(round(heal_seconds * 1e6)), bool(repair), int(chain_mode), bn, an, fs, fl)
    state.valid = bool(scal[0])
    state.last_final_id = None if scal[1] == -1 else int(scal[1])
    state.n_snapshots, state.n_gaps, state.last_snapshot_us = int(scal[7]), int(scal[8]), int(scal[9])
    state.heal_until_us, state.n_repairs, state.n_heals = int(scal[10]), int(scal[11]), int(scal[12])
    state.n_rows += n
    if j == 0:
        return pl.DataFrame(), state
    v = out_valid[:j]
    cols = {"time": pl.Series(out_t[:j]).cast(pl.Datetime("us")).dt.replace_time_zone(tz or "UTC"),
            "valid": pl.Series(v)}
    names = ["best_bid", "best_ask", "mid", "spread_bps", "reach_bps", "snapshot_age_s"] + \
        [f"{s}_{k}" for k in depth_bps for s in ("bid", "ask")]
    for c, name in enumerate(names):
        cols[name] = pl.Series(out_f[:j, c])
    cols["crossed"] = pl.Series(out_crossed[:j])
    cols["n_bid_levels"] = pl.Series(out_i[:j, 0])
    cols["n_ask_levels"] = pl.Series(out_i[:j, 1])
    df = pl.DataFrame(cols)
    valid = pl.col("valid")
    sch = photo_schema(depth_bps)
    # invalid photos: every number is empty (null), as in the reference
    df = df.with_columns([pl.when(valid).then(pl.col(c)).otherwise(None).cast(t).alias(c)
                          for c, t in sch.items() if c != "valid"])
    return df.select(["time"] + list(sch)), state


def photos_to_bars(photos: pl.DataFrame, bar_seconds: int = 60, depth_bps=DEPTH_BPS) -> pl.DataFrame:
    """Summarise per-second photos into bars labelled by bar END time."""
    p = photos.with_columns(
        [(pl.col(f"bid_{k}") + pl.col(f"ask_{k}")).alias(f"depth_{k}") for k in depth_bps]
        + [((pl.col("bid_2") - pl.col("ask_2")) / (pl.col("bid_2") + pl.col("ask_2"))).alias("imb_2")]
    )
    ok = pl.col("valid")
    v = lambda c: pl.when(ok).then(pl.col(c))  # noqa: E731  only valid photos count
    # qc_* columns are data-quality flags and mid_last is a price level:
    # neither is a model input. Only book_* columns are features.
    aggs = [
        pl.col("valid").cast(pl.Float64).mean().alias("qc_book_valid_frac"),
        v("crossed").cast(pl.Float64).mean().alias("qc_book_crossed_frac"),
        v("spread_bps").mean().alias("book_spread_bps_mean"),
        v("spread_bps").max().alias("book_spread_bps_max"),
        v("spread_bps").drop_nulls().last().alias("book_spread_bps_last"),
        v("imb_2").drop_nans().drop_nulls().last().alias("book_imbalance_2bps_last"),
        v("imb_2").fill_nan(None).mean().alias("book_imbalance_2bps_mean"),
        v("mid").drop_nulls().last().alias("mid_last"),
        v("reach_bps").min().alias("qc_book_reach_bps_min"),
    ]
    if "snapshot_age_s" in photos.columns:      # minutes since the book was last re-anchored
        aggs.append((v("snapshot_age_s").max() / 60).alias("qc_book_snapshot_age_min"))
    for k in depth_bps:
        d = pl.when(ok).then(pl.col(f"depth_{k}").fill_nan(None))   # NaN = band not covered
        aggs += [d.mean().alias(f"book_depth_{k}bps_mean"),
                 d.min().alias(f"book_depth_{k}bps_min"),
                 d.drop_nulls().last().alias(f"book_depth_{k}bps_last"),
                 d.is_not_null().mean().alias(f"qc_book_depth_{k}bps_coverage")]
    # A photo at exactly T belongs to the bar ending at T: shift by 1 µs so
    # group_by_dynamic's left-closed windows give (T - bar, T].
    shifted = p.with_columns((pl.col("time") - timedelta(microseconds=1)).alias("_t"))
    bars = shifted.sort("_t").group_by_dynamic("_t", every=f"{bar_seconds}s", closed="left",
                                               label="left").agg(aggs)
    return bars.with_columns((pl.col("_t") + timedelta(seconds=bar_seconds)).alias("time")).drop("_t")


def book_feature_columns(df: pl.DataFrame) -> list[str]:
    return [c for c in df.columns if c.startswith("book_")]


def photos_to_side_bars(photos: pl.DataFrame, bar_seconds: int = 60, k: int = 2) -> pl.DataFrame:
    """Per-side depth within ``k`` bps, lowest valid second of each bar (bar END time),
    plus the valid share: the inputs for the bid-side stress target."""
    ok = pl.col("valid")
    aggs = [pl.col("valid").cast(pl.Float64).mean().alias("qc_book_valid_frac")]
    for side in ("bid", "ask"):
        d = pl.when(ok).then(pl.col(f"{side}_{k}").fill_nan(None))
        aggs.append(d.min().alias(f"{side}_depth_{k}bps_min"))
    shifted = photos.with_columns((pl.col("time") - timedelta(microseconds=1)).alias("_t"))
    bars = shifted.sort("_t").group_by_dynamic("_t", every=f"{bar_seconds}s", closed="left",
                                               label="left").agg(aggs)
    return bars.with_columns((pl.col("_t") + timedelta(seconds=bar_seconds)).alias("time")).drop("_t")
