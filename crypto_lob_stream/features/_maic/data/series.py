"""Build one feature table per (venue, coin) from raw hourly files.

    raw trades (hour by hour) -> trade bars  ─┐
                                              ├─> join on bar-end time -> features
    raw book   (hour by hour) -> book bars   ─┘

Only bars are kept in memory (one row per bar), so months of data fit easily.
The order-book state is carried from one hour file to the next. Series ids
look like ``binance.BTCUSDT`` and are stored in the ``asset`` column; the
``venue`` and ``symbol`` columns hold the two parts.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone

import polars as pl

from crypto_lob_stream.features._maic import io
from crypto_lob_stream.features._maic.config import FeatureConfig
from crypto_lob_stream.features._maic.data.cryptohftdata import VENUES, raw_hours, venue_symbol
from crypto_lob_stream.features._maic.data.normalize import drop_top_of_book_snapshots, normalize_book, normalize_trades, read_book_file
from crypto_lob_stream.features._maic.features.book import BookState, photos_to_bars, replay
from crypto_lob_stream.features._maic.features.build import bars_to_features, regularize_bars, trades_to_bars
from crypto_lob_stream.features._maic.timegrid import seconds_to_bars

log = logging.getLogger(__name__)


def series_id(venue: str, symbol: str) -> str:
    return f"{venue}.{symbol}"


def split_series_id(asset: str) -> tuple[str, str]:
    venue, _, symbol = asset.partition(".")
    return venue, symbol


ID_COLUMNS = {"time", "asset", "venue", "symbol"}
MAX_BAD_SHARE = 0.05          # checkpoint 1: an hour with more bad rows than this is treated as missing


def raw_hour_check(kind: str, norm: pl.DataFrame, hour_start: datetime) -> dict:
    """Checkpoint 1: basic sanity of one normalised hour file.

    Counts rows outside the hour, time going backwards, impossible prices or
    sizes, unknown sides / message types and repeated trade ids. ``bad_share``
    is the share of rows with any impossible value.
    """
    n = norm.height
    out = {"kind": kind, "hour": hour_start, "rows": n}
    if n == 0:
        return out | {"bad_share": 1.0}
    t = pl.col("time")
    hour_end = hour_start + timedelta(hours=1)
    bad = (pl.col("price").is_null() | (pl.col("price") <= 0) | pl.col("qty").is_null() | (pl.col("qty") < 0))
    if kind == "trades":
        bad = bad | (pl.col("qty") == 0)
    else:
        bad = bad | ~pl.col("side").is_in(["bid", "ask"]) | ~pl.col("event_type").is_in(["snapshot", "update"])
    r = norm.select(
        ((t < hour_start - timedelta(minutes=5)) | (t >= hour_end + timedelta(minutes=5))).mean().alias("outside_hour_share"),
        (t.diff() < pl.duration(microseconds=0)).mean().alias("backwards_share"),
        bad.mean().alias("bad_share"),
    ).row(0, named=True)
    out.update({k: round(float(v or 0.0), 6) for k, v in r.items()})
    if kind == "trades" and "trade_id" in norm.columns and norm["trade_id"].null_count() < n:
        out["dup_trade_ids"] = int(n - norm["trade_id"].drop_nulls().n_unique() - norm["trade_id"].null_count())
    return out


TRADE_COLS = ["trade_time", "event_time", "received_time", "price", "quantity", "is_buyer_maker", "trade_id"]
BOOK_COLS = ["event_time", "received_time", "event_type", "side", "price", "quantity",
             "first_update_id", "final_update_id", "prev_final_update_id"]
CHAIN_MODE = {"bybit": 1}      # how update ids link per venue (book_fast): Bybit = final id + 1
# Venues whose files can hold messages out of order (Binance 2025: shuffled by a few
# seconds within the hour). Binance update ids only ever increase, so id order is the
# true order; rows inside a message keep their file order (stable sort).
SORT_BY_ID = {"binance"}
# Venues whose files mix a top-of-book feed into the deep book (Bybit 2025-26)
DROP_TOB = {"bybit"}
BIG_HOUR_ROWS = 1_500_000      # replay hours bigger than this in quarter-hour pieces (memory)


def _quarters(rows: pl.DataFrame, hour_start: datetime):
    """Split an hour's rows (file order kept) into 4 consecutive pieces at the
    quarter-hour marks; a row belongs to the piece where the running maximum
    time first passes the mark, so out-of-order rows never move earlier."""
    run = rows["time"].cum_max()
    cuts = [0]
    for q in (1, 2, 3):
        mark = hour_start + timedelta(minutes=15 * q)
        cuts.append(int((run < mark).sum()))
    cuts.append(rows.height)
    for q in range(4):
        yield q, rows.slice(cuts[q], cuts[q + 1] - cuts[q])


def _reader(cols):
    return lambda p: io.read_parquet(p, cols, only_existing=True)


def _memlog(kind, hs, rows, extra=""):
    """MAIC_MEMLOG=1: print each hour's rows and this process's memory (to find memory hogs)."""
    import os
    import sys
    if not os.environ.get("MAIC_MEMLOG"):
        return
    rss = "?"
    try:
        for line in open("/proc/self/status"):
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1]) // 1024
    except OSError:
        pass
    print(f"[mem] pid {os.getpid()} {kind:9s} {hs:%Y-%m-%d %H}:00 rows {rows:>10,} rss {rss} MB {extra}",
          file=sys.stderr, flush=True)


def _prefetch(paths, read):
    """Yield read(path) for each path, downloading the next one in the background
    (one ahead only: an order-book hour can be a few hundred MB in memory)."""
    from concurrent.futures import ThreadPoolExecutor
    paths = list(paths)
    with ThreadPoolExecutor(1) as pool:
        nxt = pool.submit(read, paths[0]) if paths else None
        for i in range(len(paths)):
            cur = nxt.result()
            nxt = pool.submit(read, paths[i + 1]) if i + 1 < len(paths) else None
            yield cur
            del cur


def mark_trade_gaps(feats: pl.DataFrame, present_hours: set, bar_seconds: int, warmup_bars: int) -> pl.DataFrame:
    """Flag bars whose trade hour file is missing, and blank their trade numbers.

    regularize_bars fills missing bars with zero volume, which is right for a
    quiet minute but wrong for an outage (no file = we don't know). So:
      qc_trades_present  the bar's hour file exists
      qc_trades_warm     present AND at least `warmup_bars` bars since the last
                         missing bar or the start of the table (rolling
                         windows no longer reach into the gap)
    Trade-derived columns are set to null where the hour is missing.
    """
    hour = (pl.col("time") - pl.duration(seconds=bar_seconds)).dt.truncate("1h")
    hours = pl.DataFrame({"_hour": sorted(present_hours)}, schema={"_hour": feats.schema["time"]}) \
        .with_columns(pl.lit(True).alias("qc_trades_present"))
    df = feats.with_columns(hour.alias("_hour")).join(hours, on="_hour", how="left") \
        .with_columns(pl.col("qc_trades_present").fill_null(False)).drop("_hour").sort("time")
    absent = (~pl.col("qc_trades_present")).cast(pl.Int32)
    seg = absent.cum_sum()                                    # new segment after each missing bar
    since = pl.int_range(pl.len()).over(seg)                  # bars since segment start
    df = df.with_columns((pl.col("qc_trades_present") & (since >= warmup_bars)).alias("qc_trades_warm"))
    trade_cols = [c for c in df.columns if c not in ID_COLUMNS and not c.startswith(("book_", "qc_"))
                  and c != "mid_last"]
    return df.with_columns([pl.when(pl.col("qc_trades_present")).then(pl.col(c)).otherwise(None).alias(c)
                            for c in trade_cols])


def build_series(root: str, venue: str, symbol: str, start: date, end: date,
                 cfg: FeatureConfig | None = None, sample_seconds: float = 1.0,
                 with_book: bool = True, known: set | None = None,
                 book_state: BookState | None = None, book_start: date | None = None,
                 photo_sink=None) -> tuple[pl.DataFrame, dict]:
    """Returns (features table, stats). Stats count hours, book gaps, snapshots.

    known: optional set of stored raw paths (one listing instead of a lookup per hour).
    book_state / book_start: continue the order book from an earlier run
    (e.g. the end of the previous month) instead of starting empty; the book
    is then replayed from book_start (default: start). The final book state is
    returned in stats["_book_state"]; per-hour raw checks in stats["raw_hours"].
    photo_sink: optional callable given each hour's per-second book photos
    (used to save them, so bars can be re-made later without a rebuild).
    """
    cfg = cfg or FeatureConfig()
    ex = VENUES.get(venue, venue)
    vsym = venue_symbol(ex, symbol)
    stats = {"asset": series_id(venue, symbol), "trade_hours": 0, "book_hours": 0}

    trade_bars, prev_price, present = [], None, set()
    stats["raw_hours"] = []
    hours_t = list(raw_hours(root, ex, "trades", vsym, start, end, known))
    for (d, h, path), raw in zip(hours_t, _prefetch([x[2] for x in hours_t], _reader(TRADE_COLS))):
        hs = datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc)
        tr = normalize_trades(raw)
        del raw
        chk = raw_hour_check("trades", tr, hs)
        _memlog("trades", hs, tr.height)
        stats["raw_hours"].append(chk)
        if tr.is_empty() or chk["bad_share"] > MAX_BAD_SHARE:
            continue                       # checkpoint 1 failed: treat the hour as missing
        present.add(hs)
        trade_bars.append(trades_to_bars(tr, cfg.bar_seconds, cfg.log_return_clip, prev_price))
        prev_price = float(tr["price"][-1])
        stats["trade_hours"] += 1
    if not trade_bars:
        raise FileNotFoundError(f"no raw trades for {venue} {symbol} in {start}..{end}")
    bars = regularize_bars(pl.concat(trade_bars), cfg.bar_seconds)
    feats = bars_to_features(bars, cfg)
    warm = max(seconds_to_bars(w, cfg.bar_seconds) for w in cfg.windows_s)
    feats = mark_trade_gaps(feats, present, cfg.bar_seconds, warm)

    if with_book:
        state = book_state or BookState()
        snaps0, gaps0, rows0 = state.n_snapshots, state.n_gaps, state.n_rows
        heals0, repairs0 = state.n_heals, state.n_repairs
        book_bars = []
        stats["book_hour_breaks"] = 0
        hours_b = list(raw_hours(root, ex, "orderbook", vsym, book_start or start, end, known))
        # order books: no prefetch (a busy hour is several GB as text); read + convert streaming
        for d, h, path in hours_b:
            hour_start = datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc)
            rows, n_tob = io.with_local_copy(path, lambda f: read_book_file(f, drop_tob=venue in DROP_TOB))
            if venue in SORT_BY_ID and rows.height and \
                    not rows["final_update_id"].drop_nulls().is_sorted():      # only sort when needed
                rows = rows.sort("final_update_id", maintain_order=True, nulls_last=True)
            stats["book_tob_snapshots_dropped"] = stats.get("book_tob_snapshots_dropped", 0) + n_tob
            chk = raw_hour_check("orderbook", rows, hour_start)
            stats["raw_hours"].append(chk)
            if chk["bad_share"] > MAX_BAD_SHARE:
                continue                     # checkpoint 1 failed: like a missing hour (break below)
            if state.expected_hour is not None and hour_start != state.expected_hour:
                state.valid = False          # an hour file is missing: the old book can't be trusted
                stats["book_hour_breaks"] += 1
            state.expected_hour = hour_start + timedelta(hours=1)
            opts = dict(heal_seconds=cfg.book_heal_seconds, repair=cfg.book_repair,
                        chain_mode=CHAIN_MODE.get(venue, 0))
            if rows.height > BIG_HOUR_ROWS:
                parts = []
                for q, piece in _quarters(rows, hour_start):
                    s0 = hour_start + timedelta(minutes=15 * q, seconds=sample_seconds)
                    ph, state = replay(piece, sample_seconds, start=s0, end=s0 + timedelta(minutes=15),
                                       state=state, **opts)
                    parts.append(ph)
                photos = pl.concat([p for p in parts if not p.is_empty()]) if any(not p.is_empty() for p in parts) \
                    else pl.DataFrame()
            else:
                photos, state = replay(rows, sample_seconds, start=hour_start + timedelta(seconds=sample_seconds),
                                       end=hour_start + timedelta(hours=1, seconds=sample_seconds), state=state,
                                       **opts)
            if photo_sink is not None and not photos.is_empty():
                photo_sink(photos)
            _memlog("orderbook", hour_start, rows.height,
                    f"levels {len(state.bids)}/{len(state.asks)} valid {state.valid} snaps {state.n_snapshots}")
            if not photos.is_empty():
                book_bars.append(photos_to_bars(photos, cfg.bar_seconds))
            stats["book_hours"] += 1
        stats.update(book_rows=state.n_rows - rows0, book_snapshots=state.n_snapshots - snaps0,
                     book_gaps=state.n_gaps - gaps0, book_heals=state.n_heals - heals0,
                     book_repairs=state.n_repairs - repairs0, _book_state=state)
        if book_bars:
            bb = pl.concat(book_bars, how="diagonal_relaxed").unique("time", keep="first").sort("time")
            feats = feats.join(bb, on="time", how="left")
            # checkpoint 2: a drifted book (phantom orders) shows up as a mid far from where trades print
            if "mid_last" in feats.columns and "close" in feats.columns:
                feats = feats.with_columns(((pl.col("mid_last") - pl.col("close")).abs() / pl.col("close") * 1e4)
                                           .alias("qc_mid_trade_gap_bps"))

    sid = series_id(venue, symbol)
    feats = feats.with_columns(pl.lit(sid).alias("asset"), pl.lit(venue).alias("venue"),
                               pl.lit(symbol).alias("symbol"))
    return feats, stats
