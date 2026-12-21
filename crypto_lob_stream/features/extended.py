"""Feature builds for the venues outside the MAIC study: Binance, Bybit and OKX
perpetuals, Coinbase and Kraken.

The numbers come from the same code as the study's (``_maic``: book replay, bars,
windows), so a column means the same thing on every exchange. Added here:

1. Outages. Coinbase and Kraken have no sequence ids, so when the recorder was
   disconnected nothing in the updates says so and the old book would look valid
   until the next snapshot. A silence of 3+ seconds that ends with a fresh
   snapshot (a reconnect), or any silence of a minute or more, is marked as an outage:
   its seconds count as "book not valid" and give no numbers. (The dataset's daily
   coverage report uses 5 minutes. On 15 Dec 2026 ordinary quiet stretches lasted
   at most 6 s on every series but Kraken's, where all five went silent for
   minutes: that is not a calm market.) ``qc_book_outage_s`` = seconds
   of the bar inside an outage. The flag is set afterwards (you only know a
   silence was an outage once it ends), so it is a data-quality column, not a
   model input.
2. Perpetuals: funding, open interest and liquidations (see ``perps``).
"""

from __future__ import annotations

import time
import traceback
from datetime import date, datetime, timedelta, timezone

import numpy as np
import polars as pl

from ..venues import PERPS
from ._maic import io
from ._maic.config import FeatureConfig
from ._maic.data.cryptohftdata import VENUES, raw_hours, venue_symbol
from ._maic.data.feature_jobs import PhotoWriter, _rss_mb, load_state, month_quality, save_state
from ._maic.data.normalize import to_datetime_us
from ._maic.data.series import build_series, split_series_id
from ._maic.features.book import photos_to_bars
from .perps import add_perp_columns

SILENCE_MS = 3_000             # shortest silence looked at
OUTAGE_MS = 60_000             # a silence this long is an outage even without a snapshot after it
SNAPSHOT_AFTER_MS = 60_000     # a snapshot this soon after a silence ends marks a reconnect


def find_outages(paths: list[str], start_ms: int, end_ms: int) -> list[tuple[int, int]]:
    """[(last message before, first message after)] in ms, from hourly order-book files in order."""
    silences, snaps, prev = [], [], start_ms
    for p in paths:
        df = io.read_parquet(p, columns=["event_time", "event_type"])
        if df.is_empty():
            continue
        df = df.with_columns(to_datetime_us("event_time").dt.epoch("ms").alias("event_time"))
        snaps += df.filter(pl.col("event_type") == "snapshot")["event_time"].unique().to_list()
        t = df["event_time"].unique().sort().to_numpy()
        edges = np.concatenate([[prev], t])
        for i in np.flatnonzero(np.diff(edges) >= SILENCE_MS):
            silences.append((int(edges[i]), int(edges[i + 1])))
        prev = max(prev, int(t[-1]))
    if end_ms - prev >= OUTAGE_MS:
        silences.append((prev, end_ms))
    marks = np.array(sorted(snaps), dtype=np.int64)
    out = []
    for a, b in silences:
        i = int(np.searchsorted(marks, b))
        if b - a >= OUTAGE_MS or (i < len(marks) and marks[i] <= b + SNAPSHOT_AFTER_MS):
            out.append((a, b))
    return out


def in_outage(photos: pl.DataFrame, outages: list[tuple[int, int]], causal: bool = False) -> pl.Series:
    """A photo at t shows the book after the second (t - 1 s, t]. Inside an outage
    (a, b), seconds without any message show a book nobody was updating: not valid.

    An outage is only known afterwards (from how long the silence lasted, or the snapshot
    after it). ``causal=True`` marks only the seconds by which the silence had already
    lasted OUTAGE_MS, which is known at the time: use it for anything a model reads.
    The default marks the whole silence, for quality checks (qc_book_outage_s)."""
    if not outages:
        return pl.Series("_out", np.zeros(photos.height, bool))
    a = np.array([x[0] + (OUTAGE_MS if causal else 1000) for x in outages])
    b = np.array([x[1] for x in outages])
    t = photos["time"].dt.epoch("ms").to_numpy()
    i = np.searchsorted(a, t, side="right") - 1
    return pl.Series("_out", (i >= 0) & (t <= b[np.maximum(i, 0)]))


def _mark_outages(photos: pl.DataFrame, outages: list[tuple[int, int]]) -> pl.DataFrame:
    """Blank the seconds known at the time to be in an outage; ``_out`` keeps the whole
    outage, known afterwards, for qc_book_outage_s."""
    blank = in_outage(photos, outages, causal=True).alias("_blank")
    cols = [c for c in photos.columns if c not in ("time", "valid")]
    return photos.with_columns(in_outage(photos, outages), blank).with_columns(
        (pl.col("valid") & ~pl.col("_blank")).alias("valid"),
        *[pl.when(~pl.col("_blank")).then(pl.col(c)).alias(c) for c in cols]).drop("_blank")


def book_age(paths: list[str], ends_ms: np.ndarray) -> np.ndarray:
    """Seconds from the last order-book message strictly before each time in ``ends_ms``
    (sorted) to that time; NaN before the first message. Known at the time, unlike outages."""
    out = np.full(len(ends_ms), np.nan)
    last, k = None, 0
    for p in paths:
        t = io.read_parquet(p, columns=["event_time"])
        if t.is_empty():
            continue
        t = t.select(to_datetime_us("event_time").dt.epoch("ms")).to_series().unique().sort().to_numpy()
        while k < len(ends_ms) and ends_ms[k] <= t[-1]:
            i = int(np.searchsorted(t, ends_ms[k], side="left")) - 1
            prev = t[i] if i >= 0 else last
            if i >= 0 and last is not None:
                prev = max(prev, last)
            if prev is not None:
                out[k] = (ends_ms[k] - prev) / 1000
            k += 1
        last = int(t[-1]) if last is None else max(last, int(t[-1]))
    if last is not None:
        out[k:] = (ends_ms[k:] - last) / 1000
    return out


def _bars(photos: pl.DataFrame, bar_seconds: int) -> pl.DataFrame:
    end = (pl.col("time") - timedelta(microseconds=1)).dt.truncate(f"{bar_seconds}s") + timedelta(seconds=bar_seconds)
    secs = photos.group_by(end.alias("time")).agg(pl.col("_out").sum().cast(pl.Float64).alias("qc_book_outage_s"))
    return photos_to_bars(photos.drop("_out"), bar_seconds).join(secs, on="time", how="left")


def run_job(job: dict) -> dict:
    """One series-month; same contract as ``_maic.data.feature_jobs.run_job``."""
    t0 = time.monotonic()
    sid, ym = job["sid"], job["ym"]
    out = {"sid": sid, "ym": ym, "status": "ok", "seconds": 0.0}
    try:
        venue, symbol = split_series_id(sid)
        vsym = venue_symbol(venue, symbol)
        raw = io.join(job["raw_root"], "raw", venue)
        known = io.list_all(io.join(raw, "trades", vsym)) | io.list_all(io.join(raw, "orderbook", vsym))
        first, last = date.fromisoformat(job["first"]), date.fromisoformat(job["last"])
        lead = first - timedelta(days=1)
        cfg = FeatureConfig(**job["features"])
        state = load_state(job["state_in"]) if job.get("state_in") and io.exists(job["state_in"]) else None
        out["book_from"] = "previous month" if state is not None else "fresh (one-day lead-in)"
        lo = datetime(first.year, first.month, first.day, tzinfo=timezone.utc)
        hi = datetime(last.year, last.month, last.day, tzinfo=timezone.utc) + timedelta(days=1)
        writer = PhotoWriter(job["data_root"], sid, lo, hi) if job.get("save_photos") else None
        outages, book_bars = [], []
        if job["with_book"]:
            # the day after too: a reconnect just after midnight shows the silence before it was an outage
            files = [p for _, _, p in raw_hours(job["raw_root"], venue, "orderbook", vsym, lead,
                                                last + timedelta(days=1), known)]
            # end at midnight still: a silence running into a day with no files yet is not an outage
            outages = find_outages(files, int(lo.timestamp() * 1000) - 86_400_000, int(hi.timestamp() * 1000))

        def sink(photos):
            photos = _mark_outages(photos, outages)
            book_bars.append(_bars(photos, cfg.bar_seconds))
            if writer is not None:
                writer(photos.drop("_out"))

        feats, stats = build_series(job["raw_root"], venue, symbol, lead, last, cfg, with_book=job["with_book"],
                                    known=known, book_state=state, book_start=first if state is not None else None,
                                    photo_sink=sink)
        if writer is not None:
            writer.flush()
            out["photo_days"] = writer.days_written
        if book_bars:                      # same columns as build_series made, with outages taken out
            bb = pl.concat(book_bars, how="diagonal_relaxed").unique("time", keep="first").sort("time")
            order = feats.columns
            feats = feats.drop([c for c in bb.columns if c != "time" and c in order]).join(bb, on="time", how="left")
            feats = feats.with_columns(((pl.col("mid_last") - pl.col("close")).abs() / pl.col("close") * 1e4)
                                       .alias("qc_mid_trade_gap_bps"))
            # a bar the book files don't reach at all (a missing hour) was lost whole
            feats = feats.select(order + ["qc_book_outage_s"]).with_columns(
                pl.col("qc_book_outage_s").fill_null(float(cfg.bar_seconds)))
        elif job["with_book"]:             # not one book hour in the month: all of it was lost
            feats = feats.with_columns(pl.lit(float(cfg.bar_seconds)).alias("qc_book_outage_s"))
        if venue in PERPS:
            feats = add_perp_columns(feats, job["raw_root"], venue, vsym, lead, last, cfg.bar_seconds, cfg.windows_s)
        feats = feats.filter((pl.col("time") > lo) & (pl.col("time") <= hi))
        if feats.is_empty():
            out.update(status="missing", detail="no bars in this month")
        else:
            io.write_parquet(feats, job["out"])
            if stats.get("raw_hours"):
                io.write_parquet(pl.DataFrame(stats["raw_hours"], infer_schema_length=None),
                                 io.join(job["data_root"], "quality", "raw_hours", sid, f"{ym}.parquet"))
            if job.get("state_out") and stats.get("_book_state") is not None:
                save_state(stats["_book_state"], job["state_out"])    # written last: marks the month done
            q = month_quality(feats, stats)
            if "qc_book_outage_s" in feats.columns:
                q["book_outage_s"] = float(feats["qc_book_outage_s"].sum() or 0)
            out.update(quality=q)
    except FileNotFoundError as e:
        out.update(status="missing", detail=str(e))
    except Exception as e:  # noqa: BLE001 — report, keep the other jobs going
        out.update(status="error", detail=f"{type(e).__name__}: {e} | {traceback.format_exc(limit=3)[-400:]}")
    out["seconds"] = round(time.monotonic() - t0, 1)
    out["pid_rss_mb"] = _rss_mb()
    return out


def extra_path(data_root: str, sid: str, ym: str) -> str:
    return io.join(data_root, "extra_state", sid, f"{ym}.parquet")


def add_extra(job: dict, result: dict) -> dict:
    """Add the ``extra`` columns to a month that ``run_job`` just wrote. The file
    under extra_state/ is written last: without it the month is not finished."""
    from .extra import EMPTY_TAIL, NoBook, build_extra
    t0 = time.monotonic()
    sid, ym = job["sid"], job["ym"]
    try:
        venue, symbol = split_series_id(sid)
        ex = VENUES.get(venue, venue)
        vsym = venue_symbol(ex, symbol)
        raw = io.join(job["raw_root"], "raw", ex)
        known = io.list_all(io.join(raw, "trades", vsym)) | io.list_all(io.join(raw, "orderbook", vsym))
        first, last = date.fromisoformat(job["first"]), date.fromisoformat(job["last"])
        cfg = FeatureConfig(**job["features"])
        state = load_state(job["state_in"]) if job.get("state_in") and io.exists(job["state_in"]) else None
        prev = extra_path(job["data_root"], sid, job["prev_ym"])
        tail = io.read_parquet(prev) if state is not None and io.exists(prev) else None
        lead = first - timedelta(days=1)
        ms = lambda d: int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp() * 1000)  # noqa: E731
        files = [p for _, _, p in raw_hours(job["raw_root"], ex, "orderbook", vsym, lead, last + timedelta(days=1), known)]
        outages = find_outages(files, ms(lead), ms(last + timedelta(days=1)))
        try:
            cols, tail = build_extra(job["raw_root"], venue, vsym, first, last, cfg, known, state, outages, tail)
        except NoBook as e:
            # trades but no order book this month: the extra columns are empty, the month is
            # still finished, and later months go on (from a fresh lead-in, as tail is empty)
            from .extra import columns
            cols = pl.DataFrame({"time": io.read_parquet(job["out"])["time"]}).with_columns(
                [pl.lit(None, pl.Float64).alias(c) for c in columns(cfg.windows_s)])
            tail = pl.DataFrame(schema=EMPTY_TAIL)
            result["detail"] = f"extra columns empty: {e}"
        feats = io.read_parquet(job["out"]).sort("time")
        if "qc_book_outage_s" not in feats.columns:
            secs = pl.DataFrame({"time": pl.datetime_range(feats["time"][0] - timedelta(seconds=cfg.bar_seconds - 1),
                                                           feats["time"][-1], "1s", eager=True)})
            secs = secs.with_columns(in_outage(secs, outages))
            bar = (pl.col("time") - timedelta(microseconds=1)).dt.truncate(f"{cfg.bar_seconds}s") \
                + timedelta(seconds=cfg.bar_seconds)
            feats = feats.join(secs.group_by(bar.alias("time")).agg(
                pl.col("_out").sum().cast(pl.Float64).alias("qc_book_outage_s")), on="time", how="left")
        feats = feats.join(cols, on="time", how="left").sort("time")
        feats = feats.with_columns(pl.Series("book_age_s", book_age(files, feats["time"].dt.epoch("ms").to_numpy()))
                                   .fill_nan(None))
        if "qc_trades_present" in feats.columns:
            # like the study's trade columns: no trade file for the hour means unknown, not zero
            trade_cols = [c for c in feats.columns if c.startswith(("eff_spread_bps", "trade_gap_cv_"))]
            feats = feats.with_columns([pl.when(pl.col("qc_trades_present")).then(pl.col(c)).alias(c)
                                        for c in trade_cols])
        io.write_parquet(feats, job["out"])
        io.write_parquet(tail, prev.replace(f"{job['prev_ym']}.parquet", f"{ym}.parquet"))
    except Exception as e:  # noqa: BLE001 — report, keep the other jobs going
        result.update(status="error", detail=f"extra columns: {type(e).__name__}: {e} | {traceback.format_exc(limit=3)[-400:]}")
    result["seconds"] = round(result["seconds"] + time.monotonic() - t0, 1)
    result["pid_rss_mb"] = _rss_mb()
    return result
