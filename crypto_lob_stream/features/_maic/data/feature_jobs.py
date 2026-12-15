"""Build features month by month, many series in parallel, resumable.

One job = one series (e.g. binance.BTCUSDT) x one calendar month. Months of
the same series run IN ORDER: each month starts from the order book exactly
as the previous month left it (saved as {data_root}/book_state/{series}/
{YYYY-MM}.npz), so a book anchored by one snapshot stays usable for as long
as its update ids keep chaining. Different series run in parallel. Trade
features use a one-day lead-in so rolling windows are warm on day 1; the very
first month (or one after a failed month) also replays that day of book.

A month is done when both its feature file and its book-state file exist, so
a re-run skips it. Each job returns one row of the quality report:
checkpoint 1 (raw hour checks, also stored per hour under quality/raw_hours)
and checkpoint 2 (book validity, crossed share, mid-vs-trade gap, depth
versus time since the last snapshot).
"""

from __future__ import annotations

import os
import time
import traceback
from datetime import date, datetime, timedelta, timezone

import polars as pl

from crypto_lob_stream.features._maic import io
from crypto_lob_stream.features._maic.config import FeatureConfig
from crypto_lob_stream.features._maic.data.cryptohftdata import VENUES, venue_symbol
from crypto_lob_stream.features._maic.data.series import build_series, split_series_id
from crypto_lob_stream.features._maic.features.book import BookState


def months_between(start: date, end: date) -> list[tuple[date, date, str]]:
    """[(first day, last day, 'YYYY-MM')] covering start..end, clipped to it."""
    out, m = [], date(start.year, start.month, 1)
    while m <= end:
        nxt = date(m.year + (m.month == 12), m.month % 12 + 1, 1)
        out.append((max(m, start), min(nxt - timedelta(days=1), end), m.strftime("%Y-%m")))
        m = nxt
    return out


def feature_path(data_root: str, features_dir: str, sid: str, ym: str) -> str:
    return io.join(data_root, features_dir, sid, f"{ym}.parquet")


class PhotoWriter:
    """Save per-second book photos as one file per day:
    {data_root}/photos/{series}/{YYYY-MM}/{YYYY-MM-DD}.parquet

    Only photos inside (lo, hi] are kept (the lead-in day belongs to the
    previous month). A photo at 00:00:00 summarises the second before
    midnight, so it goes in the previous day's file, like bars."""

    def __init__(self, data_root: str, sid: str, lo: datetime, hi: datetime):
        self.root, self.sid, self.lo, self.hi = data_root, sid, lo, hi
        self.day, self.parts, self.days_written = None, [], 0

    def __call__(self, ph: pl.DataFrame):
        ph = ph.filter((pl.col("time") > self.lo) & (pl.col("time") <= self.hi))
        if ph.is_empty():
            return
        ph = ph.with_columns((pl.col("time") - pl.duration(microseconds=1)).dt.date().alias("_day"))
        for (d,), part in ph.partition_by("_day", as_dict=True, maintain_order=True).items():
            if self.day is not None and d != self.day:
                self.flush()
            self.day = d
            self.parts.append(part.drop("_day"))

    def flush(self):
        if self.parts:
            df = pl.concat(self.parts)
            path = io.join(self.root, "photos", self.sid, self.day.strftime("%Y-%m"), f"{self.day:%Y-%m-%d}.parquet")
            io.write_parquet(df, path)
            self.days_written += 1
        self.parts = []


def state_path(data_root: str, sid: str, ym: str) -> str:
    return io.join(data_root, "book_state", sid, f"{ym}.npz")


def save_state(state: BookState, path: str) -> None:
    import io as _io
    import numpy as np
    bp = np.fromiter(state.bids.keys(), float); bq = np.fromiter(state.bids.values(), float)
    ap = np.fromiter(state.asks.keys(), float); aq = np.fromiter(state.asks.values(), float)
    bt = np.array([state.bids_t.get(p, -1) for p in bp.tolist()], dtype=np.int64)
    at = np.array([state.asks_t.get(p, -1) for p in ap.tolist()], dtype=np.int64)
    eh = -1 if state.expected_hour is None else int(state.expected_hour.timestamp() * 1e6)
    scal = np.array([int(state.valid), -1 if state.last_final_id is None else state.last_final_id,
                     state.n_snapshots, state.n_gaps, state.n_rows, state.last_snapshot_us, eh,
                     state.heal_until_us, state.n_repairs, state.n_heals], dtype=np.int64)
    buf = _io.BytesIO()
    np.savez(buf, bp=bp, bq=bq, ap=ap, aq=aq, bt=bt, at=at, scal=scal)
    io.write_bytes(buf.getvalue(), path)


def load_state(path: str) -> BookState:
    import io as _io
    import numpy as np
    z = np.load(_io.BytesIO(io.read_bytes(path)))
    s = z["scal"]
    extra = s[7:10].tolist() if len(s) >= 10 else [-1, 0, 0]
    bp, ap = z["bp"].tolist(), z["ap"].tolist()
    return BookState(bids=dict(zip(bp, z["bq"].tolist())), asks=dict(zip(ap, z["aq"].tolist())),
                     bids_t=dict(zip(bp, z["bt"].tolist())) if "bt" in z else {},
                     asks_t=dict(zip(ap, z["at"].tolist())) if "at" in z else {},
                     valid=bool(s[0]), last_final_id=None if s[1] == -1 else int(s[1]),
                     n_snapshots=int(s[2]), n_gaps=int(s[3]), n_rows=int(s[4]), last_snapshot_us=int(s[5]),
                     expected_hour=None if s[6] == -1 else datetime.fromtimestamp(s[6] / 1e6, tz=timezone.utc),
                     heal_until_us=int(extra[0]), n_repairs=int(extra[1]), n_heals=int(extra[2]))


def _mean(df: pl.DataFrame, col: str):
    return round(float(df[col].mean()), 4) if col in df.columns and df[col].len() and df[col].null_count() < df.height else None


def month_quality(feats: pl.DataFrame, stats: dict) -> dict:
    """One row of the quality report for one series-month."""
    q = {"bars": feats.height,
         "trades_present_share": _mean(feats, "qc_trades_present"),
         "trades_warm_share": _mean(feats, "qc_trades_warm"),
         "book_valid_frac_mean": _mean(feats, "qc_book_valid_frac"),
         "book_crossed_frac_mean": _mean(feats, "qc_book_crossed_frac"),
         "depth2_coverage_mean": _mean(feats, "qc_book_depth_2bps_coverage"),
         "depth2_null_share": round(float(feats["book_depth_2bps_min"].null_count() / max(feats.height, 1)), 4)
         if "book_depth_2bps_min" in feats.columns else None,
         "reach_bps_median": round(float(feats["qc_book_reach_bps_min"].median()), 3)
         if "qc_book_reach_bps_min" in feats.columns and feats["qc_book_reach_bps_min"].drop_nulls().len() else None,
         "spread_bps_median": round(float(feats["book_spread_bps_mean"].median()), 5)
         if "book_spread_bps_mean" in feats.columns and feats["book_spread_bps_mean"].drop_nulls().len() else None}
    # checkpoint 2: drift / phantom orders
    if "qc_mid_trade_gap_bps" in feats.columns and feats["qc_mid_trade_gap_bps"].drop_nulls().len():
        g = feats["qc_mid_trade_gap_bps"].drop_nulls()
        q.update(mid_trade_gap_bps_median=round(float(g.median()), 4),
                 mid_trade_gap_bps_p99=round(float(g.quantile(0.99)), 4),
                 mid_trade_gap_over_10bps_share=round(float((g > 10).mean()), 5))
    if "qc_book_snapshot_age_min" in feats.columns and "book_depth_2bps_min" in feats.columns:
        fresh = feats.filter(pl.col("qc_book_snapshot_age_min") < 60)["book_depth_2bps_min"].drop_nulls()
        old = feats.filter(pl.col("qc_book_snapshot_age_min") > 24 * 60)["book_depth_2bps_min"].drop_nulls()
        q.update(snapshot_age_min_median=round(float(feats["qc_book_snapshot_age_min"].median()), 1)
                 if feats["qc_book_snapshot_age_min"].drop_nulls().len() else None,
                 depth2_median_fresh_book=round(float(fresh.median()), 1) if fresh.len() else None,
                 depth2_median_book_over_1day=round(float(old.median()), 1) if old.len() else None)
    # checkpoint 1 summary (includes the lead-in day)
    raw = stats.get("raw_hours") or []
    if raw:
        q.update(raw_hours_checked=len(raw),
                 raw_hours_dropped=sum(r.get("bad_share", 0) > 0.05 for r in raw),
                 raw_hours_with_bad_rows=sum(r.get("bad_share", 0) > 0 for r in raw),
                 raw_backwards_share_max=max(r.get("backwards_share", 0) for r in raw),
                 raw_dup_trade_ids=sum(r.get("dup_trade_ids", 0) for r in raw))
    q.update({k: stats.get(k) for k in ("trade_hours", "book_hours", "book_hour_breaks", "book_gaps",
                                         "book_heals", "book_repairs", "book_tob_snapshots_dropped",
                                         "book_snapshots", "book_rows")})
    return q


def run_job(job: dict) -> dict:
    """Build and store one series-month. Never raises: errors come back in the result."""
    t0 = time.monotonic()
    sid, ym = job["sid"], job["ym"]
    kill = os.environ.get("MAIC_TEST_KILL_ONCE")        # tests only: "sid ym marker-file"
    if kill:
        k_sid, k_ym, marker = kill.split()
        if (k_sid, k_ym) == (sid, ym) and not os.path.exists(marker):
            open(marker, "w").close()
            os._exit(9)                                  # like being killed for memory
    out = {"sid": sid, "ym": ym, "status": "ok", "seconds": 0.0}
    try:
        venue, symbol = split_series_id(sid)
        ex = VENUES.get(venue, venue)
        vsym = venue_symbol(ex, symbol)
        raw = io.join(job["raw_root"], "raw", ex)
        known = io.list_all(io.join(raw, "trades", vsym)) | io.list_all(io.join(raw, "orderbook", vsym))
        first, last = date.fromisoformat(job["first"]), date.fromisoformat(job["last"])
        cfg = FeatureConfig(**job["features"])
        state_in = job.get("state_in")
        state = load_state(state_in) if state_in and io.exists(state_in) else None
        out["book_from"] = "previous month" if state is not None else "fresh (one-day lead-in)"
        lo = datetime(first.year, first.month, first.day, tzinfo=timezone.utc)
        hi = datetime(last.year, last.month, last.day, tzinfo=timezone.utc) + timedelta(days=1)
        photos = PhotoWriter(job["data_root"], sid, lo, hi) if job.get("save_photos", True) else None
        feats, stats = build_series(job["raw_root"], venue, symbol, first - timedelta(days=1), last, cfg,
                                    with_book=job["with_book"], known=known, book_state=state,
                                    book_start=first if state is not None else None, photo_sink=photos)
        if photos is not None:
            photos.flush()
            out["photo_days"] = photos.days_written
        # a bar is labelled by its END time: bar (T-1min, T] belongs to the month it covers,
        # so a month holds bars ending in (month start, month end]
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
            out.update(quality=month_quality(feats, stats))
    except FileNotFoundError as e:
        out.update(status="missing", detail=str(e))
    except Exception as e:  # noqa: BLE001 — report, keep the other jobs going
        out.update(status="error", detail=f"{type(e).__name__}: {e} | {traceback.format_exc(limit=3)[-400:]}")
    out["seconds"] = round(time.monotonic() - t0, 1)
    out["pid_rss_mb"] = _rss_mb()
    return out


def _rss_mb():
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmHWM:"):              # peak memory of this worker
                    return round(int(line.split()[1]) / 1024)
    except OSError:
        return None


def init_worker(threads: int = 1):
    """Runs at the start of every worker process.

    Asks Linux to kill this worker if the main process dies (e.g. `pkill -f
    02_build_features`): otherwise workers keep running as orphans, burning
    CPU and memory and writing results nobody is waiting for."""
    os.environ["POLARS_MAX_THREADS"] = str(threads)
    os.environ.setdefault("GCE_METADATA_MTLS_MODE", "none")
    try:
        import ctypes
        import signal
        ctypes.CDLL("libc.so.6", use_errno=True).prctl(1, signal.SIGKILL)   # PR_SET_PDEATHSIG
        if os.getppid() == 1:                                             # parent already gone
            os._exit(1)
    except OSError:
        pass
