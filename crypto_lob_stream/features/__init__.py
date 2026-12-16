"""Order-book and trade features, and liquidity-stress events, from your captures.

This is the feature pipeline of the MAIC liquidity-stress study
(github.com/Goodie-Goody/maic), copied unchanged into ``_maic`` so it runs
without a MAIC checkout. With the default settings it gives the paper's
features: one row per minute per series, with order-book depth within 2/5/10
bps, spread, imbalance, realised volatility, order-flow imbalance, trade
counts and sizes over 60 s / 5 min / 15 min windows, plus quality columns
(``qc_*``) saying how far each minute's book can be trusted.

    from datetime import date
    from crypto_lob_stream.export import run_export
    from crypto_lob_stream.features import build_features, read_features, stress_events

    run_export("./data", "./work", ["binance.BTCUSDT"], date(2026, 12, 1), date(2026, 12, 13))
    build_features("./work", "./work", ["binance.BTCUSDT"], date(2026, 12, 1), date(2026, 12, 13))
    feats = read_features("./work", "binance.BTCUSDT")
    labels, events = stress_events(feats)

The CLI does all three: ``crypto-lob-stream features --src ./data --out ./work ...``.

Books are rebuilt month by month in order, each month starting from the book
the previous month ended with (saved under ``book_state/``), so a re-run skips
finished months and a later run extends them.

Every exchange the package records works: spot Binance, Bybit, OKX, Coinbase and
Kraken, and Binance, Bybit and OKX perpetuals, for any symbol. Spot Binance, Bybit
and OKX are the MAIC study's venues and give exactly its columns. The others give
the same columns, and perpetuals also funding, open interest and liquidations (see
``perps``). On every exchange further columns follow the study's: order-book
order-flow imbalance, depth per side, the cost of trading a given size and more
(see ``extra``). ``extra=False`` leaves them out.

Needs: pip install "crypto-lob-stream[features]" (polars, numpy, numba).
"""

from __future__ import annotations

import os
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict
from datetime import date, timedelta
from multiprocessing import get_context
from typing import Callable, Iterable

from ..venues import SPOT_PAPER, canonical_series
from ._maic.config import EventConfig, FeatureConfig

# The MAIC paper's settings (configs/v2_base.yaml): one-minute bars; windows of
# 60 s, 5 min and 15 min. A stress event is 2-bp depth below its past-week 1st
# percentile for at least 2 minutes, with 60 minutes between events.
PAPER_FEATURES = FeatureConfig(bar_seconds=60, windows_s=(60, 300, 900))
PAPER_EVENTS = EventConfig(measure="book_depth_2bps_min", direction="below", quantile=0.01,
                           lookback_minutes=7 * 24 * 60, min_duration_minutes=2,
                           cooldown_minutes=60, horizon_minutes=30)

__all__ = ["FeatureConfig", "EventConfig", "PAPER_FEATURES", "PAPER_EVENTS",
           "build_features", "read_features", "stress_events"]


def _jobs_for_series(sid: str, raw_root: str, out_root: str, months, cfg: FeatureConfig,
                     have: set, overwrite: bool, with_book: bool, save_photos: bool, extra: bool = False) -> list[dict]:
    """Same job list as MAIC's pipeline/02_build_features.py for one series."""
    from ._maic.data.feature_jobs import feature_path, state_path
    from .extended import extra_path
    feat_cfg = {**asdict(cfg), "windows_s": list(cfg.windows_s)}
    jobs = []
    for i, (first, last, ym) in enumerate(months):
        out = feature_path(out_root, "features", sid, ym)
        done = out in have and (not with_book or state_path(out_root, sid, ym) in have) \
            and (not extra or extra_path(out_root, sid, ym) in have)
        if done and not overwrite and not jobs:
            continue                          # only skip a finished prefix: later months need its book
        prev_ym = months[i - 1][2] if i else (date(first.year, first.month, 1) - timedelta(days=1)).strftime("%Y-%m")
        jobs.append({"sid": sid, "ym": ym, "first": first.isoformat(), "last": last.isoformat(),
                     "raw_root": raw_root, "data_root": out_root, "out": out,
                     "extra": extra, "prev_ym": prev_ym, "with_book": with_book, "features": feat_cfg, "save_photos": save_photos,
                     "state_in": state_path(out_root, sid, prev_ym) if with_book else None,
                     "state_out": state_path(out_root, sid, ym) if with_book else None})
    return jobs


def _run_series(jobs: list[dict]) -> list[dict]:
    """Months of one series, in order (each continues the previous month's book)."""
    from ._maic.data.feature_jobs import run_job as study_job
    from .extended import add_extra, run_job as extended_job
    os.environ.setdefault("POLARS_MAX_THREADS", "1")
    out = []
    for job in jobs:
        r = (study_job if job["sid"].partition(".")[0] in SPOT_PAPER else extended_job)(job)
        if job["extra"] and r["status"] == "ok":
            r = add_extra(job, r)
        out.append(r)
        if r["status"] == "error":
            break                             # later months would start from a missing book
    return out


def build_features(raw_root: str, out_root: str, series: Iterable[str], start: date, end: date,
                   config: FeatureConfig = PAPER_FEATURES, workers: int = 1, overwrite: bool = False,
                   with_book: bool = True, save_photos: bool = False, extra: bool = True,
                   log: Callable[[str], None] | None = print) -> list[dict]:
    """Build features for each series from exported raw files (``raw_root/raw/...``,
    see ``crypto_lob_stream.export``) into ``out_root/features/{series}/{YYYY-MM}.parquet``.

    One result per series-month: status ("ok", "missing" or "error"), seconds and,
    when ok, a quality summary (bars, book valid share, crossed share, mid-vs-trade
    gap, gaps healed...). Series run in parallel on ``workers`` processes.
    ``save_photos=True`` also stores per-second book photos (large). ``extra=False``
    leaves out the columns added in 0.12.0 (``features.extra``), which for spot
    Binance, Bybit and OKX gives the MAIC study's table and nothing else."""
    from ._maic import io
    from ._maic.data.feature_jobs import months_between
    series = list(dict.fromkeys(canonical_series(s) for s in series))
    months = months_between(start, end)
    have = io.list_all(io.join(out_root, "features")) | io.list_all(io.join(out_root, "book_state")) \
        | io.list_all(io.join(out_root, "extra_state"))
    extra = extra and with_book
    todo = {s: _jobs_for_series(s, raw_root, out_root, months, config, have, overwrite, with_book, save_photos, extra)
            for s in series}
    todo = {s: j for s, j in todo.items() if j}
    results = []

    def report(rs):
        for r in rs:
            results.append(r)
            if log:
                q = r.get("quality") or {}
                log(f"{r['sid']:<16} {r['ym']}  {r['status']:<7} {q.get('bars', 0):>7,} bars  "
                    f"book valid {q.get('book_valid_frac_mean')}  gaps {q.get('book_gaps')} "
                    f"healed {q.get('book_heals')}  {r['seconds']:.0f}s"
                    + (f"  {r.get('detail', '')[:200]}" if r["status"] != "ok" else ""))

    if workers <= 1 or len(todo) <= 1:
        for jobs in todo.values():
            report(_run_series(jobs))
    else:
        # spawn, not fork: forked workers can inherit polars thread locks and hang
        with ProcessPoolExecutor(min(workers, len(todo)), mp_context=get_context("spawn")) as pool:
            for f in as_completed([pool.submit(_run_series, j) for j in todo.values()]):
                report(f.result())
    return results


def read_features(out_root: str, series: str, columns: list[str] | None = None):
    """All months built for one series, as one polars DataFrame sorted by time."""
    import polars as pl

    from ._maic import io
    series = canonical_series(series)
    paths = sorted(p for p in io.list_all(io.join(out_root, "features", series)) if p.endswith(".parquet"))
    if not paths:
        raise FileNotFoundError(f"no features for {series} under {out_root}/features")
    return pl.concat([io.read_parquet(p, columns=columns) for p in paths], how="diagonal_relaxed").sort("time")


def stress_events(features, config: EventConfig = PAPER_EVENTS, bar_seconds: int = 60,
                  asset: str | None = None, adjust: str | None = None):
    """Causal liquidity-stress events for one series. Returns (labels, events).

    labels: one row per bar with the threshold (past-only quantile of the
    measure), ``in_event``, ``known`` and ``target`` (1 if an event starts in the
    next ``horizon_minutes``). events: one row per event with start, end and
    duration. Needs at least 3 days of history before thresholds exist, and the
    default 7-day lookback to match the paper. ``adjust="clock"`` compares each
    minute with its usual level at that New York clock time."""
    from ._maic.labels.events import stress_labels
    return stress_labels(features, config, bar_seconds, usable_months=None, asset=asset, adjust=adjust)
