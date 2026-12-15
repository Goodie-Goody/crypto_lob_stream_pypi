"""Causal stress events and the v2 forecasting target.

Plain-English definition (all parameters live in ``EventConfig``):

1. Take a liquidity measure, e.g. ILLIQ over 300 s.
2. Its threshold at time t is a quantile (1st percentile for depth, which
   should not fall; 99th for spread, which should not rise) of
   that measure over the PAST lookback window only (e.g. the last 7 days),
   recomputed every ``refresh_minutes``. No future data, no full-sample fit.
3. A stress EVENT starts when the measure stays past its threshold for at
   least ``min_duration_minutes``, and at least ``cooldown_minutes`` have
   passed since the previous event ended.
4. TARGET at time t = 1 if an event STARTS in (t, t + horizon]. Rows already
   inside an event are set to null (you cannot forecast an onset you are in),
   and so are rows whose horizon runs past the end of the data.
"""

from __future__ import annotations

from datetime import timedelta

import numpy as np
import polars as pl

from crypto_lob_stream.features._maic.config import EventConfig
from crypto_lob_stream.features._maic.timegrid import episodes


def causal_threshold(times: np.ndarray, values: np.ndarray, quantile: float,
                     lookback_minutes: float, refresh_minutes: float = 60,
                     min_history: int = 100) -> np.ndarray:
    """Threshold for each row from values strictly BEFORE the last refresh point.

    ``times`` must be sorted (numpy datetime64). Each refresh point r uses the
    values with time in [r - lookback, r). Rows between refresh points reuse
    the latest threshold. NaN until ``min_history`` values exist.
    """
    t = times.astype("datetime64[s]").astype(np.int64)
    v = np.asarray(values, dtype=float)
    look, step = int(lookback_minutes * 60), int(refresh_minutes * 60)
    out = np.full(len(v), np.nan)
    if len(v) == 0:
        return out
    first = t[0] - (t[0] % step) + step
    refresh = np.arange(first, t[-1] + step, step)
    lo = np.searchsorted(t, refresh - look, side="left")
    hi = np.searchsorted(t, refresh, side="left")
    thr = np.full(len(refresh), np.nan)
    for k in range(len(refresh)):
        window = v[lo[k]:hi[k]]
        window = window[np.isfinite(window)]
        if len(window) >= min_history:
            thr[k] = np.quantile(window, quantile)
    idx = np.searchsorted(refresh, t, side="right") - 1   # latest refresh at or before t
    valid = idx >= 0
    out[valid] = thr[idx[valid]]
    return out


def detect_events(df: pl.DataFrame, cfg: EventConfig, bar_seconds: int,
                  refresh_minutes: float = 60, min_history: int = 100) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Returns (rows with threshold / above / in_event, table of events per asset)."""
    rows, events = [], []
    for part in df.partition_by("asset", maintain_order=True):
        part = part.sort("time")
        thr = causal_threshold(part["time"].to_numpy(), part[cfg.measure].to_numpy(),
                               cfg.quantile, cfg.lookback_minutes, refresh_minutes, min_history)
        cmp = (pl.col(cfg.measure) < pl.col("threshold")) if cfg.direction == "below" \
            else (pl.col(cfg.measure) > pl.col("threshold"))
        part = part.with_columns(pl.Series("threshold", thr)).with_columns(
            cmp.fill_null(False).alias("past_threshold")
        )
        eps = episodes(part, "past_threshold", bar_seconds=bar_seconds)
        eps = eps.filter(pl.col("duration_s") >= cfg.min_duration_minutes * 60).sort("start")
        # cooldown: drop a run that starts too soon after the previous kept event ended
        kept, last_end = [], None
        for r in eps.iter_rows(named=True):
            end = r["start"] + timedelta(seconds=float(r["duration_s"]))
            if last_end is None or (r["start"] - last_end).total_seconds() >= cfg.cooldown_minutes * 60:
                kept.append({"asset": r["asset"], "start": r["start"], "end": end,
                             "duration_s": r["duration_s"]})
                last_end = end
        ev = pl.DataFrame(kept, schema={"asset": pl.String, "start": part.schema["time"],
                                         "end": part.schema["time"], "duration_s": pl.Float64})
        in_event = np.zeros(part.height, dtype=bool)
        tt = part["time"].to_numpy()
        for s, e in zip(ev["start"].to_numpy(), ev["end"].to_numpy()):
            in_event |= (tt >= s) & (tt < e)
        rows.append(part.with_columns(pl.Series("in_event", in_event)))
        events.append(ev)
    return pl.concat(rows), pl.concat(events)


def onset_target(rows: pl.DataFrame, events: pl.DataFrame, horizon_minutes: float,
                 exclude_in_event: bool = True) -> pl.DataFrame:
    """Add ``target`` = 1 if an event starts in (t, t + horizon], per asset."""
    h = np.timedelta64(int(horizon_minutes * 60), "s")
    parts = []
    for part in rows.partition_by("asset", maintain_order=True):
        asset = part["asset"][0]
        starts = np.sort(events.filter(pl.col("asset") == asset)["start"].to_numpy())
        t = part["time"].to_numpy()
        if len(starts):
            idx = np.searchsorted(starts, t, side="right")      # first start strictly after t
            nxt = starts[np.minimum(idx, len(starts) - 1)]
            target = (idx < len(starts)) & (nxt <= t + h)
        else:
            target = np.zeros(len(t), dtype=bool)
        valid = t + h <= t[-1]                                  # horizon fully observed
        if exclude_in_event and "in_event" in part.columns:
            valid &= ~part["in_event"].to_numpy()
        tgt = np.where(valid, target.astype(float), np.nan)
        parts.append(part.with_columns(pl.Series("target", tgt).fill_nan(None).cast(pl.Int8)))
    return pl.concat(parts)


def build_event_labels(features: pl.DataFrame, cfg: EventConfig, bar_seconds: int,
                       refresh_minutes: float = 60, min_history: int = 100):
    rows, events = detect_events(features.select("time", "asset", cfg.measure), cfg, bar_seconds,
                                 refresh_minutes, min_history)
    labels = onset_target(rows, events, cfg.horizon_minutes)
    return labels.select("time", "asset", "threshold", "in_event", "target"), events


# --------------------------------------------------------------------------
# v2 study labels with gap rules (Step 6)
# --------------------------------------------------------------------------
#
# Words used below:
#   known      the measure can be trusted in this minute: the month is usable,
#              the book was valid for >= ``min_valid_frac`` of the minute, the
#              value exists, and the threshold has enough history.
#   candidate  a run of known minutes past the threshold.
#   event      a candidate lasting >= min_duration, starting >= cooldown after
#              the previous event ended. A run cut short by unknown minutes is
#              kept as an event too (it may have lasted longer).
#   clean      an event whose start we are sure of: the whole cooldown window
#              before it is known. Otherwise the start is "censored" (it may have
#              begun during the gap, or another event may have hidden in it).
#
# target(t) = 1   a clean event starts in (t, t + horizon]
#           = 0   every minute of (t, t + horizon] is known, no event starts there
#           = null otherwise, or t is inside a stress run, or the horizon runs
#             past the data.

def _runs(flag: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Start (inclusive) and end (exclusive) indices of True runs."""
    d = np.diff(np.concatenate([[0], flag.astype(np.int8), [0]]))
    return np.flatnonzero(d == 1), np.flatnonzero(d == -1)


def clock_profile(times: pl.Series, values: np.ndarray, bar_seconds: int = 60, days: int = 28,
                  min_days: int = 14) -> np.ndarray:
    """Typical value at this New York clock time: the median of the same NY minute
    on each of the previous ``days`` days (past only). ``times`` must be a
    complete regular grid. NaN when fewer than ``min_days`` values exist."""
    from crypto_lob_stream.features._maic.calendar import NY

    t = times if times.dtype.time_zone else times.dt.replace_time_zone("UTC")
    off = ((t.dt.convert_time_zone(NY).dt.replace_time_zone(None) - t.dt.replace_time_zone(None))
           .dt.total_seconds().to_numpy() // bar_seconds).astype(np.int64)
    n, per_day = len(values), 86400 // bar_seconds
    i = np.arange(n)
    stack = np.full((days, n), np.nan)
    for k in range(1, days + 1):
        j0 = i - k * per_day
        okj = j0 >= 0
        j = np.where(okj, j0 + off - off[np.clip(j0, 0, n - 1)], -1)   # same NY clock time
        okj &= (j >= 0) & (j < i)
        stack[k - 1, okj] = values[j[okj]]
    cnt = np.isfinite(stack).sum(0)
    with np.errstate(all="ignore"):
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            prof = np.nanmedian(stack, axis=0)
    prof[cnt < min_days] = np.nan
    return prof


def stress_labels(feats: pl.DataFrame, cfg: EventConfig, bar_seconds: int = 60,
                  usable_months: set[str] | None = None, min_valid_frac: float = 0.9,
                  min_history_bars: int = 3 * 1440, refresh_minutes: float = 60,
                  asset: str | None = None, adjust: str | None = None) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Labels for one series on a complete time grid. Returns (labels, events).
    ``adjust="clock"``: the measure is first divided by its usual level at this
    New York clock time (``clock_profile``), so stress means "unusually low for
    this time of day"."""
    asset = asset or (feats["asset"][0] if "asset" in feats.columns else "asset")
    f = feats.sort("time").unique("time", keep="last", maintain_order=True)
    grid = pl.DataFrame({"time": pl.datetime_range(f["time"].min(), f["time"].max(),
                                                    interval=f"{bar_seconds}s", eager=True,
                                                    time_unit=f.schema["time"].time_unit,
                                                    time_zone=f.schema["time"].time_zone)})
    keep = ["time", cfg.measure] + [c for c in ("qc_book_valid_frac",) if c in f.columns]
    g = grid.join(f.select(keep), on="time", how="left")
    n = g.height
    m = g[cfg.measure].cast(pl.Float64).fill_null(np.nan).to_numpy()
    ok = np.isfinite(m) & (m >= 0)
    if "qc_book_valid_frac" in g.columns:
        ok &= g["qc_book_valid_frac"].fill_null(0.0).to_numpy() >= min_valid_frac
    if usable_months is not None:
        # a bar labelled T covers (T - bar, T]: it belongs to the month of T - 1 µs
        ym = (g["time"] - timedelta(microseconds=1)).dt.strftime("%Y-%m").to_numpy()
        ok &= np.isin(ym, list(usable_months))
    if adjust == "clock":
        prof = clock_profile(g["time"], np.where(ok, m, np.nan), bar_seconds)
        with np.errstate(all="ignore"):
            m = m / prof
        ok &= np.isfinite(m)
    elif adjust is not None:
        raise ValueError(f"unknown adjust {adjust!r}")
    times = g["time"].dt.replace_time_zone(None).to_numpy()
    thr = causal_threshold(times, np.where(ok, m, np.nan), cfg.quantile, cfg.lookback_minutes,
                           refresh_minutes, min_history_bars)
    known = ok & np.isfinite(thr)
    if cfg.direction == "below":
        # A stress line of 0 (the past week's 1% lowest depth was an empty book, e.g. right
        # after the 10 Oct 2025 crash on Bybit SOL) makes "below the line" impossible:
        # the minute cannot be judged, so it is unknown, not calm.
        known &= thr > 0
    past = known & ((m < thr) if cfg.direction == "below" else (m > thr))

    min_bars = max(1, int(round(cfg.min_duration_minutes * 60 / bar_seconds)))
    cool = int(round(cfg.cooldown_minutes * 60 / bar_seconds))
    H = int(round(cfg.horizon_minutes * 60 / bar_seconds))
    unknown_cum = np.concatenate([[0], np.cumsum(~known)])      # unknown in [a, b) = cum[b] - cum[a]

    starts, ends = _runs(past)
    in_event = np.zeros(n, bool)
    clean_start = np.zeros(n, bool)
    cens_start = np.zeros(n, bool)
    ev, last_end = [], None
    gtimes = g["time"].to_list()
    for i, j in zip(starts.tolist(), ends.tolist()):
        cut_by_unknown = j >= n or not known[j]
        if (j - i) < min_bars and not cut_by_unknown:
            continue                                   # a blip, not an event
        in_event[i:j] = True                           # stressed now: nothing to forecast
        if last_end is not None and (i - last_end) < cool:
            last_end = j                               # continuation of the previous episode
            continue
        a = max(0, i - cool)
        censored = i - cool < 0 or (unknown_cum[i] - unknown_cum[a]) > 0
        (cens_start if censored else clean_start)[i] = True
        ev.append({"asset": asset, "start": gtimes[i],
                   "end": gtimes[j - 1] + timedelta(seconds=bar_seconds),
                   "duration_s": float((j - i) * bar_seconds),
                   "start_censored": bool(censored), "end_censored": bool(cut_by_unknown)})
        last_end = j

    # target: look at bars k+1 .. k+H
    cs = np.concatenate([[0], np.cumsum(clean_start)])
    zs = np.concatenate([[0], np.cumsum(cens_start)])
    k = np.arange(n)
    hi = np.minimum(k + H + 1, n)
    lo = np.minimum(k + 1, n)
    has_clean = (cs[hi] - cs[lo]) > 0
    has_cens = (zs[hi] - zs[lo]) > 0
    has_unknown = (unknown_cum[hi] - unknown_cum[lo]) > 0
    full = k + H < n
    tgt = np.where(has_clean, 1.0, np.where(has_unknown | has_cens, np.nan, 0.0))
    tgt[~full | in_event] = np.nan

    labels = g.select("time").with_columns(
        pl.lit(asset).alias("asset"),
        pl.Series("measure", m),
        pl.Series("threshold", thr),
        pl.Series("known", known),
        pl.Series("past_threshold", past),
        pl.Series("in_event", in_event),
        pl.Series("target", tgt).fill_nan(None).cast(pl.Int8),
    )
    tu, tz = f.schema["time"].time_unit, f.schema["time"].time_zone
    events = pl.DataFrame(ev, schema={"asset": pl.String, "start": pl.Datetime(tu, tz),
                                      "end": pl.Datetime(tu, tz), "duration_s": pl.Float64,
                                      "start_censored": pl.Boolean, "end_censored": pl.Boolean})
    return labels, events
