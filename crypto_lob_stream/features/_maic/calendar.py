"""Clock time in New York, and the scheduled windows where stress is predictable.

The stress-target sanity report (docs/DATA_REPORT.md, section 8c) found that
many events start at fixed New York clock times: ~17:44 every day (weekends
included) and 08:30 / 09:30-10:00 on weekdays (US data releases, US stock
open). A clock alone can forecast these, so results are also reported on
rows whose forecast window does not touch any scheduled window.

A window is (days, "HH:MM" start, "HH:MM" end) in New York time, end
exclusive; days is "daily" or "weekdays" (Mon-Fri).
"""

from __future__ import annotations

import numpy as np
import polars as pl

NY = "America/New_York"

DEFAULT_WINDOWS = [
    ["daily", "17:30", "18:00"],      # the 17:44 cluster
    ["weekdays", "08:25", "08:45"],   # US economic data, 08:30
    ["weekdays", "09:25", "10:10"],   # US stock open 09:30, data at 10:00
]


def ny_clock(times: pl.Series) -> tuple[np.ndarray, np.ndarray]:
    """(minute of day 0..1439, weekday 0=Mon..6=Sun) in New York time."""
    t = times
    if t.dtype.time_zone is None:
        t = t.dt.replace_time_zone("UTC")
    ny = t.dt.convert_time_zone(NY)
    minute = (ny.dt.hour().cast(pl.Int32) * 60 + ny.dt.minute().cast(pl.Int32)).to_numpy()
    weekday = (ny.dt.weekday().cast(pl.Int32) - 1).to_numpy()      # polars: Mon=1
    return minute, weekday


def _hm(s: str) -> int:
    h, m = s.split(":")
    return int(h) * 60 + int(m)


def in_windows(minute: np.ndarray, weekday: np.ndarray, windows=DEFAULT_WINDOWS) -> np.ndarray:
    out = np.zeros(len(minute), bool)
    for days, a, b in windows:
        hit = (minute >= _hm(a)) & (minute < _hm(b))
        if days == "weekdays":
            hit &= weekday < 5
        elif days != "daily":
            raise ValueError(f"window days must be 'daily' or 'weekdays', got {days!r}")
        out |= hit
    return out


def horizon_touches_windows(times: pl.Series, horizon_minutes: int,
                            windows=DEFAULT_WINDOWS) -> np.ndarray:
    """True for row t if any minute in (t, t + horizon] falls in a window.
    (A daylight-saving change inside the horizon is ignored: twice a year.)"""
    minute, weekday = ny_clock(times)
    out = np.zeros(len(minute), bool)
    for k in range(1, int(horizon_minutes) + 1):
        m = minute + k
        wd = np.where(m >= 1440, (weekday + 1) % 7, weekday)
        out |= in_windows(m % 1440, wd, windows)
    return out


def scheduled_events(events: pl.DataFrame, windows=DEFAULT_WINDOWS) -> np.ndarray:
    """True for events whose start lies in a window."""
    if events.height == 0:
        return np.zeros(0, bool)
    m, wd = ny_clock(events["start"])
    return in_windows(m, wd, windows)
