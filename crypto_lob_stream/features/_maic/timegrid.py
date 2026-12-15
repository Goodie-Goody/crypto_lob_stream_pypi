"""Time maths in one place.

Bug B1 in v1: features were built on a 10-second grid but many scripts
assumed one row = 300 seconds (embargo, warning continuity, drawdown
look-back, episode durations). Here every conversion goes through
``bar_seconds`` and every duration is measured from timestamps.
"""

from __future__ import annotations

import math

import polars as pl


def parse_window_months(start_ym: str, end_ym: str) -> list[tuple[int, int]]:
    """Inclusive list of (year, month) between 'YYYY-MM' strings.

    v1 defined this function 12 separate times; this is the only copy now.
    """
    sy, sm = int(start_ym[:4]), int(start_ym[5:7])
    ey, em = int(end_ym[:4]), int(end_ym[5:7])
    if (sy, sm) > (ey, em):
        raise ValueError(f"start {start_ym} is after end {end_ym}")
    out, y, m = [], sy, sm
    while (y, m) <= (ey, em):
        out.append((y, m))
        m += 1
        if m > 12:
            m, y = 1, y + 1
    return out


def seconds_to_bars(seconds: float, bar_seconds: int) -> int:
    """How many bars cover at least ``seconds``. Always >= 1."""
    if bar_seconds <= 0:
        raise ValueError("bar_seconds must be positive")
    return max(1, math.ceil(seconds / bar_seconds))


def minutes_to_bars(minutes: float, bar_seconds: int) -> int:
    return seconds_to_bars(minutes * 60, bar_seconds)


def assert_regular_grid(df: pl.DataFrame, bar_seconds: int, time_col: str = "time",
                        by: str | None = "asset") -> None:
    """Raise if consecutive rows (within each asset) are not exactly ``bar_seconds`` apart."""
    groups = df.partition_by(by, maintain_order=True) if by and by in df.columns else [df]
    for g in groups:
        if g.height < 2:
            continue
        diffs = g.sort(time_col)[time_col].diff().drop_nulls().dt.total_seconds().unique()
        if diffs.len() != 1 or diffs[0] != bar_seconds:
            raise AssertionError(
                f"time grid is not regular at {bar_seconds}s: found spacings {diffs.to_list()[:5]}"
            )


def infer_bar_seconds(df: pl.DataFrame, time_col: str = "time", by: str | None = "asset") -> int:
    """Most common spacing between consecutive rows within an asset, in seconds."""
    g = df.partition_by(by, maintain_order=True)[0] if by and by in df.columns else df
    d = g.sort(time_col)[time_col].diff().drop_nulls().dt.total_seconds()
    return int(d.mode().sort()[0])


def episodes(df: pl.DataFrame, flag_col: str, time_col: str = "time",
             by: str | None = "asset", bar_seconds: int | None = None) -> pl.DataFrame:
    """Contiguous runs where ``flag_col`` is true, with durations from timestamps.

    Duration = last_time - first_time + one bar. A run is broken by a gap in
    the time grid as well as by the flag turning off, so episodes never
    silently span missing data (v1 counted rows and multiplied by 5 minutes).
    """
    keys = [by] if by and by in df.columns else []
    d = df.sort(keys + [time_col])
    if bar_seconds is None:
        bar_seconds = infer_bar_seconds(d, time_col, by)
    gap = pl.duration(seconds=bar_seconds)
    flag = pl.col(flag_col).cast(pl.Boolean)
    prev_flag = flag.shift(1).over(keys) if keys else flag.shift(1)
    prev_time = pl.col(time_col).shift(1).over(keys) if keys else pl.col(time_col).shift(1)
    start = flag & (prev_flag.is_null() | ~prev_flag | ((pl.col(time_col) - prev_time) != gap))
    d = d.with_columns(start.fill_null(False).alias("_start"))
    run_id = pl.col("_start").cast(pl.Int64).cum_sum()
    d = d.with_columns((run_id.over(keys) if keys else run_id).alias("_run")).filter(flag)
    out = d.group_by(keys + ["_run"], maintain_order=True).agg(
        pl.col(time_col).min().alias("start"),
        pl.col(time_col).max().alias("last"),
        pl.len().alias("n_bars"),
    )
    return out.with_columns(
        ((pl.col("last") - pl.col("start")).dt.total_seconds() + bar_seconds).alias("duration_s")
    ).with_columns((pl.col("duration_s") / 3600).alias("duration_hours")).drop("_run", "last")
