"""Fractional differencing (fixed-width window) and the ADF search for d.

v1 ran the ADF test on only the first ~11.6 days of one file per asset
(bug B7). ``find_min_d`` here samples evenly across the WHOLE series.
"""

from __future__ import annotations

import numpy as np
import polars as pl


def ffd_weights(d: float, threshold: float = 1e-4, max_len: int = 10_000) -> np.ndarray:
    w = [1.0]
    k = 1
    while k < max_len:
        nxt = -w[-1] * (d - k + 1) / k
        if abs(nxt) < threshold:
            break
        w.append(nxt)
        k += 1
    return np.array(w[::-1])  # oldest weight first


def frac_diff(x: np.ndarray, d: float, threshold: float = 1e-4) -> np.ndarray:
    """Fixed-width fractional difference. First len(w)-1 values are NaN (not enough history)."""
    w = ffd_weights(d, threshold)
    x = np.asarray(x, dtype=float)
    out = np.full_like(x, np.nan)
    width = len(w)
    if len(x) < width:
        return out
    out[width - 1:] = np.convolve(x, w[::-1], mode="valid")
    return out


def even_sample(x: np.ndarray, n: int) -> np.ndarray:
    x = np.asarray(x, dtype=float)
    x = x[np.isfinite(x)]
    if len(x) <= n:
        return x
    idx = np.linspace(0, len(x) - 1, n).astype(int)
    return x[idx]


def find_min_d(series: np.ndarray, grid=None, p_value: float = 0.05,
               sample_size: int = 20_000, threshold: float = 1e-4) -> float:
    """Smallest d whose fractionally differenced series passes ADF, using an
    evenly spaced sample across the full history."""
    from statsmodels.tsa.stattools import adfuller

    grid = grid if grid is not None else np.round(np.arange(0.0, 1.01, 0.1), 2)
    for d in grid:
        fd = frac_diff(series, d, threshold) if d > 0 else np.asarray(series, float)
        s = even_sample(fd, sample_size)
        if len(s) < 50:
            continue
        if adfuller(s, autolag="AIC")[1] < p_value:
            return float(d)
    return 1.0


def add_frac_diff_price(df: pl.DataFrame, d: float, col: str = "close",
                        out: str = "price_fd") -> pl.DataFrame:
    """Per-asset fractional difference of log price."""
    parts = []
    for part in df.partition_by("asset", maintain_order=True):
        lp = np.log(part[col].to_numpy())
        parts.append(part.with_columns(pl.Series(out, frac_diff(lp, d))))
    return pl.concat(parts)
