"""Trades -> fixed bars -> rolling microstructure features.

Two steps:

1. ``trades_to_bars``: aggregate raw trades into bars of ``bar_seconds``
   (default 10 s), fill empty bars (zero volume, carried price) so the grid
   is perfectly regular.
2. ``bars_to_features``: rolling windows given in SECONDS (10 s, 60 s, 300 s)
   are converted to bar counts with ``bar_seconds``. A window's value at
   time t uses only bars ending at or before t (causal), and is null until
   the window is full.

Column names say the window in seconds, e.g. ``RV_300s`` = realised
volatility over the last 300 seconds, recomputed every bar.
"""

from __future__ import annotations

import numpy as np
import polars as pl

from crypto_lob_stream.features._maic.config import FeatureConfig
from crypto_lob_stream.features._maic.timegrid import seconds_to_bars

EPS = 1e-8
TRADE_COLUMNS = {"time", "price", "qty", "is_buyer_maker"}


def trades_to_bars(trades: pl.DataFrame | pl.LazyFrame, bar_seconds: int = 10,
                   clip: float = 0.5, prev_price: float | None = None) -> pl.DataFrame:
    """``prev_price``: last trade price of the previous chunk, so the first
    return of this chunk is measured correctly when data arrives hour by hour."""
    lf = trades.lazy() if isinstance(trades, pl.DataFrame) else trades
    missing = TRADE_COLUMNS - set(lf.collect_schema().names())
    if missing:
        raise ValueError(f"trades are missing columns: {sorted(missing)}")
    buy = ~pl.col("is_buyer_maker")
    lf = lf.sort("time").with_columns(
        pl.when(buy).then(pl.col("qty")).otherwise(0.0).alias("v_buy"),
        pl.when(~buy).then(pl.col("qty")).otherwise(0.0).alias("v_sell"),
        buy.cast(pl.Int64).alias("n_buy"),
        (~buy).cast(pl.Int64).alias("n_sell"),
        pl.col("price").log().diff()
        .fill_null(pl.col("price").log().first() - (float(np.log(prev_price)) if prev_price else pl.col("price").log().first()))
        .clip(-clip, clip).alias("r"),
    )
    every = f"{bar_seconds}s"
    bars = lf.group_by_dynamic("time", every=every, closed="left", label="left").agg(
        pl.col("v_buy").sum(), pl.col("v_sell").sum(),
        pl.col("n_buy").sum(), pl.col("n_sell").sum(),
        pl.col("qty").sum().alias("volume"),
        (pl.col("qty") ** 2).sum().alias("sum_sq_qty"),
        (pl.col("price") * pl.col("qty")).sum().alias("quote_volume"),
        (pl.col("r") ** 2).sum().alias("sum_sq_r"),
        pl.col("r").abs().sum().alias("sum_abs_r"),
        pl.col("price").last().alias("close"),
    ).collect()
    zero_cols = ["v_buy", "v_sell", "n_buy", "n_sell", "volume", "sum_sq_qty",
                 "quote_volume", "sum_sq_r", "sum_abs_r"]
    bars = bars.upsample(time_column="time", every=every).with_columns(
        [pl.col(c).fill_null(0) for c in zero_cols] + [pl.col("close").forward_fill()]
    )
    # Bar timestamp = bar START. Shift to bar END so a row at time t only contains trades before t.
    return bars.with_columns(pl.col("time") + pl.duration(seconds=bar_seconds))


BAR_SUM_COLUMNS = ["v_buy", "v_sell", "n_buy", "n_sell", "volume", "sum_sq_qty",
                   "quote_volume", "sum_sq_r", "sum_abs_r"]


def regularize_bars(bars: pl.DataFrame, bar_seconds: int) -> pl.DataFrame:
    """Merge bars built from separate chunks (hour files can overlap at their
    edges), then fill every missing bar: zero volume, price carried forward."""
    merged = bars.sort("time", maintain_order=True).group_by("time", maintain_order=True).agg(
        [pl.col(c).sum() for c in BAR_SUM_COLUMNS] + [pl.col("close").drop_nulls().last()]
    ).sort("time")
    return merged.upsample(time_column="time", every=f"{bar_seconds}s").with_columns(
        [pl.col(c).fill_null(0) for c in BAR_SUM_COLUMNS] + [pl.col("close").forward_fill()]
    )


def bars_to_features(bars: pl.DataFrame, cfg: FeatureConfig | None = None) -> pl.DataFrame:
    cfg = cfg or FeatureConfig()
    b = cfg.bar_seconds
    df = bars.with_columns(
        pl.col("close").log().diff().fill_null(0.0).alias("ret_bar"),
        (pl.col("v_buy") - pl.col("v_sell")).alias("sv_bar"),
    )
    exprs = []
    for w_s in cfg.windows_s:
        n = seconds_to_bars(w_s, b)
        name = f"{w_s}s"
        # rolling sums of non-negative quantities, floored at 0: a running sum that
        # adds and subtracts can leave a tiny negative remainder after a huge
        # value leaves the window (seen as size_HHI < 0 in the Dec 2026 checks)
        s = lambda c: pl.col(c).rolling_sum(window_size=n).clip(lower_bound=0)  # noqa: E731
        vb, vs, nb, ns = s("v_buy"), s("v_sell"), s("n_buy"), s("n_sell")
        vol, quote = s("volume"), s("quote_volume")
        vwap = quote / (vol + EPS)
        exprs += [
            ((vb - vs) / (vb + vs + EPS)).alias(f"OFI_{name}"),
            ((nb - ns) / (nb + ns + EPS)).alias(f"TCI_{name}"),
            ((nb + ns) / w_s).alias(f"intensity_{name}"),
            s("sum_sq_r").sqrt().alias(f"RV_{name}"),
            (s("sum_abs_r") / (vol + EPS)).alias(f"ILLIQ_{name}"),
            vwap.alias(f"VWAP_{name}"),
            ((pl.col("close") - vwap) / (vwap + EPS)).alias(f"VWAP_dev_{name}"),
        ]
        if cfg.include_size_hhi:
            exprs.append((s("sum_sq_qty") / (vol ** 2 + EPS)).clip(0.0, 1.0).alias(f"size_HHI_{name}"))
        if n >= 3:
            m = lambda e: e.rolling_mean(window_size=n)  # noqa: E731
            r, sv = pl.col("ret_bar"), pl.col("sv_bar")
            cov = m(r * sv) - m(r) * m(sv)
            var = m(sv * sv) - m(sv) ** 2
            exprs.append(
                pl.when(var > EPS).then(cov / var).otherwise(0.0).alias(f"Kyle_lambda_{name}")
            )
    return df.with_columns(exprs)


def build_features(trades: pl.DataFrame | pl.LazyFrame, asset: str,
                   cfg: FeatureConfig | None = None) -> pl.DataFrame:
    cfg = cfg or FeatureConfig()
    bars = trades_to_bars(trades, cfg.bar_seconds, cfg.log_return_clip)
    feats = bars_to_features(bars, cfg)
    return feats.with_columns(pl.lit(asset).alias("asset"))


BANNED_PREFIXES_DEFAULT = ("VWAP_",)  # price levels: non-stationary and asset-specific
NON_FEATURE_COLUMNS = {"time", "asset", "venue", "symbol", "close", "mid_last", "label", "target",
                       "v_buy", "v_sell", "n_buy", "n_sell", "quote_volume", "sum_sq_qty",
                       "sum_sq_r", "sum_abs_r"}
NON_FEATURE_PREFIXES = ("qc_",)   # data-quality flags


def model_feature_columns(df: pl.DataFrame, drop_prefixes=BANNED_PREFIXES_DEFAULT,
                          extra_exclude: set[str] | None = None) -> list[str]:
    """Numeric columns usable as model inputs. VWAP_* levels are excluded but
    VWAP_dev_* (a ratio) is kept."""
    exclude = NON_FEATURE_COLUMNS | (extra_exclude or set())
    cols = []
    for c, dt in df.schema.items():
        if c in exclude or not dt.is_numeric() or c.startswith(NON_FEATURE_PREFIXES):
            continue
        if any(c.startswith(p) and not c.startswith("VWAP_dev") for p in drop_prefixes):
            continue
        cols.append(c)
    return cols
