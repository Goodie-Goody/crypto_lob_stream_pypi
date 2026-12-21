"""Per-minute funding, open-interest and liquidation columns for perpetuals.

A row at time T uses only messages received before T (funding, open interest) or
liquidations that happened in [T - bar, T), like the trade columns.

  funding_rate            latest predicted rate for the next settlement
  mark_price              latest mark price (not on OKX, whose feed has none)
  mark_dev_bps            mark price vs last trade, in bps
  oi_base, oi_quote       latest open interest, in coins and in quote currency
  oi_chg_{w}s             log change of oi_base over the window
  liq_long_quote          value of long positions liquidated in the bar (liq_short_quote: shorts)
  liq_long_n              number of them (liq_short_n)
  liq_long_quote_{w}s     the same summed over the window (liq_short_quote_{w}s)
  liq_share_{w}s          liquidated value / traded value over the window
  qc_funding_age_s        age of the funding row used (qc_oi_age_s: open interest)
  qc_liq_known            the feed was alive, so "no liquidations" means none happened

Values older than MAX_AGE_S are left empty rather than carried on, and the liq_
columns are empty while the feed is not known to be alive.
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl

from ._maic import io
from ._maic.timegrid import seconds_to_bars

MAX_AGE_S = 3600             # carry the last funding / open-interest value at most this long
LIVE_S = 600                 # a message this recent shows the liquidation feed was up
# Tables that share a connection with liquidations: a recent row in any of them shows the
# feed was up. Bybit sends funding and open interest only when they change, so either one.
LIVE_TABLE = {"binance_futures": ("funding",), "bybit_linear": ("funding", "open_interest"),
              "okx_swap": ("open_interest",)}
AGE_COL = {"funding": "qc_funding_age_s", "open_interest": "qc_oi_age_s"}


def _read(raw_root: str, venue: str, table: str, sym: str, start: date, end: date) -> pl.DataFrame:
    parts, d = [], start
    while d <= end:
        p = io.join(raw_root, "raw", venue, table, sym, f"{d.isoformat()}.parquet")
        if io.exists(p):
            parts.append(io.read_parquet(p))
        d += timedelta(days=1)
    if not parts:
        return pl.DataFrame()
    return pl.concat(parts, how="diagonal_relaxed").sort("timestamp_ms", maintain_order=True)


def _latest(grid: pl.DataFrame, df: pl.DataFrame, cols: list[str], age: str) -> pl.DataFrame:
    """Last row received before each grid time (``_ms``), with its age in seconds."""
    if df.is_empty():
        return grid.with_columns([pl.lit(None, pl.Float64).alias(c) for c in [*cols, age]])
    right = df.select((pl.col("timestamp_ms") + 1).alias("_ms"), pl.col("timestamp_ms").alias("_rx"),
                      *[(pl.col(c) if c in df.columns else pl.lit(None)).cast(pl.Float64).alias(c) for c in cols]
                      ).sort("_ms")
    out = grid.join_asof(right, on="_ms", strategy="backward").with_columns(
        ((pl.col("_ms") - pl.col("_rx")) / 1000).alias(age))
    return out.with_columns([pl.when(pl.col(age) <= MAX_AGE_S).then(pl.col(c)).alias(c) for c in cols]).drop("_rx")


def add_perp_columns(feats: pl.DataFrame, raw_root: str, venue: str, sym: str, start: date, end: date,
                     bar_seconds: int, windows_s) -> pl.DataFrame:
    """``feats`` must be a regular grid with ``time``, ``close`` and ``quote_volume``."""
    tables = {t: _read(raw_root, venue, t, sym, start, end) for t in ("funding", "open_interest", "liquidations")}
    feats = feats.sort("time")
    g = feats.select("time", "close", "quote_volume", pl.col("time").dt.epoch("ms").alias("_ms"))
    g = _latest(g, tables["funding"], ["funding_rate", "mark_price"], "qc_funding_age_s")
    g = _latest(g, tables["open_interest"], ["open_interest", "open_interest_value"], "qc_oi_age_s")
    price = pl.coalesce("mark_price", "close")
    g = g.with_columns(
        ((pl.col("mark_price") - pl.col("close")) / pl.col("close") * 1e4).alias("mark_dev_bps"),
        pl.col("open_interest").alias("oi_base"),
        pl.coalesce("open_interest_value", pl.col("open_interest") * price).alias("oi_quote"))

    live = pl.any_horizontal([(pl.col(AGE_COL[t]) <= LIVE_S).fill_null(False) for t in LIVE_TABLE[venue]])
    g = g.with_columns(live.alias("qc_liq_known"))
    bar_ms, liq = bar_seconds * 1000, tables["liquidations"]
    names = [f"liq_{p}_{k}" for p in ("long", "short") for k in ("quote", "n")]
    if liq.is_empty():
        g = g.with_columns([pl.lit(0.0).alias(c) for c in names])
    else:
        at = pl.when(pl.col("exchange_ts") > 0).then(pl.col("exchange_ts")).otherwise(pl.col("timestamp_ms"))
        value = pl.col("price") * pl.col("quantity")
        per_bar = liq.with_columns((at // bar_ms * bar_ms + bar_ms).alias("_ms")).group_by("_ms").agg(
            [e.alias(f"liq_{p}_{k}") for p in ("long", "short") for k, e in (
                ("quote", value.filter(pl.col("position") == p).sum()),
                ("n", (pl.col("position") == p).sum().cast(pl.Float64)))])
        g = g.join(per_bar, on="_ms", how="left").with_columns([pl.col(c).fill_null(0.0) for c in names]).sort("_ms")
    # a bar with a liquidation in it shows the feed was up, whatever the other table says
    seen = (pl.col("liq_long_n") + pl.col("liq_short_n")) > 0
    g = g.with_columns((pl.col("qc_liq_known") | seen.fill_null(False)).alias("qc_liq_known"))
    g = g.with_columns([pl.when(pl.col("qc_liq_known")).then(pl.col(c)).alias(c) for c in names])
    roll = []
    for w in windows_s:
        n = seconds_to_bars(w, bar_seconds)
        # floored at 0: see the note on rolling sums in _maic/features/build.py
        s = lambda c, n=n: pl.col(c).rolling_sum(window_size=n).clip(lower_bound=0)  # noqa: E731
        vol = s("quote_volume")
        roll += [(pl.col("oi_base") / pl.col("oi_base").shift(n)).log().alias(f"oi_chg_{w}s"),
                 s("liq_long_quote").alias(f"liq_long_quote_{w}s"), s("liq_short_quote").alias(f"liq_short_quote_{w}s"),
                 pl.when(vol > 0).then((s("liq_long_quote") + s("liq_short_quote")) / vol).alias(f"liq_share_{w}s")]
    g = g.with_columns(roll)
    new = ["funding_rate", "mark_price", "mark_dev_bps", "oi_base", "oi_quote", *names,
           *[f"{c}_{w}s" for w in windows_s for c in ("oi_chg", "liq_long_quote", "liq_short_quote", "liq_share")],
           "qc_funding_age_s", "qc_oi_age_s", "qc_liq_known"]
    return feats.hstack(g.select(new))
