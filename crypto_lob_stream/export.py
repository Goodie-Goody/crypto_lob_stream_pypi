"""Export captures to the hourly raw layout used by MAIC (and CryptoHFTData).

    crypto-lob-stream export --src ./data --dest ./raw --series binance.BTCUSDT okx.BTCUSDT \\
        --start 2026-12-07 --end 2026-12-13

Writes one file per UTC hour of receive time:

    {dest}/raw/{venue_id}/orderbook/{SYMBOL}/{YYYY-MM-DD}/{HH}.parquet
    {dest}/raw/{venue_id}/trades/{SYMBOL}/{YYYY-MM-DD}/{HH}.parquet

venue_id is binance_spot, bybit_spot or okx_spot; SYMBOL is the exchange's own
symbol (BTCUSDT, or BTC-USDT on OKX). MAIC's feature pipeline
(github.com/Goodie-Goody/maic, pipeline/02_build_features.py --raw-root DEST)
runs on the result unchanged.

Mapping, one row per price level:
  order book  depth rows    -> event_type "update"
              snapshot rows -> event_type "snapshot" (final_update_id = last_update_id)
              event_time    = the exchange's timestamp (exchange_ts); snapshots,
                              which have none, use the receive time
              row order     = receive order (timestamp_ms), snapshots first on a tie;
                              event_time is kept non-decreasing in that order
              update ids    Binance U/u -> first/final; Bybit u -> first = final;
                            OKX prevSeqId/seqId -> prev_final/final
  trades      trade_time = exchange_ts, is_buyer_maker = buyer_maker, fill_count kept

Reads either layout this package writes: flush files named
YYYY-MM-DD-HHMMSS.parquet, or one compacted file per day named YYYY-MM-DD.parquet
(as in the Hugging Face dataset Goooddy/crypto-lob-stream). Local folders only.

Needs polars: pip install "crypto-lob-stream[export]".
"""

from __future__ import annotations

import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

VENUES = {"binance": "binance_spot", "bybit": "bybit_spot", "okx": "okx_spot"}
FLUSH_NAME = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{2})(\d{2})(\d{2})(?:_dup\d+)?\.parquet$")
DAY_NAME = re.compile(r"^(\d{4}-\d{2}-\d{2})\.parquet$")
LOOKAHEAD = timedelta(minutes=20)  # a flush file named T holds rows received up to T

DEPTH_COLS = ["timestamp_ms", "exchange_ts", "side", "price", "quantity", "first_update_id", "last_update_id"]
SNAP_COLS = ["timestamp_ms", "side", "price", "quantity", "last_update_id"]
TRADE_COLS = ["timestamp_ms", "exchange_ts", "price", "quantity", "buyer_maker", "trade_id", "fill_count"]


def _pl():
    try:
        import polars as pl
    except ImportError as e:  # pragma: no cover
        raise SystemExit('export needs polars: pip install "crypto-lob-stream[export]"') from e
    return pl


def venue_symbol(venue: str, symbol: str) -> str:
    """'BTCUSDT' -> the exchange's own symbol (OKX: 'BTC-USDT')."""
    symbol = symbol.upper()
    if venue == "okx" and "-" not in symbol:
        for quote in ("USDT", "USDC", "USD"):
            if symbol.endswith(quote):
                return f"{symbol[:-len(quote)]}-{quote}"
    return symbol


def _index(folder: Path):
    """(flush files [(time, path)], daily files {date: path}) in one folder."""
    flush, daily = [], {}
    if folder.is_dir():
        for p in folder.iterdir():
            m = FLUSH_NAME.search(p.name)
            if m:
                d = date.fromisoformat(m.group(1))
                t = datetime(d.year, d.month, d.day, int(m.group(2)), int(m.group(3)), int(m.group(4)),
                             tzinfo=timezone.utc)
                flush.append((t, p))
                continue
            m = DAY_NAME.match(p.name)
            if m:
                daily[date.fromisoformat(m.group(1))] = p
    return sorted(flush), daily


def _files_for_hour(index, h0: datetime) -> list[Path]:
    flush, daily = index
    out = [p for t, p in flush if h0 < t <= h0 + timedelta(hours=1) + LOOKAHEAD]
    d = h0.date()
    out += [daily[x] for x in (d - timedelta(days=1), d, d + timedelta(days=1)) if x in daily]
    return out


def _read_hour(paths: list[Path], h0: datetime, cols: list[str]):
    pl = _pl()
    lo = int(h0.timestamp() * 1000)
    hi = lo + 3_600_000
    parts = []
    for p in paths:
        have = [c for c in cols if c in pl.read_parquet_schema(p)]
        df = (pl.scan_parquet(p).select(have)
              .filter((pl.col("timestamp_ms") >= lo) & (pl.col("timestamp_ms") < hi)).collect())
        if df.height:
            parts.append(df)
    return pl.concat(parts, how="diagonal_relaxed") if parts else pl.DataFrame()


def book_rows(venue: str, depth, snaps):
    """Depth + snapshot rows -> MAIC order-book rows, in apply order."""
    pl = _pl()
    frames = []
    if depth.height:
        ex = pl.col("exchange_ts") if "exchange_ts" in depth.columns else pl.lit(None, pl.Int64)
        first, final = pl.col("first_update_id").cast(pl.Int64), pl.col("last_update_id").cast(pl.Int64)
        if venue == "okx":            # prevSeqId / seqId
            ids = [pl.lit(None, pl.Int64).alias("first_update_id"), final.alias("final_update_id"),
                   first.alias("prev_final_update_id")]
        else:                         # Binance U/u; Bybit u (first == final)
            ids = [first.alias("first_update_id"), final.alias("final_update_id"),
                   pl.lit(None, pl.Int64).alias("prev_final_update_id")]
        frames.append(depth.with_row_index("_i").select(
            pl.col("timestamp_ms"), pl.lit(1).alias("_k"), pl.col("_i"),
            pl.when(ex > 0).then(ex).otherwise(pl.col("timestamp_ms")).alias("event_time"),
            pl.lit("update").alias("event_type"), pl.col("side"),
            pl.col("price").cast(pl.Float64), pl.col("quantity").cast(pl.Float64), *ids))
    if snaps.height:
        frames.append(snaps.with_row_index("_i").select(
            pl.col("timestamp_ms"), pl.lit(0).alias("_k"), pl.col("_i"),
            pl.col("timestamp_ms").alias("event_time"),
            pl.lit("snapshot").alias("event_type"), pl.col("side"),
            pl.col("price").cast(pl.Float64), pl.col("quantity").cast(pl.Float64),
            pl.lit(None, pl.Int64).alias("first_update_id"),
            pl.col("last_update_id").cast(pl.Int64).alias("final_update_id"),
            pl.lit(None, pl.Int64).alias("prev_final_update_id")))
    if not frames:
        return pl.DataFrame()
    df = pl.concat(frames, how="vertical_relaxed").sort(["timestamp_ms", "_k", "_i"], maintain_order=True)
    # keep event time non-decreasing in apply order (a snapshot's receive time can
    # be a few ms after the exchange time of the update received next)
    return df.with_columns(pl.col("event_time").cum_max()).drop("timestamp_ms", "_k", "_i")


def trade_rows(trades):
    pl = _pl()
    if not trades.height:
        return pl.DataFrame()
    ex = pl.col("exchange_ts") if "exchange_ts" in trades.columns else pl.lit(None, pl.Int64)
    cols = [pl.when(ex > 0).then(ex).otherwise(pl.col("timestamp_ms")).alias("trade_time"),
            pl.col("price").cast(pl.Float64), pl.col("quantity").cast(pl.Float64),
            pl.col("buyer_maker").cast(pl.Boolean).alias("is_buyer_maker"),
            pl.col("trade_id").cast(pl.Int64, strict=False).alias("trade_id")]
    if "fill_count" in trades.columns:
        cols.append(pl.col("fill_count").cast(pl.Int32))
    return trades.select(cols)


def export_series(src: str | Path, dest: str | Path, series: str, start: date, end: date) -> dict:
    """Export one series ('okx.BTCUSDT') for start..end inclusive. Returns counts."""
    venue, symbol = series.split(".", 1)
    if venue not in VENUES:
        raise ValueError(f"{series}: export supports {', '.join(VENUES)} spot (got {venue!r})")
    src, dest = Path(src), Path(dest)
    asset, vid = venue_symbol(venue, symbol), VENUES[venue]
    idx = {}
    for t in ("depth", "snapshots", "trades"):
        idx[t] = _index(src / t / venue / asset)
        if not idx[t][0] and not idx[t][1] and asset != symbol.upper():
            idx[t] = _index(src / t / venue / symbol.upper())   # older captures: OKX as BTCUSDT
    stats = {"series": series, "hours": 0, "book_rows": 0, "trade_rows": 0, "empty_hours": []}
    d = start
    while d <= end:
        for h in range(24):
            h0 = datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc)
            book = book_rows(venue, _read_hour(_files_for_hour(idx["depth"], h0), h0, DEPTH_COLS),
                             _read_hour(_files_for_hour(idx["snapshots"], h0), h0, SNAP_COLS))
            tr = trade_rows(_read_hour(_files_for_hour(idx["trades"], h0), h0, TRADE_COLS))
            for kind, df in (("orderbook", book), ("trades", tr)):
                if df.height:
                    out = dest / "raw" / vid / kind / asset / d.isoformat() / f"{h:02d}.parquet"
                    out.parent.mkdir(parents=True, exist_ok=True)
                    df.write_parquet(out, compression="zstd")
            stats["hours"] += 1
            stats["book_rows"] += book.height
            stats["trade_rows"] += tr.height
            if not book.height or not tr.height:
                stats["empty_hours"].append(f"{d} {h:02d}:00 ({'no book' if not book.height else 'no trades'})")
        d += timedelta(days=1)
    return stats


def run_export(src, dest, series: list[str], start: date, end: date, workers: int = 4) -> list[dict]:
    def one(s):
        st = export_series(src, dest, s, start, end)
        print(f"[ok] {s}: {st['hours']} hours, {st['book_rows']:,} book rows, {st['trade_rows']:,} trades, "
              f"{len(st['empty_hours'])} hours missing book or trades", flush=True)
        return st
    with ThreadPoolExecutor(max(1, workers)) as pool:
        return list(pool.map(one, series))
