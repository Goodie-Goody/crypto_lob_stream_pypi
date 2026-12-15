"""Turn venue files into one table format.

Trades  -> time, price, qty, is_buyer_maker, trade_id
Book    -> time, event_type, side, price, qty, first_update_id, final_update_id,
           prev_final_update_id   (one row per price level, file order kept)

CryptoHFTData stores price/quantity as strings and uses different time units
per venue, so units are detected from the size of the numbers.
"""

from __future__ import annotations

import polars as pl


def to_datetime_us(col: str) -> pl.Expr:
    """Integer epoch timestamp of unknown unit -> Datetime(us, UTC).

    Unit is guessed from magnitude (valid for dates between ~2001 and ~2286):
    >1e17 ns, >1e14 us, >1e11 ms, otherwise seconds.
    """
    x = pl.col(col).cast(pl.Int64)
    us = (pl.when(x > 10**17).then(x // 1000)
          .when(x > 10**14).then(x)
          .when(x > 10**11).then(x * 1000)
          .otherwise(x * 1_000_000))
    return us.cast(pl.Datetime("us", "UTC"))


def _pick_time(df: pl.DataFrame, candidates) -> str:
    for c in candidates:
        if c in df.columns and df[c].null_count() < df.height:
            return c
    raise ValueError(f"no usable time column among {candidates}")


def normalize_trades(df: pl.DataFrame) -> pl.DataFrame:
    tcol = _pick_time(df, ["trade_time", "event_time", "received_time"])
    out = df.select(
        to_datetime_us(tcol).alias("time"),
        pl.col("price").cast(pl.Float64),
        pl.col("quantity").cast(pl.Float64).alias("qty"),
        pl.col("is_buyer_maker").cast(pl.Boolean),
        (pl.col("trade_id").cast(pl.Int64) if "trade_id" in df.columns else pl.lit(None, pl.Int64)).alias("trade_id"),
    )
    # stable sort keeps exchange order for trades sharing a timestamp
    return out.sort("time", maintain_order=True)


def _book_exprs(tcol: str, have) -> list:
    opt = lambda c: (pl.col(c).cast(pl.Int64) if c in have else pl.lit(None, pl.Int64)).alias(c)  # noqa: E731
    return [to_datetime_us(tcol).alias("time"), pl.col("event_type").cast(pl.String), pl.col("side").cast(pl.String),
            pl.col("price").cast(pl.Float64), pl.col("quantity").cast(pl.Float64).alias("qty"),
            opt("first_update_id"), opt("final_update_id"), opt("prev_final_update_id")]


def read_book_file(local_path: str, drop_tob: bool = False) -> tuple[pl.DataFrame, int]:
    """Read + normalise one raw order-book parquet file in a streaming way:
    the text price/quantity columns are converted batch by batch, so the
    whole file never sits in memory as text (a busy hour can be 20M rows).
    Same output as normalize_book(pl.read_parquet(path)).

    drop_tob: also remove top-of-book pseudo-snapshots (see
    drop_top_of_book_snapshots) inside the same streaming query, so the full
    table is never held twice. Returns (book, messages dropped).
    """
    have = pl.read_parquet_schema(local_path)
    for tcol in ("event_time", "transaction_time", "received_time"):
        if tcol not in have:
            continue
        lf = pl.scan_parquet(local_path).select(_book_exprs(tcol, have))
        n_small = 0
        if drop_tob:
            key = ["time", "event_type", "final_update_id"]
            small = (lf.filter(pl.col("event_type") == "snapshot").group_by(key).agg(pl.len().alias("_n"))
                     .filter(pl.col("_n") < MIN_SNAPSHOT_ROWS).select(key).collect(engine="streaming"))
            n_small = small.height
            if n_small:
                lf = lf.join(small.lazy(), on=key, how="anti", nulls_equal=True, maintain_order="left")
        df = lf.collect(engine="streaming")
        if df.height == 0 or df["time"].null_count() < df.height:
            return df, n_small
    raise ValueError("no usable time column in order-book file")


def normalize_book(df: pl.DataFrame) -> pl.DataFrame:
    tcol = _pick_time(df, ["event_time", "transaction_time", "received_time"])
    opt = lambda c: (pl.col(c).cast(pl.Int64) if c in df.columns else pl.lit(None, pl.Int64)).alias(c)  # noqa: E731
    return df.select(
        to_datetime_us(tcol).alias("time"),
        pl.col("event_type").cast(pl.String),
        pl.col("side").cast(pl.String),
        pl.col("price").cast(pl.Float64),
        pl.col("quantity").cast(pl.Float64).alias("qty"),
        opt("first_update_id"), opt("final_update_id"), opt("prev_final_update_id"),
    )  # NOT re-sorted: the file order is the order to apply updates in


MIN_SNAPSHOT_ROWS = 20


def drop_top_of_book_snapshots(book: pl.DataFrame, min_rows: int = MIN_SNAPSHOT_ROWS) -> tuple[pl.DataFrame, int]:
    """Remove "snapshot" messages too small to be a full book.

    Some early Bybit files interleave a top-of-book feed (a 3-level
    "snapshot" every 10-20 ms, its own id sequence) with the deep book's
    updates. Treating those as snapshots wipes the deep book to 3 levels many
    times a second. A real full-book snapshot has dozens to thousands of rows,
    so any snapshot message with fewer than ``min_rows`` rows is dropped.
    Returns (book, number of messages dropped).
    """
    if book.is_empty() or "event_type" not in book.columns:
        return book, 0
    key = ["time", "event_type", "final_update_id"]
    snap = book.filter(pl.col("event_type") == "snapshot")
    if snap.is_empty():
        return book, 0
    small = snap.group_by(key).agg(pl.len().alias("_n")).filter(pl.col("_n") < min_rows).drop("_n")
    if small.is_empty():
        return book, 0
    out = book.join(small.with_columns(pl.lit(True).alias("_small")), on=key, how="left", nulls_equal=True,
                    maintain_order="left")
    return out.filter(pl.col("_small").is_null()).drop("_small"), small.height
