"""Export captures to the hourly raw layout used by MAIC (and CryptoHFTData).

    crypto-lob-stream export --src ./data --dest ./raw --series binance.BTCUSDT okx.BTCUSDT \\
        --start 2026-12-07 --end 2026-12-13

Writes one file per UTC hour of receive time:

    {dest}/raw/{venue_id}/orderbook/{SYMBOL}/{YYYY-MM-DD}/{HH}.parquet
    {dest}/raw/{venue_id}/trades/{SYMBOL}/{YYYY-MM-DD}/{HH}.parquet

venue_id is binance_spot, bybit_spot or okx_spot for those spot markets, and the
exchange's name for the rest (binance_futures, bybit_linear, okx_swap, coinbase,
kraken). SYMBOL has no separators (BTCUSDT, BTCUSD), except BTC-USDT on OKX. MAIC's feature pipeline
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

Added for the venues outside the MAIC study (its three spot venues are exported
exactly as before):
  binance_futures  first_update_id = pu + 1, so a message is lost only when pu is
                   past the last id seen. (After a REST snapshot the first message
                   normally starts before it: an overlap, not a loss.) Rows are in
                   update-id order, so a snapshot that arrived late sits where it belongs.
  okx_swap         quantities converted from contracts to coins
  coinbase, kraken no update ids (theirs are only message times)
  kraken           a "quantity 0" row is added for every level pushed out of the
                   25 or 100 recorded per side: Kraken does not announce those, and
                   without it they would stay in the book as phantom orders
  trades           rows with no price or size dropped (Binance futures sends some
                   that are not trades), and trades resent after a reconnect
                   dropped by trade id
  perpetuals       also raw/{venue_id}/{funding|open_interest|liquidations}/
                   {SYMBOL}/{YYYY-MM-DD}.parquet, in coins, with liquidations
                   labelled by the POSITION closed ("long" or "short")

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

from .reconstruct import captured_depth
from .venues import (FEATURE_VENUES, NO_IDS, PERPS, SPOT_PAPER, canonical_series,
                     contract_size, expand_series, native_symbol, raw_id, split_series)

VENUES = {v: raw_id(v) for v in FEATURE_VENUES}
FLUSH_NAME = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{2})(\d{2})(\d{2})(?:_dup\d+)?\.parquet$")
DAY_NAME = re.compile(r"^(\d{4}-\d{2}-\d{2})\.parquet$")
LOOKAHEAD = timedelta(minutes=20)
HOLD_MS = 15_000   # a Binance Futures REST snapshot arrives at most this long after the updates around it  # a flush file named T holds rows received up to T (+ under 1 s)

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
    """'BTCUSDT' -> the symbol used in the export folder (OKX: 'BTC-USDT')."""
    symbol = symbol.upper()
    if venue in ("okx", "okx_swap") and "-" not in symbol:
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
    return _files_for(index, h0, 1)


def _files_for(index, h0: datetime, hours: float) -> list[Path]:
    """Files that can hold rows received in [h0, h0 + hours)."""
    flush, daily = index
    # "h0 <=": names are cut to the second, so a file saved at 14:00:00.7 is named
    # 140000 and still holds rows received after 14:00:00.
    end = h0 + timedelta(hours=hours)
    out = [p for t, p in flush if h0 <= t <= end + LOOKAHEAD]
    # A recorder saving less often than LOOKAHEAD (flush_interval over 1200 s) puts the hour's
    # last rows in a file named later still: the first file after the hour always holds them.
    later = next((t for t, _ in flush if t > end + LOOKAHEAD), None)
    if later is not None and not any(end < t <= end + LOOKAHEAD for t, _ in flush):
        out += [p for t, p in flush if t == later]          # with any _dupN saved the same second
    d = h0.date()
    out += [daily[x] for x in (d - timedelta(days=1), d, d + timedelta(days=1)) if x in daily]
    return out


def _read_hour(paths: list[Path], h0: datetime, cols: list[str], hours: float = 1):
    pl = _pl()
    lo = int(h0.timestamp() * 1000)
    hi = lo + int(3_600_000 * hours)
    parts = []
    for p in paths:
        have = [c for c in cols if c in pl.read_parquet_schema(p)]
        df = (pl.scan_parquet(p).select(have)
              .filter((pl.col("timestamp_ms") >= lo) & (pl.col("timestamp_ms") < hi)).collect())
        if df.height:
            parts.append(df)
    return pl.concat(parts, how="diagonal_relaxed") if parts else pl.DataFrame()


class DepthTrimmer:
    """Follows a Kraken book, which the exchange cuts to the subscribed depth without
    saying which levels it dropped, and adds the missing "quantity 0" rows. The
    depth (25 in older captures, 100 from 0.12.0) is told from each snapshot.

    Carries the book from one hour to the next. Until the first snapshot there
    is no book to cut, so updates before it are left out."""

    def __init__(self):
        self.depth, self.book, self.anchored, self._snap = None, {"bid": {}, "ask": {}}, False, None

    def apply(self, df):
        pl = _pl()
        keep, extra, n = [], [], df.height
        ts, snap = df["timestamp_ms"].to_list(), (df["_k"] == 0).to_list()
        msg, side = df["_msg"].to_list(), df["side"].to_list()
        price, qty = df["price"].to_list(), df["quantity"].to_list()
        for i in range(n):
            if snap[i]:
                if self._snap != ts[i]:                       # first row of a new snapshot
                    self.book, self.anchored, self._snap = {"bid": {}, "ask": {}}, True, ts[i]
            keep.append(self.anchored)
            if not self.anchored:
                continue
            levels = self.book[side[i]]
            if qty[i] == 0:
                levels.pop(price[i], None)
            else:
                levels[price[i]] = qty[i]
            # a message lists its bids, then its asks
            last = i + 1 == n or ts[i + 1] != ts[i] or msg[i + 1] != msg[i] or snap[i + 1] != snap[i] \
                or (side[i] == "ask" and side[i + 1] == "bid")
            if last and snap[i]:
                self.depth = captured_depth("kraken", max(map(len, self.book.values())))
            elif last:
                for s, lv in self.book.items():
                    if len(lv) > self.depth:
                        for p in sorted(lv, reverse=s == "bid")[self.depth:]:
                            del lv[p]
                            extra.append((i, s, p))
        df = df.with_row_index("_row").with_columns(pl.col("_row").cast(pl.Int64), pl.lit(0).alias("_x"))
        out = df.filter(pl.Series(keep, dtype=pl.Boolean))
        if extra:
            at = pl.DataFrame(extra, schema={"_row": pl.Int64, "side": pl.String, "price": pl.Float64}, orient="row")
            gone = at.join(df.drop("side", "price", "quantity", "_x"), on="_row", how="left").with_columns(
                pl.lit("update").alias("event_type"), pl.lit(0.0).alias("quantity"), pl.lit(1).alias("_x"))
            out = pl.concat([out, gone.select(out.columns)], how="vertical_relaxed").sort(
                ["_row", "_x"], maintain_order=True)
        return out.drop("_row", "_x")


def book_rows(venue: str, depth, snaps, qty_scale: float = 1.0, trim: DepthTrimmer | None = None):
    """Depth + snapshot rows -> MAIC order-book rows, in apply order."""
    pl = _pl()
    frames = []
    if depth.height:
        ex = pl.col("exchange_ts") if "exchange_ts" in depth.columns else pl.lit(None, pl.Int64)
        first, final = pl.col("first_update_id").cast(pl.Int64), pl.col("last_update_id").cast(pl.Int64)
        if venue in ("okx", "okx_swap"):   # prevSeqId / seqId
            ids = [pl.lit(None, pl.Int64).alias("first_update_id"), final.alias("final_update_id"),
                   first.alias("prev_final_update_id")]
        elif venue == "binance_futures":   # pu / u
            ids = [(first + 1).alias("first_update_id"), final.alias("final_update_id"),
                   pl.lit(None, pl.Int64).alias("prev_final_update_id")]
        elif venue in NO_IDS:
            ids = [pl.lit(None, pl.Int64).alias(c)
                   for c in ("first_update_id", "final_update_id", "prev_final_update_id")]
        else:                         # Binance U/u; Bybit u (first == final)
            ids = [first.alias("first_update_id"), final.alias("final_update_id"),
                   pl.lit(None, pl.Int64).alias("prev_final_update_id")]
        frames.append(depth.with_row_index("_i").select(
            pl.col("timestamp_ms"), pl.lit(1).alias("_k"), pl.col("_i"),
            pl.when(ex > 0).then(ex).otherwise(pl.col("timestamp_ms")).alias("event_time"),
            pl.lit("update").alias("event_type"), pl.col("side"),
            pl.col("price").cast(pl.Float64), pl.col("quantity").cast(pl.Float64), *ids,
            final.alias("_msg")))
    if snaps.height:
        frames.append(snaps.with_row_index("_i").select(
            pl.col("timestamp_ms"), pl.lit(0).alias("_k"), pl.col("_i"),
            pl.col("timestamp_ms").alias("event_time"),
            pl.lit("snapshot").alias("event_type"), pl.col("side"),
            pl.col("price").cast(pl.Float64), pl.col("quantity").cast(pl.Float64),
            pl.lit(None, pl.Int64).alias("first_update_id"),
            (pl.lit(None, pl.Int64) if venue in NO_IDS
             else pl.col("last_update_id").cast(pl.Int64)).alias("final_update_id"),
            pl.lit(None, pl.Int64).alias("prev_final_update_id"),
            pl.col("last_update_id").cast(pl.Int64).alias("_msg")))
    if not frames:
        return pl.DataFrame()
    order = ["_msg", "_k", "_i"] if venue == "binance_futures" else ["timestamp_ms", "_k", "_i"]
    df = pl.concat(frames, how="vertical_relaxed").sort(order, maintain_order=True)
    if qty_scale != 1.0:
        df = df.with_columns(pl.col("quantity") * qty_scale)
    if trim is not None:
        df = trim.apply(df)
    # keep event time non-decreasing in apply order (a snapshot's receive time can
    # be a few ms after the exchange time of the update received next)
    return df.with_columns(pl.col("event_time").cum_max()).drop("timestamp_ms", "_k", "_i", "_msg")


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


def clean_trades(trades, recent_ids: list, qty_scale: float = 1.0):
    """Keep real, first-seen trades. ``recent_ids`` holds the ids of the last two
    hours that had trades and is updated. Returns (trades, not-trades dropped, repeats dropped)."""
    pl = _pl()
    if not trades.height:
        return trades, 0, 0
    n0 = trades.height
    out = trades.filter((pl.col("price") > 0) & (pl.col("quantity") > 0))
    n1 = out.height
    tid = pl.col("trade_id")
    seen = pl.concat(recent_ids) if recent_ids else pl.Series("trade_id", [], dtype=pl.Int64)
    has_id = tid.is_not_null() & (tid != 0)          # 0 = the exchange sent no id
    out = out.filter(~has_id | (tid.is_first_distinct() & ~tid.is_in(seen.implode())))
    recent_ids.append(out["trade_id"].cast(pl.Int64))
    del recent_ids[:-2]
    if qty_scale != 1.0:
        out = out.with_columns(pl.col("quantity") * qty_scale)
    return out, n0 - n1, n1 - out.height


PERP_TABLES = {
    "funding": ["timestamp_ms", "exchange_ts", "mark_price", "funding_rate"],
    "open_interest": ["timestamp_ms", "exchange_ts", "open_interest", "open_interest_value"],
    "liquidations": ["timestamp_ms", "exchange_ts", "side", "price", "quantity"],
}


def perp_rows(venue: str, table: str, df, qty_scale: float = 1.0):
    """Funding / open interest / liquidations in common units, ordered by receive time."""
    pl = _pl()
    df = df.sort("timestamp_ms", maintain_order=True)
    if table == "open_interest":
        return df.with_columns(pl.col("open_interest") * qty_scale)
    if table == "liquidations":
        # Binance and OKX send the closing ORDER's side, Bybit the closed POSITION's
        long_side = "buy" if venue == "bybit_linear" else "sell"
        return df.with_columns(
            pl.when(pl.col("side") == long_side).then(pl.lit("long")).otherwise(pl.lit("short")).alias("position"),
            pl.col("quantity") * qty_scale).drop("side")
    return df


def _okx_size(idx: dict, symbol: str, start: date, end: date, override: float | None) -> float:
    """Contract size, checked on the first exported day with both open interest and trades."""
    pl = _pl()
    d = start
    while d <= end:
        d0 = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
        oi = _read_hour(_files_for(idx["open_interest"], d0, 24), d0, PERP_TABLES["open_interest"], 24)
        if oi.height and "open_interest_value" in oi.columns:
            oi = oi.filter((pl.col("open_interest") > 0) & (pl.col("open_interest_value") > 0))
            if oi.height:
                h0 = datetime.fromtimestamp(oi["timestamp_ms"][0] // 3_600_000 * 3600, tz=timezone.utc)
                tr = _read_hour(_files_for(idx["trades"], h0, 1), h0, ["timestamp_ms", "price"])
                one = oi.filter(pl.col("timestamp_ms") < int(h0.timestamp() * 1000) + 3_600_000)
                if tr.height:
                    per = (one["open_interest_value"] / one["open_interest"]).median()
                    return contract_size(symbol, per, tr["price"].median(), override)
        d += timedelta(days=1)
    return contract_size(symbol, None, None, override)


def _last_snapshot_before(index, day0: datetime) -> datetime | None:
    """Hour of the latest snapshot received before ``day0``."""
    pl = _pl()
    flush, daily = index
    files = [(t, p) for t, p in flush if t < day0 + LOOKAHEAD] + \
        [(datetime(d.year, d.month, d.day, 23, 59, tzinfo=timezone.utc), p) for d, p in daily.items() if d < day0.date()]
    cut = int(day0.timestamp() * 1000)
    for _, p in sorted(files, reverse=True):
        t = pl.scan_parquet(p).filter(pl.col("timestamp_ms") < cut).select(pl.col("timestamp_ms").max()).collect().item()
        if t is not None:
            return datetime.fromtimestamp(t // 3_600_000 * 3600, tz=timezone.utc)
    return None


def export_series(src: str | Path, dest: str | Path, series: str, start: date, end: date,
                  contract_sizes: dict[str, float] | None = None) -> dict:
    """Export one series ('okx.BTCUSDT') for start..end inclusive. Returns counts."""
    pl = _pl()
    series = canonical_series(series)
    venue, symbol = split_series(series)
    src, dest = Path(src), Path(dest)
    asset, vid = venue_symbol(venue, symbol), VENUES[venue]
    paper = venue in SPOT_PAPER
    folder = asset if paper else native_symbol(venue, symbol)
    idx = {}
    for t in ("depth", "snapshots", "trades") + (tuple(PERP_TABLES) if venue in PERPS else ()):
        idx[t] = _index(src / t / venue / folder)
        if not idx[t][0] and not idx[t][1] and folder != symbol:
            idx[t] = _index(src / t / venue / symbol)   # older captures: OKX as BTCUSDT
    stats = {"series": series, "hours": 0, "book_rows": 0, "trade_rows": 0, "empty_hours": []}
    scale, trim, recent_ids = 1.0, None, []
    if venue == "okx_swap":
        scale = _okx_size(idx, symbol, start, end, (contract_sizes or {}).get(series))
        stats["contract_size"] = scale
    if not paper:
        stats.update(not_trades_dropped=0, repeated_trades_dropped=0)

    def book_span(h0, start=None, hours=1.0):
        # always look through the whole hour's files: one file can cover an hour or a day
        return book_rows(venue, _read_hour(_files_for_hour(idx["depth"], h0), start or h0, DEPTH_COLS, hours),
                         _read_hour(_files_for_hour(idx["snapshots"], h0), start or h0, SNAP_COLS, hours), scale, trim)

    def write_book(h0, path) -> int:
        """One hour of book rows. The study's venues in one go; the others a quarter
        hour at a time, because Binance futures can send over 10 million rows an hour."""
        if paper:
            df = book_span(h0)
            if df.height:
                path.parent.mkdir(parents=True, exist_ok=True)
                df.write_parquet(path, compression="zstd")
            return df.height
        import pyarrow.parquet as pq
        writer, n, latest, part, held = None, 0, None, path.with_suffix(".part"), None

        def put(df):
            nonlocal writer, n, latest
            if not df.height:
                return
            if latest is not None:                 # event time never goes back, across pieces too
                df = df.with_columns(pl.col("event_time").clip(lower_bound=latest))
            df = df.with_columns(pl.col("event_time").cum_max())
            latest = df["event_time"][-1]
            table = df.to_arrow()
            if writer is None:
                path.parent.mkdir(parents=True, exist_ok=True)
                writer = pq.ParquetWriter(part, table.schema, compression="zstd")
            writer.write_table(table)
            n += df.height

        try:
            for q in range(4):
                df = book_span(h0, h0 + timedelta(minutes=15 * q), 0.25)
                if venue == "binance_futures":
                    # Its rows go in update-id order, and a REST snapshot can arrive a few seconds
                    # after updates newer than it. Hold the last seconds of each quarter back and
                    # sort them with the next, so a snapshot just after :15 still goes first.
                    if held is not None and held.height:
                        df = pl.concat([held, df], how="vertical_relaxed") if df.height else held
                        df = df.sort([pl.col("final_update_id"), pl.col("event_type") != "snapshot"],
                                     maintain_order=True)
                    if q < 3 and df.height:
                        # measured on the rows' own clock (Binance's), not ours: a clock offset
                        # can't shrink the window
                        cut = df["event_time"].max() - HOLD_MS      # event_time is in ms
                        # hold from the first late row on, so what is written stays in id order
                        late = (df["event_time"] >= cut).arg_true()
                        i = int(late[0]) if late.len() else df.height
                        held, df = df.slice(i), df.slice(0, i)
                    else:
                        held = None
                put(df)
            if writer is not None:
                writer.close()
                writer = None
                part.replace(path)              # the old file is replaced only once the new one is whole
            else:
                path.unlink(missing_ok=True)    # nothing this time: don't leave an old hour in place
        finally:
            if writer is not None:
                writer.close()
            part.unlink(missing_ok=True)
        return n

    if venue == "kraken":
        # pick the book up from the last snapshot before the first day, if the capture has one
        trim = DepthTrimmer()
        day0 = datetime(start.year, start.month, start.day, tzinfo=timezone.utc)
        h0 = _last_snapshot_before(idx["snapshots"], day0)
        while h0 is not None and h0 < day0:
            book_span(h0)
            h0 += timedelta(hours=1)
    d = start
    while d <= end:
        for h in range(24):
            h0 = datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc)
            where = lambda kind: dest / "raw" / vid / kind / asset / d.isoformat() / f"{h:02d}.parquet"  # noqa: E731,B023
            n_book = write_book(h0, where("orderbook"))
            tr = _read_hour(_files_for_hour(idx["trades"], h0), h0, TRADE_COLS)
            if not paper:
                tr, n_not, n_rep = clean_trades(tr, recent_ids, scale)
                stats["not_trades_dropped"] += n_not
                stats["repeated_trades_dropped"] += n_rep
            tr = trade_rows(tr)
            if tr.height:
                where("trades").parent.mkdir(parents=True, exist_ok=True)
                tr.write_parquet(where("trades"), compression="zstd")
            stats["hours"] += 1
            stats["book_rows"] += n_book
            stats["trade_rows"] += tr.height
            if not n_book or not tr.height:
                stats["empty_hours"].append(f"{d} {h:02d}:00 ({'no book' if not n_book else 'no trades'})")
        for table in PERP_TABLES if venue in PERPS else ():
            d0 = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
            df = _read_hour(_files_for(idx[table], d0, 24), d0, PERP_TABLES[table], 24)
            stats[f"{table}_rows"] = stats.get(f"{table}_rows", 0) + df.height
            if df.height:
                out = dest / "raw" / vid / table / asset / f"{d.isoformat()}.parquet"
                out.parent.mkdir(parents=True, exist_ok=True)
                perp_rows(venue, table, df, scale).write_parquet(out, compression="zstd")
        d += timedelta(days=1)
    return stats


def run_export(src, dest, series: list[str], start: date, end: date, workers: int = 4,
               contract_sizes: dict[str, float] | None = None) -> list[dict]:
    """Export several series. ``series`` may also hold 'all' or an exchange name."""
    def one(s):
        st = export_series(src, dest, s, start, end, contract_sizes)
        notes = [f"{len(st['empty_hours'])} hours missing book or trades"]
        if "contract_size" in st:
            notes.append(f"{st['contract_size']:g} coins per contract")
        for k, text in (("not_trades_dropped", "zero-price or zero-size rows dropped"),
                        ("repeated_trades_dropped", "repeated trades dropped")):
            if st.get(k):
                notes.append(f"{st[k]:,} {text}")
        print(f"[ok] {s}: {st['hours']} hours, {st['book_rows']:,} book rows, {st['trade_rows']:,} trades, "
              + ", ".join(notes), flush=True)
        return st
    with ThreadPoolExecutor(max(1, workers)) as pool:
        return list(pool.map(one, expand_series(series, src)))
