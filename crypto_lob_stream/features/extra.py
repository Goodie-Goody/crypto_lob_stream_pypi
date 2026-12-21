"""Extra per-minute columns on top of the MAIC study's, the same on every exchange.

Windows {w} are the build's (60, 300, 900 s by default). "quote" = in USDT or USD.

Order flow in the book
  ofi_book_l{1,5,10}_quote     order-flow imbalance (Cont, Kukanov & Stoikov 2014) of the best
                               1, 5, 10 levels, summed over every book message in the bar
  ofi_book_l{1,5,10}_{w}s      the same over the window, divided by the average size of those
                               levels, so it compares across coins. NOT the same as OFI_{w}s,
                               which is the imbalance of TRADES
  {bid,ask}_{added,removed}_quote   size added to / removed from the best 10 levels.
                               Removed = cancelled or traded: the feed does not say which
Shape of the book, sampled every second
  imb_l{1,5,10}_{mean,last}    (bid size - ask size) / (bid size + ask size), best levels
  microprice_dev_bps_{mean,last}   size-weighted price of the best bid and ask vs the mid
  {bid,ask}_depth_{2,5,10}bps_{mean,min}   each side of book_depth_*
  slip_{buy,sell}_{10,100,500}k_bps_{mean,max}   cost vs mid of a market order of that value.
                               Empty unless the recorded book was deep enough in 90% of the
                               valid seconds (qc_slip_{n}k_coverage)
Prices and trades
  mid_open, mid_high, mid_low  mid price within the bar (mid_last exists already)
  mid_ret_{w}s                 log change of mid_last
  jump_share_{w}s              share of the variance of 10-second mid returns due to jumps:
                               max(0, 1 - bipower variation / realised variance); windows >= 300 s
  eff_spread_bps, eff_spread_bps_{w}s   2 x signed distance of trades from the mid just before
                               them, weighted by value
  trade_gap_cv_{w}s            standard deviation / mean of the time between trades (trades in
                               the same millisecond count as one arrival); about 1 when trades
                               arrive at random, higher when they come in bursts
  qc_book_outage_s             seconds of the bar lost to a recording outage (see ``extended``)

Sums over a bar are empty when the book was valid for under 90% of its seconds.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import numpy as np
import polars as pl

from . import depth_kernel as K
from ._maic import io
from ._maic.config import FeatureConfig
from ._maic.data.cryptohftdata import VENUES, raw_hours
from ._maic.data.normalize import normalize_trades, read_book_file
from ._maic.data.series import (BIG_HOUR_ROWS, CHAIN_MODE, DROP_TOB, MAX_BAD_SHARE, SORT_BY_ID, TRADE_COLS,
                                _quarters, raw_hour_check)
from ._maic.timegrid import seconds_to_bars

MIN_VALID = 0.9
JUMP_STEP_S = 10
TAIL_BARS = 1440                  # internal bars kept for the next month's rolling windows
TRADE_SUMS = ("_es", "_ev", "_ng", "_dt1", "_dt2")
EMPTY_TAIL = {"time": pl.Datetime("us", "UTC")}   # a month with no book: typed, so it reads back


class NoBook(Exception):
    """No order-book hour could be used for the month (not a file that failed to read)."""
SLIPS = [f"{int(n // 1000)}k" for n in K.SIZES]
FLOWS = ["ofi_book_l1_quote", "ofi_book_l5_quote", "ofi_book_l10_quote",
         "bid_added_quote", "bid_removed_quote", "ask_added_quote", "ask_removed_quote"]


class Book:
    """The sorted book and replay state, carried from call to call."""

    def __init__(self, state=None):
        self.st = np.zeros(K.N_ST, np.int64)
        self.st[[K.LAST, K.HEAL]] = K.NONE
        self.side = []
        for lv, tm, sign in ((state.bids, state.bids_t, 1.0), (state.asks, state.asks_t, -1.0)) if state else \
                (({}, {}, 1.0), ({}, {}, -1.0)):
            p = np.array(sorted(lv, key=lambda x: x * sign), dtype=float)
            self.side.append([p * sign, np.array([lv[x] for x in p.tolist()], dtype=float),
                              np.array([tm.get(x, -1) for x in p.tolist()], dtype=np.int64)])
        self.top, self.acc = np.full((4, K.TOP), np.nan), np.zeros(7)
        self.untrusted_since = None    # time (us) of the last mid, if the book couldn't be trusted then
        if state:
            self.st[K.VALID] = int(state.valid)
            self.st[K.LAST] = K.NONE if state.last_final_id is None else state.last_final_id
            self.st[K.HEAL] = state.heal_until_us
            self.st[K.NB], self.st[K.NA] = len(state.bids), len(state.asks)
            if len(state.bids) and len(state.asks) and state.valid:
                # the best levels as the month ended, so the new month's first message
                # counts in the order flow like any other
                K._remember(*self.side[0][:2], len(state.bids), *self.side[1][:2], len(state.asks), self.top)
                self.st[K.TOPOK] = 1

    def replay(self, rows: pl.DataFrame, start: datetime, end: datetime, cfg: FeatureConfig, chain_mode: int):
        """One sample a second in [start, end). Returns (samples, mid-price changes)."""
        n = rows.height
        for s, cnt in ((0, K.NB), (1, K.NA)):        # room for every row to be a new level
            c = int(self.st[cnt])
            self.side[s] = [np.concatenate([x[:c], np.zeros(n + 1, x.dtype)]) for x in self.side[s]]
        us = lambda d: int(d.timestamp()) * 1_000_000  # noqa: E731
        n_out = (us(end) - us(start)) // 1_000_000
        out, ok = np.full((n_out, 7 + len(K.SAMPLES)), np.nan), np.zeros(n_out, np.bool_)
        mids = np.zeros((2 * n + 3, 2))             # a message adds one mid, and healing ending after it one more
        nm0 = 0
        if self.untrusted_since is not None:          # the last replay ended without a mid: carry that on
            mids[0] = (self.untrusted_since, np.nan)
            nm0 = 1
        ids = [rows[c].fill_null(K.NONE).cast(pl.Int64).to_numpy()
               for c in ("first_update_id", "final_update_id", "prev_final_update_id")]
        j, nm = K.replay(rows["time"].dt.epoch("us").to_numpy(), (rows["event_type"] == "snapshot").cast(pl.Int8).to_numpy(),
                         (rows["side"] == "bid").cast(pl.Int8).to_numpy(), rows["price"].to_numpy(), rows["qty"].to_numpy(),
                         *ids, *self.side[0], *self.side[1], self.st, self.top, self.acc, us(start), 1_000_000, us(end),
                         out, ok, mids, nm0, np.array(K.SIZES), np.array(K.BANDS), int(cfg.book_heal_seconds * 1e6),
                         bool(cfg.book_repair), chain_mode)
        self.side = [[x[:int(self.st[c])].copy() for x in self.side[s]] for s, c in ((0, K.NB), (1, K.NA))]
        df = pl.DataFrame({"time": us(start) + np.arange(j) * 1_000_000, "ok": ok[:j],
                           **{c: out[:j, i] for i, c in enumerate(K.SUMS + K.SAMPLES)}})
        df = df.with_columns(pl.col("time").cast(pl.Datetime("us")).dt.replace_time_zone("UTC"),
                             pl.col(pl.Float64).fill_nan(None))
        if nm:
            self.untrusted_since = int(mids[nm - 1, 0]) if np.isnan(mids[nm - 1, 1]) else None
        m = pl.DataFrame({"time": mids[nm0:nm, 0].astype(np.int64), "mid": mids[nm0:nm, 1]}) \
            .with_columns(pl.col("mid").fill_nan(None))      # NaN = the book couldn't be trusted
        return df, m


def _bar_end(col: str, bar_s: int, closed_right: bool) -> pl.Expr:
    t = pl.col(col) - timedelta(microseconds=1) if closed_right else pl.col(col)
    return t.dt.truncate(f"{bar_s}s") + timedelta(seconds=bar_s)


def second_bars(sec: pl.DataFrame, bar_s: int) -> pl.DataFrame:
    """Per-second samples (``ok`` already False inside outages) -> one row per bar."""
    ok = pl.col("ok")
    v = lambda c: pl.col(c).filter(ok)  # noqa: E731
    share = ok.mean()
    aggs = [share.alias("_ok"), v("mid").first().alias("mid_open"), v("mid").max().alias("mid_high"),
            v("mid").min().alias("mid_low"), v("mid").last().alias("_mid"),
            v("micro_bps").mean().alias("microprice_dev_bps_mean"), v("micro_bps").last().alias("microprice_dev_bps_last")]
    aggs += [pl.when(share >= MIN_VALID).then(v(a).sum()).alias(b) for a, b in zip(K.SUMS, FLOWS, strict=False)]
    for k in K.LEVELS:
        aggs += [v(f"imb_{k}").mean().alias(f"imb_l{k}_mean"), v(f"imb_{k}").drop_nulls().last().alias(f"imb_l{k}_last"),
                 v(f"size_{k}").mean().alias(f"_size_{k}")]
    for b in (int(x) for x in K.BANDS):
        for s in ("bid", "ask"):
            aggs += [v(f"{s}_{b}").mean().alias(f"{s}_depth_{b}bps_mean"), v(f"{s}_{b}").min().alias(f"{s}_depth_{b}bps_min")]
    for n in SLIPS:
        both = pl.min_horizontal(pl.col(f"slip_{s}_{n}").is_not_null() for s in ("buy", "sell"))
        cov = both.filter(ok).mean()
        aggs.append(cov.alias(f"qc_slip_{n}_coverage"))
        for s in ("buy", "sell"):
            x = v(f"slip_{s}_{n}")
            aggs += [pl.when(cov >= MIN_VALID).then(x.mean()).alias(f"slip_{s}_{n}_bps_mean"),
                     pl.when(cov >= MIN_VALID).then(x.max()).alias(f"slip_{s}_{n}_bps_max")]
    return sec.with_columns(_bar_end("time", bar_s, True).alias("_bar")).group_by("_bar", maintain_order=True).agg(aggs) \
        .rename({"_bar": "time"})


def jump_bars(grid: pl.DataFrame, bar_s: int) -> pl.DataFrame:
    """Squared and neighbouring-product sums of 10-second mid returns, per bar."""
    r = pl.col("mid").log().diff()
    d = grid.with_columns(r.alias("_r")).with_columns((pl.col("_r").abs() * pl.col("_r").abs().shift(1)).alias("_rr"))
    return d.group_by(_bar_end("time", bar_s, True).alias("time")).agg(
        (pl.col("_r") ** 2).sum().alias("_r2"), pl.col("_rr").sum().alias("_rr"), pl.col("_rr").count().alias("_nr"))


def trade_bars(tr: pl.DataFrame, mids: pl.DataFrame, bar_s: int, outages: list, prev_t=None):
    """Effective spread and trade-gap sums per bar, and the time of the last trade.
    ``mids``: (us, mid) at every change; ``prev_t``: the last trade of the hour before, if
    that hour was recorded, so the gap across the hour boundary counts too."""
    tr = tr.filter((pl.col("price") > 0) & (pl.col("qty") > 0)).with_columns(
        pl.col("time").dt.epoch("us").alias("_us")).sort("_us")
    # strictly before the trade: a book message stamped the same instant may already show it
    j = tr.join_asof(mids.select((pl.col("time") + 1).alias("_us"), "mid").sort("_us"), on="_us", strategy="backward")
    if outages:     # no mid once the silence had lasted OUTAGE_MS (known then; the rest only afterwards)
        from .extended import OUTAGE_MS
        a = np.array([x[0] + OUTAGE_MS for x in outages])
        b = np.array([x[1] for x in outages])
        ms = j["_us"].to_numpy() // 1000
        i = np.searchsorted(a, ms, side="right") - 1
        j = j.with_columns(pl.when(pl.Series((i < 0) | (ms > b[np.maximum(i, 0)]))).then(pl.col("mid")).alias("mid"))
    value = pl.col("price") * pl.col("qty")
    sign = pl.when(pl.col("is_buyer_maker")).then(-1.0).otherwise(1.0)
    es = 2 * sign * (pl.col("price") - pl.col("mid")) / pl.col("mid") * 1e4
    known = pl.col("mid").is_not_null()
    e = j.group_by(_bar_end("time", bar_s, False).alias("time")).agg(
        (es * value).filter(known).sum().alias("_es"), value.filter(known).sum().alias("_ev"))
    t = tr.select("time").unique().sort("time")
    last_t = t["time"][-1] if t.height else prev_t
    if prev_t is not None and t.height and prev_t >= t["time"][0]:
        prev_t = None           # not before this hour's first trade (clocks disagree): no gap to add
    if prev_t is not None and t.height:
        t = pl.concat([pl.DataFrame({"time": [prev_t]}, schema=t.schema), t])
    g = t.with_columns((pl.col("time").diff().dt.total_microseconds() / 1e6).alias("_dt"))
    if prev_t is not None:
        g = g.slice(1)                                  # the previous hour's trade: only its gap counts
    g = g.group_by(_bar_end("time", bar_s, False).alias("time")).agg(
        pl.col("_dt").count().alias("_ng"), pl.col("_dt").sum().alias("_dt1"), (pl.col("_dt") ** 2).sum().alias("_dt2"))
    return e.join(g, on="time", how="full", coalesce=True), last_t


def finish(b: pl.DataFrame, bar_s: int, windows_s) -> pl.DataFrame:
    """Rolling windows on a regular grid of bars."""
    b = b.with_columns((pl.col("_es") / pl.col("_ev")).fill_nan(None).alias("eff_spread_bps"))
    ex = []
    for w in windows_s:
        n = seconds_to_bars(w, bar_s)
        s = lambda c, n=n: pl.col(c).fill_null(0).rolling_sum(window_size=n).clip(lower_bound=0)  # noqa: E731
        for i, k in enumerate(K.LEVELS):
            ex.append((pl.col(FLOWS[i]).rolling_sum(window_size=n) / pl.col(f"_size_{k}").rolling_mean(window_size=n))
                      .alias(f"ofi_book_l{k}_{w}s"))
        ex.append((pl.col("_mid") / pl.col("_mid").shift(n)).log().alias(f"mid_ret_{w}s"))
        signed = pl.col("_es").fill_null(0.0).rolling_sum(window_size=n)
        ex.append(pl.when(s("_ev") > 1e-6).then(signed / s("_ev")).alias(f"eff_spread_bps_{w}s"))
        cnt, mean = s("_ng"), s("_dt1") / s("_ng")
        ex.append(pl.when(cnt >= 10).then((s("_dt2") / cnt - mean ** 2).clip(lower_bound=0).sqrt() / mean)
                  .alias(f"trade_gap_cv_{w}s"))
        if w >= 300:
            m = w / JUMP_STEP_S
            # pi/2 x sum |r_i||r_(i-1)| estimates the variance without jumps
            ex.append(pl.when((s("_nr") >= MIN_VALID * m) & (s("_r2") > 1e-16))
                      .then((1 - np.pi / 2 * s("_rr") / s("_r2")).clip(0, 1)).alias(f"jump_share_{w}s"))
    return b.with_columns(ex)


def columns(windows_s) -> list[str]:
    """The public columns, in order."""
    w3 = [w for w in windows_s if w >= 300]
    return (FLOWS + [f"ofi_book_l{k}_{w}s" for k in K.LEVELS for w in windows_s]
            + [f"imb_l{k}_{a}" for k in K.LEVELS for a in ("mean", "last")]
            + ["microprice_dev_bps_mean", "microprice_dev_bps_last"]
            + [f"{s}_depth_{int(b)}bps_{a}" for b in K.BANDS for s in ("bid", "ask") for a in ("mean", "min")]
            + [f"slip_{s}_{n}_bps_{a}" for n in SLIPS for s in ("buy", "sell") for a in ("mean", "max")]
            + ["mid_open", "mid_high", "mid_low"] + [f"mid_ret_{w}s" for w in windows_s]
            + [f"jump_share_{w}s" for w in w3]
            + ["eff_spread_bps"] + [f"eff_spread_bps_{w}s" for w in windows_s]
            + [f"trade_gap_cv_{w}s" for w in windows_s] + [f"qc_slip_{n}_coverage" for n in SLIPS])


def build_extra(raw_root: str, venue: str, vsym: str, first: date, last: date, cfg: FeatureConfig, known: set,
                state, outages: list, tail: pl.DataFrame | None) -> tuple[pl.DataFrame, pl.DataFrame]:
    """(public columns per bar, internal bars to hand to the next month).

    ``state``: the book at the end of the previous month (None: replay a lead-in
    day first); ``tail``: the internal bars returned for that month."""
    from .extended import in_outage
    ex, bar_s = VENUES.get(venue, venue), cfg.bar_seconds
    if 900 % bar_s:
        raise ValueError(f"bar_seconds={bar_s} must divide 900: big hours are replayed in 15-minute pieces")
    lo = datetime(first.year, first.month, first.day, tzinfo=timezone.utc)
    if tail is not None and tail.is_empty():
        tail = None
    if tail is not None:
        own = tail.filter(~pl.col("_carry_spill")) if "_carry_spill" in tail.columns else tail
        if own.is_empty() or own["time"].max() != lo:
            tail = None     # the month before was built only part way: it doesn't reach this one
    if tail is None:
        state = None        # nothing to continue from: replay a lead-in day, like a first month
    carry, carry_acc = _carry_in(tail), _carry_acc_in(tail)
    spill = None
    if tail is not None:
        if "_carry_spill" in tail.columns:
            spill = tail.filter(pl.col("_carry_spill")).select("time", *[c for c in TRADE_SUMS if c in tail.columns])
            tail = tail.filter(~pl.col("_carry_spill"))
        tail = tail.drop([c for c in tail.columns if c.startswith("_carry_")])
    lead = first - timedelta(days=1)
    book, expected = Book(state), None if state is None else state.expected_hour
    if state is not None and carry_acc is not None:
        book.acc[:] = carry_acc       # order flow of the month before's last messages, not yet sampled
    start = first if state is not None else lead
    books = {(d, h): p for d, h, p in raw_hours(raw_root, ex, "orderbook", vsym, start, last, known)}
    # from the same day as the books: continuing a month, the day before was done last month
    # (reading it again would wipe the state carried over from it)
    trades = {(d, h): p for d, h, p in raw_hours(raw_root, ex, "trades", vsym, start, last, known)}
    parts, jumps, tbars = [], [], ([] if spill is None or spill.is_empty() else [spill])
    last_mid, last_grid, last_trade, trade_next = carry
    if last_mid is not None and last_mid["mid"][0] is None:
        book.untrusted_since = last_mid["time"][0]   # the month before ended without a mid
    for d, h in sorted(set(books) | set(trades)):
        hs = datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc)
        rows, good = None, False
        if (d, h) in books:
            rows, _ = io.with_local_copy(books[d, h], lambda f: read_book_file(f, drop_tob=venue in DROP_TOB))
            if venue in SORT_BY_ID and rows.height and not rows["final_update_id"].drop_nulls().is_sorted():
                rows = rows.sort("final_update_id", maintain_order=True, nulls_last=True)
            good = raw_hour_check("orderbook", rows, hs)["bad_share"] <= MAX_BAD_SHARE
        if not good or (expected is not None and hs != expected):
            # the book wasn't recorded continuously: nothing from before may be carried
            # across (a 10-second return or a trade's mid spanning the gap would be wrong)
            last_mid, last_grid = None, None
        mids = [] if last_mid is None else [last_mid]
        if good:
            if expected is not None and hs != expected:
                book.st[K.VALID] = 0
                book.st[K.TOPOK] = 0          # no order flow against the book from before the gap
            expected = hs + timedelta(hours=1)
            pieces = [(hs + timedelta(minutes=15 * q), 15, x) for q, x in _quarters(rows, hs)] \
                if rows.height > BIG_HOUR_ROWS else [(hs, 60, rows)]
            for p0, minutes, x in pieces:
                s0 = p0 + timedelta(seconds=1)
                sec, m = book.replay(x, s0, s0 + timedelta(minutes=minutes), cfg, CHAIN_MODE.get(venue, 0))
                out = in_outage(sec, outages, causal=True)
                sec = sec.with_columns((pl.col("ok") & ~out).alias("ok"))
                parts.append(second_bars(sec, bar_s))
                g = sec.filter(pl.col("time").dt.epoch("s") % JUMP_STEP_S == 0).select(
                    "time", pl.when("ok").then("mid").alias("mid"))
                g2 = g if last_grid is None else pl.concat([last_grid, g])
                jumps.append(jump_bars(g2, bar_s).filter(pl.col("time") > p0))
                last_grid = g2.tail(2)
                mids.append(m)
        del rows
        m = pl.concat(mids) if mids else pl.DataFrame(schema={"time": pl.Int64, "mid": pl.Float64})
        last_mid = m.tail(1) if m.height else None
        if (d, h) in trades:
            tr = normalize_trades(io.read_parquet(trades[d, h], TRADE_COLS, only_existing=True))
            if tr.height and raw_hour_check("trades", tr, hs)["bad_share"] <= MAX_BAD_SHARE:
                t, last_trade = trade_bars(tr, m, bar_s, outages, last_trade if trade_next == hs else None)
                trade_next = hs + timedelta(hours=1)
                tbars.append(t)
    if not parts:
        raise NoBook(f"no raw order book for {venue} {vsym} in {start}..{last}")
    b = pl.concat(parts).unique("time", keep="first")
    jb = pl.concat(jumps).group_by("time").agg(pl.all().sum())
    b = b.join(jb, on="time", how="left")
    if tbars:
        # a bar can be split between two hour files
        tb = pl.concat(tbars, how="diagonal_relaxed").group_by("time").agg(pl.all().sum())
        b = b.join(tb, on="time", how="full", coalesce=True)
    else:
        b = b.with_columns([pl.lit(None, pl.Float64).alias(c) for c in ("_es", "_ev", "_ng", "_dt1", "_dt2")])
    # A trade received just before midnight can carry the exchange's time just after it, and
    # land in a bar of the next month: keep the month's bars to the month, or the next month
    # gets that bar twice.
    # Its sums are handed to the next month instead, which adds them once to that bar.
    hi = datetime(last.year, last.month, last.day, tzinfo=timezone.utc) + timedelta(days=1)
    spill_out = b.filter(pl.col("time") > hi).select("time", *TRADE_SUMS)
    b = b.filter(pl.col("time") <= hi)
    if tail is not None:
        # Trades the exchange stamped before midnight but that arrived after it are in this
        # month's first file: add them to the bar the month before ended on.
        early = b.filter(pl.col("time") <= lo).select("time", *[pl.col(c).alias(f"_e{c}") for c in TRADE_SUMS])
        if early.height:
            tail = tail.join(early, on="time", how="left").with_columns(
                [pl.when(pl.col(c).is_null() & pl.col(f"_e{c}").is_null()).then(None)
                 .otherwise(pl.col(c).fill_null(0) + pl.col(f"_e{c}").fill_null(0)).alias(c) for c in TRADE_SUMS]
            ).drop([f"_e{c}" for c in TRADE_SUMS])
        b = pl.concat([tail, b.filter(pl.col("time") > lo)], how="diagonal_relaxed")
    b = b.sort("time").upsample("time", every=f"{bar_s}s")
    done = finish(b, bar_s, cfg.windows_s)
    return done.select("time", *columns(cfg.windows_s)), _carry_out(b.tail(TAIL_BARS), last_mid, last_grid,
                                                                    last_trade, trade_next, spill_out, book.acc)


def _carry_out(tail: pl.DataFrame, last_mid, last_grid, last_trade, trade_next, spill=None, acc=None) -> pl.DataFrame:
    """The next month's starting point, stored with the internal bars: the last mid, the last
    two 10-second mids and the last trade, as the month ended, and the trade sums of bars
    after the month (rows with _carry_spill set)."""
    def at(df, i, col):
        return df[col][i] if df is not None and df.height > i else None
    grid = last_grid if last_grid is not None and last_grid.height == 2 else None
    tail = tail.with_columns(pl.lit(False).alias("_carry_spill"))
    if spill is not None and spill.height:
        tail = pl.concat([tail, spill.with_columns(pl.lit(True).alias("_carry_spill"))], how="diagonal_relaxed")
    return tail.with_columns(
        pl.lit(at(last_mid, 0, "time"), pl.Int64).alias("_carry_mid_t"),
        pl.lit(at(last_mid, 0, "mid"), pl.Float64).alias("_carry_mid"),
        pl.lit(at(grid, 0, "time"), pl.Datetime("us", "UTC")).alias("_carry_g0_t"),
        pl.lit(at(grid, 0, "mid"), pl.Float64).alias("_carry_g0"),
        pl.lit(at(grid, 1, "time"), pl.Datetime("us", "UTC")).alias("_carry_g1_t"),
        pl.lit(at(grid, 1, "mid"), pl.Float64).alias("_carry_g1"),
        pl.lit(last_trade, pl.Datetime("us", "UTC")).alias("_carry_trade_t"),
        pl.lit(trade_next, pl.Datetime("us", "UTC")).alias("_carry_trade_next"),
        *[pl.lit(None if acc is None else float(acc[i]), pl.Float64).alias(f"_carry_acc_{i}") for i in range(7)])


def _carry_acc_in(tail):
    """Order flow counted after the month before's last sample, or None (older tails)."""
    if tail is None or "_carry_acc_0" not in tail.columns:
        return None
    r = tail.row(-1, named=True)
    acc = [r[f"_carry_acc_{i}"] for i in range(7)]
    return None if any(x is None for x in acc) else np.array(acc, dtype=float)


def _carry_in(tail):
    """(last mid, last grid, last trade, hour the next trade file must start) from a tail
    written by _carry_out; Nones for a tail from 0.14.0 or earlier."""
    if tail is None or "_carry_trade_next" not in tail.columns:
        return None, None, None, None
    r = tail.row(-1, named=True)
    mid = None if r["_carry_mid_t"] is None else pl.DataFrame(
        {"time": [r["_carry_mid_t"]], "mid": [r["_carry_mid"]]}, schema={"time": pl.Int64, "mid": pl.Float64})
    grid = None if r["_carry_g0_t"] is None else pl.DataFrame(
        {"time": [r["_carry_g0_t"], r["_carry_g1_t"]], "mid": [r["_carry_g0"], r["_carry_g1"]]},
        schema={"time": pl.Datetime("us", "UTC"), "mid": pl.Float64})
    return mid, grid, r["_carry_trade_t"], r["_carry_trade_next"]
