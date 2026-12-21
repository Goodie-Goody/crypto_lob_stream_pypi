"""The 0.12.0 extra columns, checked against slow, plain-Python versions of their definitions."""
import math
import random
from datetime import date, datetime, timedelta, timezone
from statistics import mean, pstdev

import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("numba")

from test_features_golden import assert_same

from crypto_lob_stream.export import run_export  # noqa: E402
from crypto_lob_stream.features import build_features, read_features  # noqa: E402
from crypto_lob_stream.features import depth_kernel as K  # noqa: E402
from crypto_lob_stream.features.extra import Book, columns, finish, jump_bars, trade_bars  # noqa: E402
from crypto_lob_stream.features._maic.config import FeatureConfig  # noqa: E402
from crypto_lob_stream.features._maic.features.book import replay as maic_replay  # noqa: E402
from test_features_all_venues import D0, D1, GOLD, SERIES, _as_venue  # noqa: E402

UTC = timezone.utc
T0 = datetime(2025, 7, 1, tzinfo=UTC)
US = int(T0.timestamp()) * 1_000_000
CFG = FeatureConfig(bar_seconds=60, windows_s=(60, 300, 900), book_heal_seconds=20)


def _rows(seconds=600, seed=0, gaps=(), phantom=False):
    """Random messages of several levels on a wandering market. Yields normalised book rows."""
    rng = random.Random(seed)
    mid, rows, uid = 10_000, [], 100
    book = {"bid": {}, "ask": {}}

    def put(t, et, s, p, q, f, u):
        rows.append((t, et, s, p / 100, q, f, u, None))
    t = US + 1000
    for i in range(1, 41):
        for s, g in (("bid", -1), ("ask", 1)):
            book[s][mid + g * i] = 5.0
            put(t, "snapshot", s, mid + g * i, 5.0, None, uid)
    t += 1000
    while t < US + seconds * 1_000_000:
        t += rng.randint(20_000, 400_000)
        uid += 1
        if any(abs(t - US - g * 1_000_000) < 200_000 for g in gaps):
            uid += 3                                  # ids jump: a lost message
        ch = {}
        if rng.random() < 0.2:
            mid += rng.choice([-2, -1, 1, 2])
            if not phantom:
                for p in [p for p in book["bid"] if p >= mid]:
                    ch["bid", p] = 0.0
                for p in [p for p in book["ask"] if p <= mid]:
                    ch["ask", p] = 0.0
        for _ in range(rng.randint(1, 5)):
            s = rng.choice(["bid", "ask"])
            p = mid + (-1 if s == "bid" else 1) * rng.randint(1, 25)
            ch[s, p] = 0.0 if rng.random() < 0.3 else round(rng.uniform(0.1, 9), 3)
        for (s, p), q in ch.items():
            book[s].pop(p, None) if q == 0 else book[s].__setitem__(p, q)
            put(t, "update", s, p, q, uid, uid)
    return pl.DataFrame(rows, orient="row", schema={
        "time": pl.Int64, "event_type": pl.String, "side": pl.String, "price": pl.Float64, "qty": pl.Float64,
        "first_update_id": pl.Int64, "final_update_id": pl.Int64, "prev_final_update_id": pl.Int64}).with_columns(
        pl.col("time").cast(pl.Datetime("us")).dt.replace_time_zone("UTC"))


def _reference(rows, seconds):
    """Dictionaries and sorting; one sample a second. No gaps or crossed books."""
    b, a = {}, {}
    acc, out, prev, msgs = [0.0] * 7, [], None, []
    for r in rows.iter_rows(named=True):
        key = (r["time"], r["event_type"], r["final_update_id"])
        if not msgs or msgs[-1][0] != key:
            msgs.append((key, []))
        msgs[-1][1].append(r)

    def top():
        return sorted(b.items(), reverse=True)[:10], sorted(a.items())[:10]

    def sample():
        tb, ta = top()
        mid = (tb[0][0] + ta[0][0]) / 2
        d = dict(zip(K.SUMS, acc, strict=False), mid=mid)
        (pb, qb), (pa, qa) = tb[0], ta[0]
        d["micro_bps"] = ((qb * pa + qa * pb) / (qa + qb) - mid) / mid * 1e4
        for k in (1, 5, 10):
            x, y = sum(q for _, q in tb[:k]), sum(q for _, q in ta[:k])
            d[f"imb_{k}"], d[f"size_{k}"] = (x - y) / (x + y), (x + y) / 2 * mid
        for k in (2, 5, 10):
            reach_b, reach_a = (mid - min(b)) / mid * 1e4, (max(a) - mid) / mid * 1e4
            d[f"bid_{k}"] = sum(p * q for p, q in b.items() if p >= mid * (1 - k / 1e4)) if reach_b >= k else None
            d[f"ask_{k}"] = sum(p * q for p, q in a.items() if p <= mid * (1 + k / 1e4)) if reach_a >= k else None
        for n in (10, 100, 500):
            for s, lv, sg in (("buy", sorted(a.items()), 1), ("sell", sorted(b.items(), reverse=True), -1)):
                left, coins = n * 1000.0, 0.0
                for p, q in lv:
                    take = min(left, p * q)
                    coins += take / p
                    left -= take
                    if left <= 1e-9:
                        break
                d[f"slip_{s}_{n}k"] = sg * (n * 1000.0 / coins / mid - 1) * 1e4 if left <= 1e-9 else None
        acc[:] = [0.0] * 7
        return d
    nxt = 1
    for (t, et, _), rs in msgs:
        while T0 + timedelta(seconds=nxt) <= t:
            out.append(sample() if b else None)
            nxt += 1
        if et == "snapshot":
            b.clear(); a.clear(); prev = None
        for r in rs:
            lv, i = (b, 3) if r["side"] == "bid" else (a, 5)
            d = r["qty"] - lv.get(r["price"], 0.0)
            if r["qty"] == 0:
                lv.pop(r["price"], None)
            else:
                lv[r["price"]] = r["qty"]
            if prev:
                edge = prev[0][9][0] if r["side"] == "bid" else prev[1][9][0]
                if (r["price"] >= edge) if r["side"] == "bid" else (r["price"] <= edge):
                    acc[i if d > 0 else i + 1] += abs(d) * r["price"]
        now = top()
        if prev:
            mid, e = (now[0][0][0] + now[1][0][0]) / 2, 0.0
            for m in range(10):
                (p1, q1), (p0, q0) = now[0][m], prev[0][m]
                e += q1 * (p1 >= p0) - q0 * (p1 <= p0)
                (p1, q1), (p0, q0) = now[1][m], prev[1][m]
                e += -q1 * (p1 <= p0) + q0 * (p1 >= p0)
                for i, k in enumerate((1, 5, 10)):
                    if m + 1 == k:
                        acc[i] += e * mid
        prev = now
    while nxt <= seconds:
        out.append(sample())
        nxt += 1
    return out


def _close(x, y):
    return (x is None and y is None) or (x is not None and y is not None and math.isclose(x, y, rel_tol=1e-7, abs_tol=1e-6))


@pytest.mark.parametrize("pieces", [1, 4])
def test_samples_match_a_plain_python_book(pieces):
    rows = _rows(600, seed=4)
    want = _reference(rows, 600)
    book, got = Book(), []
    step = 600 // pieces
    for i in range(pieces):                           # the book is carried between calls
        lo, hi = T0 + timedelta(seconds=i * step), T0 + timedelta(seconds=(i + 1) * step)
        x = rows.filter((pl.col("time") >= lo) & (pl.col("time") < hi))
        sec, _ = book.replay(x, lo + timedelta(seconds=1), hi + timedelta(seconds=1), CFG, 0)
        got += sec.to_dicts()
    assert len(got) == len(want) == 600
    for i, (g, w) in enumerate(zip(got, want, strict=False)):
        assert g["ok"]
        for c, v in w.items():
            assert _close(g[c], v), (i, c, g[c], v)
    assert sum(w["slip_buy_500k"] is None for w in want) > 0 and any(w["slip_buy_10k"] for w in want)


@pytest.mark.parametrize("seed,gaps,phantom", [(1, (), False), (2, (100, 300), False), (3, (200,), True)])
def test_same_book_as_maic_replay(seed, gaps, phantom):
    """Lost messages, distrust after them and crossed-book repair must follow MAIC's rules."""
    rows = _rows(600, seed=seed, gaps=gaps, phantom=phantom)
    a, b = T0 + timedelta(seconds=1), T0 + timedelta(seconds=601)
    ph, st = maic_replay(rows, 1.0, start=a, end=b, heal_seconds=20, repair=True)
    bk = Book()
    sec, _ = bk.replay(rows, a, b, CFG, 0)
    assert st.n_gaps == bk.st[K.GAPS] and (st.n_gaps > 0) == bool(gaps) and (st.n_repairs > 0) == phantom
    assert sec["ok"].to_list() == ph["valid"].to_list()
    for mine, theirs in (("mid", "mid"), ("bid_2", "bid_2"), ("ask_5", "ask_5"), ("bid_10", "bid_10"), ("ask_10", "ask_10")):
        x = sec.with_columns(pl.when("ok").then(mine).alias(mine))[mine].to_list()
        y = ph[theirs].fill_nan(None).to_list()
        assert all(_close(p, q) for p, q in zip(x, y, strict=False)), mine
    # and it resumes from MAIC's saved state
    half = T0 + timedelta(seconds=300)
    _, s1 = maic_replay(rows.filter(pl.col("time") < half), 1.0, start=a, end=half + timedelta(seconds=1), heal_seconds=20, repair=True)
    rest, _ = Book(s1).replay(rows.filter(pl.col("time") >= half), half + timedelta(seconds=1), b, CFG, 0)
    assert all(_close(p, q) for p, q in zip(rest["bid_10"], sec["bid_10"][300:], strict=False))


def test_trade_and_jump_formulas():
    rng = random.Random(5)
    us, t = [], US
    for _ in range(400):
        t += int(rng.expovariate(1) * 1e6) + 1000
        us.append(t)
    us.append(us[-1])                                 # two fills at one instant: one arrival
    mids = [(US - 1, 100.0)] + [(x, 100 + rng.uniform(-1, 1)) for x in sorted(rng.sample(us, 100))]
    tr = pl.DataFrame({"time": us, "price": [100 + rng.uniform(-1, 1) for _ in us], "qty": [rng.uniform(1, 2) for _ in us],
                       "is_buyer_maker": [rng.random() < .5 for _ in us]}).with_columns(
        pl.col("time").cast(pl.Datetime("us")).dt.replace_time_zone("UTC"))
    b = trade_bars(tr, pl.DataFrame(mids, schema=["time", "mid"], orient="row"), 60, [])[0].sort("time")
    end = US + 300_000_000
    win = b.filter(pl.col("time").dt.epoch("us") <= end)
    num = den = 0.0
    for r, u in zip(tr.iter_rows(named=True), us, strict=False):
        if u < end:
            m = [v for x, v in mids if x < u][-1]     # the mid strictly before the trade
            num += 2 * (-1 if r["is_buyer_maker"] else 1) * (r["price"] - m) / m * 1e4 * r["price"] * r["qty"]
            den += r["price"] * r["qty"]
    assert win["_es"].sum() / win["_ev"].sum() == pytest.approx(num / den)
    seen = sorted({u for u in us if u < end})
    gaps = [(y - x) / 1e6 for x, y in zip(seen, seen[1:], strict=False)]
    grid = pl.DataFrame({"time": [T0 + timedelta(seconds=10 * i) for i in range(91)],
                         "mid": [100 * math.exp(0.0001 * ((i * 7) % 5) + (0.02 if i > 45 else 0)) for i in range(91)]})
    jb = jump_bars(grid, 60)
    base = pl.DataFrame({"time": [T0 + timedelta(minutes=i + 1) for i in range(15)]}).join(win, on="time", how="left") \
        .join(jb, on="time", how="left").with_columns(
        [pl.lit(1.0).alias(c) for c in ("_mid", "_size_1", "_size_5", "_size_10", "ofi_book_l1_quote",
                                        "ofi_book_l5_quote", "ofi_book_l10_quote")])
    f = finish(base, 60, (300, 900))
    assert f["trade_gap_cv_300s"][4] == pytest.approx(pstdev(gaps) / mean(gaps))
    r = [math.log(y / x) for x, y in zip(grid["mid"], grid["mid"][1:], strict=False)]
    bv = math.pi / 2 * sum(abs(x * y) for x, y in zip(r, r[1:], strict=False))
    assert f["jump_share_900s"][14] == pytest.approx(1 - bv / sum(x * x for x in r)) and f["jump_share_900s"][14] > 0.9


def _build(tmp, cap, sid, a, b, **kw):
    run_export(cap, tmp, [sid], a - timedelta(days=1), b)
    res = build_features(str(tmp), str(tmp), [sid], a, b, log=None, **kw)
    assert all(r["status"] == "ok" for r in res), res
    return read_features(str(tmp), sid)


def test_study_columns_unchanged_and_sides_add_up(tmp_path):
    f = _build(tmp_path, GOLD / "capture", "binance.BTCUSDT", D1, D1)
    want = pl.read_parquet(GOLD / "expected_features.parquet")
    assert f.columns[:len(want.columns)] == want.columns
    assert_same(f.select(want.columns), want)
    assert f.columns[len(want.columns):] == ["qc_book_outage_s", *columns((60, 300, 900)), "book_age_s"]
    for k in (2, 5, 10):
        d = (f[f"bid_depth_{k}bps_mean"] + f[f"ask_depth_{k}bps_mean"] - f[f"book_depth_{k}bps_mean"]).abs().max()
        assert d < 1e-6 * f[f"book_depth_{k}bps_mean"].max()
    assert (f["mid_low"] <= f["mid_high"]).all() and f["ofi_book_l10_900s"].null_count() == 14


@pytest.mark.parametrize("venue", list(SERIES))
def test_extra_columns_are_the_same_on_every_exchange(tmp_path, venue):
    _as_venue(tmp_path / "cap", venue)
    f = _build(tmp_path / "x", tmp_path / "cap", SERIES[venue], D1, D1)
    g = _build(tmp_path / "y", GOLD / "capture", "binance.BTCUSDT", D1, D1)
    for c in columns((60, 300, 900)):
        assert (f[c].is_null() == g[c].is_null()).all(), c
        d = (f[c] - g[c]).abs().max()
        assert d is None or d <= 1e-6 * max(1.0, g[c].abs().max()), (c, d)


def test_month_change_is_seamless(tmp_path):
    """Two months built one after the other equal the same days with the state thrown away and one lead-in."""
    shift = int((datetime(2026, 10, 31, 21, tzinfo=UTC) - T0).total_seconds() * 1000)
    for t in ("depth", "snapshots", "trades"):
        d = pl.read_parquet(str(GOLD / "capture" / t / "binance" / "BTCUSDT" / "*.parquet"))
        d = d.with_columns([pl.col(c) + shift for c in ("timestamp_ms", "exchange_ts") if c in d.columns])
        if t == "snapshots":
            d = d.filter(pl.col("timestamp_ms") == pl.col("timestamp_ms").min())
        day = pl.from_epoch("timestamp_ms", "ms").dt.date()
        for (k,), x in d.with_columns(day.alias("k")).partition_by("k", as_dict=True).items():
            p = tmp_path / "cap" / t / "binance" / "BTCUSDT" / f"{k}.parquet"
            p.parent.mkdir(parents=True, exist_ok=True)
            x.drop("k").write_parquet(p)
    cut = datetime(2026, 11, 1, tzinfo=UTC)
    f = _build(tmp_path / "a", tmp_path / "cap", "binance.BTCUSDT", date(2026, 10, 31), date(2026, 11, 1))
    g = _build(tmp_path / "b", tmp_path / "cap", "binance.BTCUSDT", date(2026, 11, 1), date(2026, 11, 1))
    f, g = (x.filter((pl.col("time") > cut) & (pl.col("time") <= cut + timedelta(hours=2))) for x in (f, g))
    assert f.height == g.height == 120
    for c in columns((60, 300, 900)):
        assert (f[c].is_null() == g[c].is_null()).all(), c
        d = (f[c] - g[c]).abs().max()
        assert d is None or d <= 1e-6 * max(1.0, g[c].abs().max()), (c, d)


def test_months_built_without_extra_are_completed(tmp_path):
    f = _build(tmp_path, GOLD / "capture", "binance.BTCUSDT", D1, D1, extra=False)
    assert "ofi_book_l1_quote" not in f.columns
    f = _build(tmp_path, GOLD / "capture", "binance.BTCUSDT", D1, D1)
    assert "ofi_book_l1_quote" in f.columns
    assert build_features(str(tmp_path), str(tmp_path), ["binance.BTCUSDT"], D1, D1, log=None) == []
    assert D0 < D1
