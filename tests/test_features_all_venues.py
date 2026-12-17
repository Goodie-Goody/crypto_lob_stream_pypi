"""0.12.0: features for every exchange.

The main check: MAIC's golden capture is rewritten the way each other exchange
would have sent the same market (OKX in contracts, Binance futures with previous
ids, Coinbase and Kraken with no ids...). The features must then be the golden ones."""
import random
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("numba")

from crypto_lob_stream.exchanges import KrakenExchange  # noqa: E402
from crypto_lob_stream.export import DepthTrimmer, book_rows, clean_trades, export_series, run_export  # noqa: E402
from crypto_lob_stream.features import build_features, read_features  # noqa: E402
from crypto_lob_stream.features.extended import find_outages  # noqa: E402
from crypto_lob_stream.venues import canonical_series, contract_size, expand_series, find_series  # noqa: E402

GOLD = Path(__file__).parent / "data" / "features_golden"
D0, D1 = date(2025, 6, 30), date(2025, 7, 1)
T0 = int(datetime(2025, 7, 1, tzinfo=timezone.utc).timestamp() * 1000)
FOLDER = {"okx_swap": "BTC-USDT-SWAP", "binance_futures": "BTCUSDT", "bybit_linear": "BTCUSDT",
          "coinbase": "BTC-USD", "kraken": "BTC/USD"}
SERIES = {"okx_swap": "okx_swap.BTCUSDT", "binance_futures": "binance_futures.BTCUSDT",
          "bybit_linear": "bybit_linear.BTCUSDT", "coinbase": "coinbase.BTCUSD", "kraken": "kraken.BTCUSD"}


def _write(root, table, venue, df, name="2025-07-01"):
    p = Path(root) / table / venue / FOLDER[venue] / f"{name}.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(p)


def _golden():
    def rd(t):
        return pl.read_parquet(str(GOLD / "capture" / t / "binance" / "BTCUSDT" / "*.parquet")).sort(
            "timestamp_ms", maintain_order=True)
    return rd("depth"), rd("snapshots"), rd("trades")


def _as_venue(root, venue):
    """Write the golden capture as ``venue`` would have sent it."""
    depth, snaps, trades = _golden()
    last, msg_time = pl.col("last_update_id"), pl.col("exchange_ts")
    if venue == "okx_swap":
        contracts = (pl.col("quantity") / 0.01).alias("quantity")
        depth, snaps, trades = (d.with_columns(contracts) for d in (depth, snaps, trades))
        oi = pl.DataFrame({"timestamp_ms": [T0 + 1000], "exchange_ts": [T0 + 900], "open_interest": [5000.0],
                           "open_interest_value": [5000.0 * 0.01 * 100]})
        _write(root, "open_interest", venue, oi)
        depth = depth.with_columns((last - 1).alias("first_update_id"))
    elif venue == "binance_futures":
        depth = depth.with_columns((last - 1).alias("first_update_id"))
        # the first message after each REST snapshot starts before the snapshot
        after = depth.join(snaps.select((last + 1).alias("last_update_id")).unique(), on="last_update_id", how="semi")
        assert after.height == 6
        depth = depth.with_columns(pl.when(last.is_in(after["last_update_id"].implode()))
                                   .then(last - 4).otherwise(pl.col("first_update_id")).alias("first_update_id"))
    elif venue == "bybit_linear":
        depth = depth.with_columns(last.alias("first_update_id"))
    else:
        depth = depth.with_columns(msg_time.alias("first_update_id"), msg_time.alias("last_update_id"))
        snaps = snaps.with_columns(pl.col("timestamp_ms").alias("last_update_id"))
    trades = trades.with_columns(pl.col("trade_id") + 1)      # 0 means "no id"
    for t, d in (("depth", depth), ("snapshots", snaps), ("trades", trades)):
        _write(root, t, venue, d)


def _assert_golden(got, skip=()):
    want = pl.read_parquet(GOLD / "expected_features.parquet")
    assert got.columns[:3] == want.columns[:3] and got.height == want.height
    assert set(want.columns) <= set(got.columns)
    for c in want.columns:
        if c in ("asset", "venue", "symbol", *skip):
            continue
        a, b = got[c], want[c]
        if b.dtype.is_float():
            a, b = a.fill_nan(None), b.fill_nan(None)
            assert (a.is_null() == b.is_null()).all(), c
            d = ((a - b).abs() / b.abs().clip(1e-9)).max()
            assert d is None or d < 1e-6, (c, d)
        else:
            assert a.equals(b, null_equal=True), c


@pytest.mark.parametrize("venue", list(SERIES))
def test_same_market_gives_the_same_features(tmp_path, venue):
    _as_venue(tmp_path / "cap", venue)
    assert find_series(tmp_path / "cap") == [SERIES[venue]]
    run_export(tmp_path / "cap", tmp_path, ["all"], D0, D1)
    res = build_features(str(tmp_path), str(tmp_path), [SERIES[venue]], D1, D1, log=None)
    assert [r["status"] for r in res] == ["ok"], res
    q = res[0]["quality"]
    assert q["book_gaps"] in (0, None) and q["book_outage_s"] == 0
    # prices and sizes differ only by rounding
    _assert_golden(read_features(str(tmp_path), SERIES[venue]))


@pytest.mark.parametrize("venue", ["binance_futures", "okx_swap", "bybit_linear"])
def test_a_lost_message_is_seen(tmp_path, venue):
    _as_venue(tmp_path / "cap", venue)
    p = tmp_path / "cap" / "depth" / venue / FOLDER[venue] / "2025-07-01.parquet"
    d = pl.read_parquet(p)
    d.with_row_index("i").filter(pl.col("i") != 5000).drop("i").write_parquet(p)
    run_export(tmp_path / "cap", tmp_path, [SERIES[venue]], D0, D1)
    q = build_features(str(tmp_path), str(tmp_path), [SERIES[venue]], D1, D1, log=None)[0]["quality"]
    assert q["book_gaps"] == 1 and q["book_heals"] == 1


@pytest.mark.parametrize("venue", ["coinbase", "kraken"])
def test_disconnect_without_ids_is_not_a_valid_book(tmp_path, venue):
    """20 minutes with no data, then a reconnect snapshot: those seconds give no book numbers."""
    _as_venue(tmp_path / "cap", venue)
    a, b = T0 + 90 * 60_000, T0 + 110 * 60_000
    ts = pl.col("timestamp_ms")
    for t in ("depth", "trades"):
        p = tmp_path / "cap" / t / venue / FOLDER[venue] / "2025-07-01.parquet"
        pl.read_parquet(p).filter((ts < a) | (ts >= b)).write_parquet(p)
    p = tmp_path / "cap" / "snapshots" / venue / FOLDER[venue] / "2025-07-01.parquet"
    s = pl.read_parquet(p)
    again = s.filter(ts == ts.min()).with_columns(pl.lit(b).alias("timestamp_ms"), pl.lit(b).alias("last_update_id"))
    pl.concat([s, again]).sort("timestamp_ms", maintain_order=True).write_parquet(p)
    run_export(tmp_path / "cap", tmp_path, [SERIES[venue]], D0, D1)
    build_features(str(tmp_path), str(tmp_path), [SERIES[venue]], D1, D1, log=None)
    f = read_features(str(tmp_path), SERIES[venue])
    t0 = datetime(2025, 7, 1, tzinfo=timezone.utc)
    gap = f.filter((pl.col("time") > t0 + timedelta(minutes=91)) & (pl.col("time") <= t0 + timedelta(minutes=110)))
    assert gap.height == 19
    assert (gap["qc_book_valid_frac"] == 0).all() and (gap["qc_book_outage_s"] == 60).all()
    assert gap["book_depth_2bps_min"].null_count() == gap.height
    ok = f.filter(pl.col("time") > t0 + timedelta(minutes=111))
    assert (ok["qc_book_valid_frac"] == 1).all() and (ok["qc_book_outage_s"] == 0).all()


def test_short_silence_is_quiet_unless_a_snapshot_follows(tmp_path):
    def hour(snapshot_at=None):
        t = [T0 + i * 1000 for i in range(100)] + [T0 + 130_000 + i * 1000 for i in range(100)]
        df = pl.DataFrame({"event_time": t, "event_type": ["update"] * 200})
        if snapshot_at:
            df = pl.concat([df, pl.DataFrame({"event_time": [snapshot_at], "event_type": ["snapshot"]})]).sort("event_time")
        p = tmp_path / f"{snapshot_at}.parquet"
        df.write_parquet(p)
        return [str(p)]
    assert find_outages(hour(), T0, T0 + 230_000) == []
    assert find_outages(hour(T0 + 130_000), T0, T0 + 230_000) == [(T0 + 99_000, T0 + 130_000)]
    assert find_outages(hour(), T0, T0 + 3_600_000) == [(T0 + 229_000, T0 + 3_600_000)]


def _kraken_session(levels, n=4000, seed=1):
    """A market with a deep book, and what Kraken would send a subscriber to that many levels."""
    rng = random.Random(seed)
    full = {"bid": {}, "ask": {}}
    mid = 10_000
    for i in range(1, levels + 55):
        full["bid"][mid - i] = full["ask"][mid + i] = 1.0

    def view():
        return {s: dict(sorted(full[s].items(), reverse=s == "bid")[:levels]) for s in full}
    seen, msgs = view(), []
    first = {s: dict(v) for s, v in seen.items()}
    for _ in range(n):
        s = rng.choice(["bid", "ask"])
        bb, ba = max(full["bid"]), min(full["ask"])
        if rng.random() < 0.45 and len(full[s]) > levels + 15:
            full[s].pop(rng.choice(sorted(full[s], reverse=s == "bid")[:levels + 5]))
        else:
            p = rng.randint(bb - levels - 15, ba - 1) if s == "bid" else rng.randint(bb + 1, ba + levels + 15)
            full[s][p] = round(rng.uniform(0.1, 5), 3)
        now = view()
        out = {"bids": [], "asks": []}
        for side, key in (("bid", "bids"), ("ask", "asks")):
            edge = (min if side == "bid" else max)(now[side])
            for p, q in now[side].items():
                if seen[side].get(p) != q:
                    out[key].append((p, q))
            for p in seen[side]:                      # only removals still inside the range are announced
                if p not in now[side] and (p > edge if side == "bid" else p < edge):
                    out[key].append((p, 0.0))
        seen = now
        if out["bids"] or out["asks"]:
            msgs.append((out, {k: dict(v) for k, v in now.items()}))
    return first, msgs


@pytest.mark.parametrize("levels", [25, 100])      # captures up to 0.11.0, and from 0.12.0
def test_kraken_levels_pushed_out_are_removed(levels):
    first, msgs = _kraken_session(levels)
    kr = KrakenExchange()
    kr._book_depth = levels
    kr.update_book_and_checksum({"symbol": "BTC/USD", "bids": [{"price": p, "qty": q} for p, q in first["bid"].items()],
                                 "asks": [{"price": p, "qty": q} for p, q in first["ask"].items()]}, True)
    snap = pl.DataFrame([{"timestamp_ms": T0, "side": s, "price": float(p), "quantity": q, "last_update_id": T0}
                         for s in first for p, q in first[s].items()])
    rows = []
    for i, (m, _) in enumerate(msgs):
        t = T0 + 10 * (i + 1)
        rows += [{"timestamp_ms": t, "exchange_ts": t, "side": s, "price": float(p), "quantity": q,
                  "first_update_id": t, "last_update_id": t} for s, k in (("bid", "bids"), ("ask", "asks")) for p, q in m[k]]
    depth = pl.DataFrame(rows)
    trim = DepthTrimmer()
    half = T0 + 10 * (len(msgs) // 2)                 # two pieces: the book is carried over
    out = pl.concat([book_rows("kraken", depth.filter(pl.col("timestamp_ms") <= half), snap, trim=trim),
                     book_rows("kraken", depth.filter(pl.col("timestamp_ms") > half), pl.DataFrame(), trim=trim)])
    assert out.height > depth.height + snap.height    # removals were added
    book, states = {"bid": {}, "ask": {}}, {}
    for r in out.iter_rows(named=True):
        if r["quantity"] == 0:
            book[r["side"]].pop(r["price"], None)
        else:
            book[r["side"]][r["price"]] = r["quantity"]
        states[r["event_time"]] = {s: dict(v) for s, v in book.items()}
    for i, (m, truth) in enumerate(msgs):
        kr.update_book_and_checksum({"symbol": "BTC/USD", "bids": [{"price": p, "qty": q} for p, q in m["bids"]],
                                     "asks": [{"price": p, "qty": q} for p, q in m["asks"]]}, False)
        got = states[T0 + 10 * (i + 1)]
        assert got == {s: {float(p): q for p, q in truth[s].items()} for s in truth}, i
        mirror = kr._books["BTC/USD"]
        assert all(set(got[s]) == set(mirror[s]) for s in got), i


def test_kraken_updates_before_any_snapshot_are_left_out():
    d = pl.DataFrame({"timestamp_ms": [T0], "exchange_ts": [T0], "side": ["bid"], "price": [1.0], "quantity": [1.0],
                      "first_update_id": [T0], "last_update_id": [T0]})
    assert book_rows("kraken", d, pl.DataFrame(), trim=DepthTrimmer()).height == 0


def test_kraken_book_is_picked_up_from_an_earlier_day(tmp_path):
    _as_venue(tmp_path / "cap", "kraken")
    p = tmp_path / "cap" / "snapshots" / "kraken" / "BTC" / "USD" / "2025-07-01.parquet"
    s = pl.read_parquet(p)
    s.filter(pl.col("timestamp_ms") == pl.col("timestamp_ms").min()).with_columns(
        pl.lit(T0 - 60_000).alias("timestamp_ms")).write_parquet(p.with_name("2025-06-30.parquet"))
    p.unlink()
    st = export_series(tmp_path / "cap", tmp_path, "kraken.BTC/USD", D1, D1)
    assert st["book_rows"] >= 21_600


def test_trades_that_are_not_trades_and_repeats():
    t = pl.DataFrame({"trade_id": [5, 6, 6, 7, 0, 0], "price": [10.0, 10.0, 10.0, 0.0, 10.0, 10.0],
                      "quantity": [1.0, 1.0, 1.0, 0.0, 1.0, 1.0]})
    recent = []
    out, n_not, n_rep = clean_trades(t, recent)
    assert out["trade_id"].to_list() == [5, 6, 0, 0] and (n_not, n_rep) == (1, 1)
    out, _, n_rep = clean_trades(t.head(1).vstack(t.head(1).with_columns(pl.lit(9).alias("trade_id").cast(pl.Int64))), recent)
    assert out["trade_id"].to_list() == [9] and n_rep == 1


def test_contract_size():
    assert contract_size("BTCUSDT", None, None) == 0.01
    assert contract_size("BTCUSDT", 650.0, 65_000.0) == 0.01
    assert contract_size("PEPEUSDT", 101.0, 1e-5) == 1e7            # measured, snapped to a power of ten
    with pytest.raises(ValueError, match="does not fit"):
        contract_size("BTCUSDT", 6500.0, 65_000.0)
    with pytest.raises(ValueError, match="unknown"):
        contract_size("NEWUSDT", None, None)
    assert contract_size("NEWUSDT", None, None, override=5.0) == 5.0


def test_series_names(tmp_path):
    assert canonical_series("kraken.btc/usd") == "kraken.BTCUSD"
    assert canonical_series("okx_swap.BTC-USDT-SWAP") == "okx_swap.BTCUSDT"
    with pytest.raises(ValueError):
        canonical_series("bitmex.XBTUSD")
    for v, a in (("okx", "BTC-USDT"), ("kraken", "ETH/USD"), ("kraken", "BTC/USD")):
        (tmp_path / "depth" / v / a).mkdir(parents=True)
        (tmp_path / "depth" / v / a / "2025-07-01.parquet").touch()
    assert find_series(tmp_path) == ["okx.BTCUSDT", "kraken.BTCUSD", "kraken.ETHUSD"]
    assert expand_series(["kraken", "okx.BTCUSDT"], tmp_path) == ["kraken.BTCUSD", "kraken.ETHUSD", "okx.BTCUSDT"]


@pytest.mark.parametrize("venue", ["binance_futures", "bybit_linear", "okx_swap"])
def test_perpetual_columns(tmp_path, venue):
    _as_venue(tmp_path / "cap", venue)
    k = 0.01 if venue == "okx_swap" else 1.0          # coins per unit sent
    secs = list(range(0, 4 * 3600, 30))               # the feed stops after four hours
    at = [T0 + s * 1000 for s in secs]
    _write(tmp_path / "cap", "funding", venue, pl.DataFrame({
        "timestamp_ms": at, "exchange_ts": at, "mark_price": [None if venue == "okx_swap" else 100.0] * len(at),
        "funding_rate": [1e-4 if s < 3600 else 2e-4 for s in secs]}, schema_overrides={"mark_price": pl.Float64}))
    _write(tmp_path / "cap", "open_interest", venue, pl.DataFrame({
        "timestamp_ms": at, "exchange_ts": at, "open_interest": [(50.0 if s < 7200 else 100.0) / k for s in secs],
        "open_interest_value": [None if venue == "binance_futures" else (50.0 if s < 7200 else 100.0) * 100 for s in secs]},
        schema_overrides={"open_interest_value": pl.Float64}))
    long_side, short_side = ("buy", "sell") if venue == "bybit_linear" else ("sell", "buy")
    lt = T0 + 3 * 3600_000 + 10_000                   # 03:00:10, so the bar ending 03:01
    _write(tmp_path / "cap", "liquidations", venue, pl.DataFrame({
        "timestamp_ms": [lt + 100, lt + 200, lt + 300], "exchange_ts": [lt, lt, lt + 60_000],
        "side": [long_side, long_side, short_side], "price": [100.0, 100.0, 100.0],
        "quantity": [2.0 / k, 1.0 / k, 4.0 / k]}))
    run_export(tmp_path / "cap", tmp_path, [SERIES[venue]], D0, D1)
    res = build_features(str(tmp_path), str(tmp_path), [SERIES[venue]], D1, D1, log=None)
    assert res[0]["status"] == "ok", res
    f = read_features(str(tmp_path), SERIES[venue])
    _assert_golden(f)                                 # the shared columns are untouched

    def row(minute):
        return f.filter(pl.col("time") == datetime(2025, 7, 1, tzinfo=timezone.utc) + timedelta(minutes=minute)).row(0, named=True)
    # the bar ending exactly when a new value arrives must not see it
    assert row(60)["funding_rate"] == 1e-4 and row(61)["funding_rate"] == 2e-4
    assert row(120)["oi_base"] == pytest.approx(50) and row(121)["oi_base"] == pytest.approx(100)
    assert row(121)["oi_quote"] == pytest.approx(10_000)
    assert row(121)["oi_chg_60s"] == pytest.approx(0.693147, abs=1e-5) and row(122)["oi_chg_60s"] == pytest.approx(0)
    a, b = row(181), row(182)
    assert a["liq_long_quote"] == pytest.approx(300) and a["liq_long_n"] == 2 and a["liq_short_quote"] == 0
    assert b["liq_short_quote"] == pytest.approx(400) and b["liq_long_quote"] == 0
    assert b["liq_long_quote_300s"] == pytest.approx(300) and b["liq_short_quote_300s"] == pytest.approx(400)
    vol = f.filter((pl.col("time") > datetime(2025, 7, 1, 2, 57, tzinfo=timezone.utc)) & (pl.col("time") <= b["time"]))["quote_volume"].sum()
    assert b["liq_share_300s"] == pytest.approx(700 / vol)
    assert row(170)["liq_long_quote"] == 0 and row(170)["qc_liq_known"]
    late = row(255)                                   # 15 min after the feed stopped: unknown, not zero
    assert not late["qc_liq_known"] and late["liq_long_quote"] is None and late["funding_rate"] == 2e-4
    assert row(305)["funding_rate"] is None           # over an hour old
    if venue == "okx_swap":
        assert f["mark_price"].null_count() == f.height


def test_cli_all(tmp_path):
    for v in ("coinbase", "okx_swap"):
        _as_venue(tmp_path / "cap", v)
    r = subprocess.run([sys.executable, "-m", "crypto_lob_stream.cli", "features", "--src", str(tmp_path / "cap"),
                        "--out", str(tmp_path / "out"), "--series", "all", "--start", "2025-07-01", "--end", "2025-07-01"],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert sorted(p.name for p in (tmp_path / "out" / "features").iterdir()) == ["coinbase.BTCUSD", "okx_swap.BTCUSDT"]


@pytest.mark.parametrize("name", ["2025-07-01-010030", "2025-07-01"])
@pytest.mark.parametrize("venue", ["binance_futures", "okx_swap", "coinbase", "kraken"])
def test_no_rows_lost_whatever_the_file_size(tmp_path, venue, name):
    """Busy hours are written in pieces; a capture saved hourly or daily must still come out whole."""
    _as_venue(tmp_path / "cap", venue)
    want = 0
    for t in ("depth", "snapshots", "trades"):
        p = tmp_path / "cap" / t / venue / FOLDER[venue] / "2025-07-01.parquet"
        d = pl.read_parquet(p).filter(pl.col("timestamp_ms") < T0 + 3_600_000)
        p.unlink()
        d.write_parquet(p.with_name(f"{name}.parquet"))
        want += d.height if t != "trades" else 0
    st = export_series(tmp_path / "cap", tmp_path, SERIES[venue], D1, D1)
    assert st["book_rows"] == want
    path = next((tmp_path / "raw" / venue / "orderbook").rglob("00.parquet"))
    out = pl.read_parquet(path)
    assert out.height == want and out["event_time"].is_sorted()


def test_out_option_after_a_subcommand(tmp_path, monkeypatch):
    """'--out' of a subcommand must not be read as a short form of the main '--output' (Python < 3.12)."""
    from crypto_lob_stream import cli
    seen = {}
    monkeypatch.setattr(cli, "run_manifest", lambda folder, out: seen.update(out=out))
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "manifest", str(tmp_path), "--out", "m.csv"])
    cli.main()
    assert seen == {"out": "m.csv"}
