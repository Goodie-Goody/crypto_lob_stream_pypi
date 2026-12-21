"""Fixes to the extra feature columns from Gemini's audit of features/ (_maic/ is untouched)."""
from datetime import date, datetime, timedelta, timezone

import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("numba")

from test_features_all_venues import FOLDER, GOLD, SERIES, _as_venue  # noqa: E402
from test_features_extra import CFG, T0, US, _build, _rows  # noqa: E402

from crypto_lob_stream.features import build_features  # noqa: E402
from crypto_lob_stream.features.extra import Book, trade_bars  # noqa: E402
from crypto_lob_stream.features.perps import add_perp_columns  # noqa: E402

UTC = timezone.utc
D = date(2025, 7, 1)
H2 = datetime(2025, 7, 1, 2, tzinfo=UTC)


def test_trades_are_not_priced_against_a_book_that_lost_a_message():
    rows = _rows(600, seed=1, gaps=(100,))
    sec, mids = Book().replay(rows, T0 + timedelta(seconds=1), T0 + timedelta(seconds=601), CFG, 0)
    bad = sec.filter(~pl.col("ok") & (pl.col("time") > T0 + timedelta(seconds=101)))
    assert bad.height > 0                                             # the book healed for a while
    # the mid a trade in each of those seconds would be priced against (the last one before it)
    asof = bad.select(pl.col("time").dt.epoch("us").alias("time") - 1).sort("time").join_asof(
        mids.sort("time"), on="time", strategy="backward")
    assert asof["mid"].null_count() == asof.height                    # none: the book couldn't be trusted
    assert mids.filter(pl.col("time") > asof["time"].max())["mid"].drop_nulls().len() > 0     # and back after


def test_the_gap_across_an_hour_boundary_counts():
    t = lambda m, s: datetime(2025, 7, 1, 1, m, s, tzinfo=UTC)  # noqa: E731
    tr = pl.DataFrame({"time": [t(0, 30), t(0, 40)], "price": [1.0, 1.0], "qty": [1.0, 1.0],
                       "is_buyer_maker": [True, False]})
    mids = pl.DataFrame({"time": [US], "mid": [1.0]})
    bars, last = trade_bars(tr, mids, 60, [], prev_t=datetime(2025, 7, 1, 0, 59, 59, tzinfo=UTC))
    row = bars.filter(pl.col("time") == t(1, 0)).row(0, named=True)
    assert row["_ng"] == 2 and row["_dt1"] == pytest.approx(41.0)
    assert last == t(0, 40)


def test_bybit_liquidations_are_kept_when_open_interest_is_still(tmp_path):
    ms = lambda m, s=0: int((datetime(2025, 7, 1, 0, m, s, tzinfo=UTC)).timestamp() * 1000)  # noqa: E731
    base = tmp_path / "raw" / "bybit_linear"
    tables = {
        "funding": pl.DataFrame({"timestamp_ms": [ms(0) + i * 10_000 for i in range(180)],
                                 "funding_rate": [1e-4] * 180, "mark_price": [100.0] * 180}),
        "open_interest": pl.DataFrame({"timestamp_ms": [ms(0)], "open_interest": [5.0],
                                       "open_interest_value": [500.0]}),
        "liquidations": pl.DataFrame({"timestamp_ms": [ms(15, 10)], "exchange_ts": [ms(15, 10)], "price": [100.0],
                                      "quantity": [50.0], "position": ["long"]}),
    }
    for name, df in tables.items():
        p = base / name / "BTCUSDT" / "2025-07-01.parquet"
        p.parent.mkdir(parents=True)
        df.write_parquet(p)
    feats = pl.DataFrame({"time": [datetime(2025, 7, 1, 0, m, tzinfo=UTC) for m in range(1, 30)],
                          "close": [100.0] * 29, "quote_volume": [1e6] * 29})
    g = add_perp_columns(feats, str(tmp_path), "bybit_linear", "BTCUSDT", D, D, 60, (60, 300))
    at16 = g.filter(pl.col("time") == datetime(2025, 7, 1, 0, 16, tzinfo=UTC)).row(0, named=True)
    assert at16["liq_long_quote"] == 5000.0 and at16["qc_liq_known"]
    assert g["qc_liq_known"].all()                     # funding every 10 s shows the feed was up


def _drop_hour(root, venue, table):
    p = root / table / venue / FOLDER[venue] / "2025-07-01.parquet"
    d = pl.read_parquet(p)
    lo = int(H2.timestamp() * 1000)
    d.filter((pl.col("timestamp_ms") < lo) | (pl.col("timestamp_ms") >= lo + 3_600_000)).write_parquet(p)


def test_a_missing_book_hour_is_flagged_as_an_outage(tmp_path):
    from crypto_lob_stream.export import run_export
    from crypto_lob_stream.features import read_features
    _as_venue(tmp_path / "cap", "coinbase")
    x = tmp_path / "x"
    run_export(tmp_path / "cap", x, [SERIES["coinbase"]], D - timedelta(days=1), D)
    (x / "raw" / "coinbase" / "orderbook" / "BTCUSD" / "2025-07-01" / "02.parquet").unlink()   # the hour file is gone
    res = build_features(str(x), str(x), [SERIES["coinbase"]], D, D, log=None)
    assert all(r["status"] == "ok" for r in res), res
    f = read_features(str(x), SERIES["coinbase"])
    hour2 = f.filter((pl.col("time") > H2) & (pl.col("time") <= H2 + timedelta(hours=1)))
    assert hour2.height == 60 and hour2["qc_book_outage_s"].null_count() == 0
    assert (hour2["qc_book_outage_s"] >= 59.0).all()     # the first bar still had its last second of messages


def test_trade_columns_are_blank_where_the_trade_hour_is_missing(tmp_path):
    _as_venue(tmp_path / "cap", "binance_futures")
    _drop_hour(tmp_path / "cap", "binance_futures", "trades")
    f = _build(tmp_path / "x", tmp_path / "cap", SERIES["binance_futures"], D, D)
    gone = f.filter(~pl.col("qc_trades_present"))
    assert gone.height == 60
    for c in ("eff_spread_bps", "eff_spread_bps_900s", "trade_gap_cv_900s"):
        assert gone[c].null_count() == 60, c


def _month_end_capture(root, extra_trade=None, books=True):
    shift = int((datetime(2026, 10, 31, 21, tzinfo=UTC) - datetime(2025, 7, 1, tzinfo=UTC)).total_seconds() * 1000)
    for t in ("depth", "snapshots", "trades"):
        d = pl.read_parquet(str(GOLD / "capture" / t / "binance" / "BTCUSDT" / "*.parquet"))
        d = d.with_columns([pl.col(c) + shift for c in ("timestamp_ms", "exchange_ts") if c in d.columns])
        if t == "snapshots":
            d = d.filter(pl.col("timestamp_ms") == pl.col("timestamp_ms").min())
        if t == "trades" and extra_trade is not None:
            d = pl.concat([d, d.tail(1).with_columns(**extra_trade)]).sort("timestamp_ms")
        day = pl.from_epoch("timestamp_ms", "ms").dt.date()
        for (k,), x in d.with_columns(day.alias("k")).partition_by("k", as_dict=True).items():
            if not books and t != "trades" and k == date(2026, 10, 31):
                continue
            p = root / t / "binance" / "BTCUSDT" / f"{k}.parquet"
            p.parent.mkdir(parents=True, exist_ok=True)
            x.drop("k").write_parquet(p)


def test_a_trade_stamped_after_midnight_does_not_duplicate_a_bar(tmp_path):
    cut = int(datetime(2026, 11, 1, tzinfo=UTC).timestamp() * 1000)
    _month_end_capture(tmp_path / "cap", {"timestamp_ms": pl.lit(cut - 50), "exchange_ts": pl.lit(cut + 100),
                                          "trade_id": pl.lit(10**12)})
    f = _build(tmp_path / "a", tmp_path / "cap", "binance.BTCUSDT", date(2026, 10, 31), date(2026, 11, 1))
    assert f["time"].n_unique() == f.height


def test_a_month_without_order_books_does_not_stop_the_next(tmp_path):
    _month_end_capture(tmp_path / "cap", books=False)
    from crypto_lob_stream.export import run_export
    run_export(tmp_path / "cap", tmp_path / "x", ["binance.BTCUSDT"], date(2026, 10, 30), date(2026, 11, 1))
    res = build_features(str(tmp_path / "x"), str(tmp_path / "x"), ["binance.BTCUSDT"],
                         date(2026, 10, 31), date(2026, 11, 1), log=None)
    assert [r["ym"] for r in res] == ["2026-10", "2026-11"]
    assert res[1]["status"] == "ok", res
