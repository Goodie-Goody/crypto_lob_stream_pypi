"""Fixes to the extra feature columns from Gemini's audit of features/ (_maic/ is untouched)."""
from datetime import date, datetime, timedelta, timezone

import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("numba")

from test_features_all_venues import FOLDER, GOLD, SERIES, _as_venue  # noqa: E402
from test_features_extra import CFG, T0, US, _build, _rows  # noqa: E402

import numpy as np  # noqa: E402

from crypto_lob_stream.features import build_features  # noqa: E402
from crypto_lob_stream.features import depth_kernel as K  # noqa: E402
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


def test_continuing_a_month_does_not_reread_last_months_trades(monkeypatch):
    import types

    from crypto_lob_stream.features import extra
    asked = []
    monkeypatch.setattr(extra, "raw_hours", lambda root, ex, table, sym, a, b, known: (asked.append((table, a)), [])[1])
    state = types.SimpleNamespace(bids={}, asks={}, bids_t={}, asks_t={}, valid=True, last_final_id=None,
                                  heal_until_us=-1, expected_hour=None)
    tail = pl.DataFrame({"time": [datetime(2026, 11, 1, tzinfo=UTC)]})
    with pytest.raises(extra.NoBook):                            # no files at all: fine, we only look at what it asked for
        extra.build_extra("r", "binance", "BTCUSDT", date(2026, 11, 1), date(2026, 11, 30), CFG, set(), state, [], tail)
    assert ("trades", date(2026, 11, 1)) in asked and ("trades", date(2026, 10, 31)) not in asked


def test_outages_are_looked_for_up_to_midnight_only(tmp_path, monkeypatch):
    """Looking past midnight into a day not yet recorded made its last seconds an outage."""
    from crypto_lob_stream.features import extended
    ends, real = [], extended.find_outages
    monkeypatch.setattr(extended, "find_outages", lambda files, a, b: (ends.append(b), real(files, a, b))[1])
    _as_venue(tmp_path / "cap", "coinbase")
    _build(tmp_path / "x", tmp_path / "cap", SERIES["coinbase"], D, D)
    midnight = int(datetime(2025, 7, 2, tzinfo=UTC).timestamp() * 1000)
    assert ends and all(e == midnight for e in ends)


def test_a_next_hour_trade_stamped_before_the_previous_one_adds_no_gap():
    t = lambda ms: datetime(2025, 7, 1, 1, 0, 0, ms * 1000, tzinfo=UTC)  # noqa: E731
    tr = pl.DataFrame({"time": [t(50), t(200)], "price": [1.0, 1.0], "qty": [1.0, 1.0], "is_buyer_maker": [True, False]})
    bars, _ = trade_bars(tr, pl.DataFrame({"time": [US], "mid": [1.0]}), 60, [], prev_t=t(100))
    row = bars.row(0, named=True)
    assert row["_ng"] == 1 and row["_dt1"] == pytest.approx(0.15) and row["_dt1"] > 0


def test_an_empty_side_ends_the_mid():
    T = lambda s: T0 + timedelta(seconds=s)  # noqa: E731
    rows = pl.DataFrame({"time": [T(1), T(1), T(2)], "event_type": ["snapshot", "snapshot", "update"],
                         "side": ["bid", "ask", "bid"], "price": [99.0, 101.0, 99.0], "qty": [1.0, 1.0, 0.0],
                         "first_update_id": [None, None, 2], "final_update_id": [1, 1, 2],
                         "prev_final_update_id": [None, None, None]},
                        schema_overrides={"first_update_id": pl.Int64, "prev_final_update_id": pl.Int64}).with_columns(
        pl.col("time").dt.replace_time_zone("UTC").dt.cast_time_unit("us"))
    _, mids = Book().replay(rows, T(1), T(4), CFG, 0)
    assert mids["mid"].to_list()[-1] is None                   # after the last bid went: no mid


def test_an_empty_side_on_a_replays_first_message_ends_the_carried_mid():
    T = lambda s: T0 + timedelta(seconds=s)  # noqa: E731
    schema = {"first_update_id": pl.Int64, "prev_final_update_id": pl.Int64}

    def frame(d):
        return pl.DataFrame(d, schema_overrides=schema).with_columns(
            pl.col("time").dt.replace_time_zone("UTC").dt.cast_time_unit("us"))
    book = Book()
    hour0 = frame({"time": [T(1), T(1)], "event_type": ["snapshot", "snapshot"], "side": ["bid", "ask"],
                   "price": [99.0, 101.0], "qty": [1.0, 1.0], "first_update_id": [None, None],
                   "final_update_id": [1, 1], "prev_final_update_id": [None, None]})
    _, m0 = book.replay(hour0, T(1), T(3600), CFG, 0)
    assert m0["mid"].to_list() == [100.0]
    hour1 = frame({"time": [T(3601)], "event_type": ["update"], "side": ["bid"], "price": [99.0], "qty": [0.0],
                   "first_update_id": [2], "final_update_id": [2], "prev_final_update_id": [None]})
    _, m1 = book.replay(hour1, T(3601), T(7200), CFG, 0)
    assert m1.height and m1["mid"].to_list()[-1] is None    # the next hour starts by ending last hour's mid


def test_a_trusted_mid_comes_back_when_healing_ends_between_messages():
    T = lambda s: T0 + timedelta(seconds=s)  # noqa: E731
    rows = pl.DataFrame({"time": [T(1), T(1), T(10), T(40)], "event_type": ["snapshot", "snapshot", "update", "update"],
                         "side": ["bid", "ask", "bid", "bid"], "price": [99.0, 101.0, 98.0, 97.0],
                         "qty": [1.0, 1.0, 1.0, 1.0], "first_update_id": [None, None, 5, 6],
                         "final_update_id": [1, 1, 5, 6], "prev_final_update_id": [None, None, None, None]},
                        schema_overrides={"first_update_id": pl.Int64, "prev_final_update_id": pl.Int64}).with_columns(
        pl.col("time").dt.replace_time_zone("UTC").dt.cast_time_unit("us"))
    _, mids = Book().replay(rows, T(1), T(60), CFG, 0)        # ids jump at 10 s: healing until 30 s
    at = lambda s: mids.filter(pl.col("time") < int(T(s).timestamp() * 1e6)).tail(1)["mid"][0]  # noqa: E731
    assert at(20) is None                                     # still healing
    assert at(31) == 100.0                                    # healed at 30 s, before the next message at 40 s


def test_a_failed_trade_file_read_is_an_error_not_an_empty_month(tmp_path, monkeypatch):
    from crypto_lob_stream.features import extended, extra
    _as_venue(tmp_path / "cap", "binance_futures")
    _build(tmp_path / "x", tmp_path / "cap", SERIES["binance_futures"], D, D)
    job = {"sid": SERIES["binance_futures"], "ym": "2025-07", "prev_ym": "2025-06", "raw_root": str(tmp_path / "x"),
           "data_root": str(tmp_path / "y"), "first": D.isoformat(), "last": D.isoformat(),
           "features": {"bar_seconds": 60, "windows_s": (60, 300, 900)},
           "out": str(next((tmp_path / "x").rglob("features/**/2025-07.parquet")))}

    def gone(*a, **k):
        raise FileNotFoundError("a trade file went missing")
    monkeypatch.setattr(extra, "build_extra", gone)
    res = extended.add_extra(job, {"status": "ok", "seconds": 0.0})
    assert res["status"] == "error" and "a trade file went missing" in res["detail"]
    assert not (tmp_path / "y" / "extra_state").exists()     # not marked done


def test_a_month_without_order_books_leaves_a_marker_that_reads_back(tmp_path):
    _month_end_capture(tmp_path / "cap", books=False)
    from crypto_lob_stream.export import run_export
    run_export(tmp_path / "cap", tmp_path / "x", ["binance.BTCUSDT"], date(2026, 10, 30), date(2026, 11, 1))
    build_features(str(tmp_path / "x"), str(tmp_path / "x"), ["binance.BTCUSDT"],
                   date(2026, 10, 31), date(2026, 10, 31), log=None)
    marker = next((tmp_path / "x").rglob("extra_state/**/2026-10.parquet"))
    assert pl.read_parquet(marker).schema == {"time": pl.Datetime("us", "UTC")}


def test_a_trade_stamped_after_midnight_counts_in_the_next_month(tmp_path):
    cut = int(datetime(2026, 11, 1, tzinfo=UTC).timestamp() * 1000)
    spill = {"timestamp_ms": pl.lit(cut - 50), "exchange_ts": pl.lit(cut + 100), "trade_id": pl.lit(10**12),
             "price": pl.col("price") * 1.01}
    _month_end_capture(tmp_path / "c1", spill)
    _month_end_capture(tmp_path / "c0")
    bar = datetime(2026, 11, 1, 0, 1, tzinfo=UTC)
    with_it = _build(tmp_path / "a", tmp_path / "c1", "binance.BTCUSDT", date(2026, 10, 31), date(2026, 11, 1))
    without = _build(tmp_path / "b", tmp_path / "c0", "binance.BTCUSDT", date(2026, 10, 31), date(2026, 11, 1))
    a = with_it.filter(pl.col("time") == bar)["eff_spread_bps"][0]
    b = without.filter(pl.col("time") == bar)["eff_spread_bps"][0]
    assert a is not None and a != b                           # the trade is in November's first bar


def test_bybit_liquidations_are_kept_when_funding_is_still(tmp_path):
    ms = lambda m, s=0: int((datetime(2025, 7, 1, 0, m, s, tzinfo=UTC)).timestamp() * 1000)  # noqa: E731
    base = tmp_path / "raw" / "bybit_linear"
    tables = {
        "funding": pl.DataFrame({"timestamp_ms": [ms(0)], "funding_rate": [1e-4], "mark_price": [100.0]}),
        "open_interest": pl.DataFrame({"timestamp_ms": [ms(0) + i * 10_000 for i in range(180)],
                                       "open_interest": [5.0] * 180, "open_interest_value": [500.0] * 180}),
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
    assert g["qc_liq_known"].all()                     # open interest every 10 s shows the feed was up


def _photos(seconds):
    t = [T0 + timedelta(seconds=s) for s in range(1, seconds + 1)]
    return pl.DataFrame({"time": t, "valid": [True] * seconds, "mid": [100.0] * seconds})


def test_outage_blanking_uses_only_what_was_known_at_the_time():
    from crypto_lob_stream.features.extended import _mark_outages
    ms = lambda s: int((T0 + timedelta(seconds=s)).timestamp() * 1000)  # noqa: E731
    p = _mark_outages(_photos(300), [(ms(10), ms(130)), (ms(200), ms(210))])
    sec = lambda s: p.filter(pl.col("time") == T0 + timedelta(seconds=s)).row(0, named=True)  # noqa: E731
    assert sec(40)["mid"] == 100.0 and sec(40)["_out"]       # 30 s into a silence: not yet known to be an outage
    assert sec(71)["mid"] is None and not sec(71)["valid"]   # a minute in: known, blanked
    assert sec(205)["mid"] == 100.0 and sec(205)["_out"]     # a short reconnect: only known afterwards
    assert p["_out"].sum() == 120 + 10                       # the quality count still has every second


def test_a_trade_keeps_its_mid_until_the_outage_was_known():
    ms = lambda s: int((T0 + timedelta(seconds=s)).timestamp() * 1000)  # noqa: E731
    tr = pl.DataFrame({"time": [T0 + timedelta(seconds=40), T0 + timedelta(seconds=100)], "price": [101.0, 101.0],
                       "qty": [1.0, 1.0], "is_buyer_maker": [False, False]})
    bars, _ = trade_bars(tr, pl.DataFrame({"time": [US], "mid": [100.0]}), 60, [(ms(10), ms(130))])
    got = {r["time"]: r["_ev"] for r in bars.iter_rows(named=True)}
    assert got[T0 + timedelta(seconds=60)] == 101.0          # 30 s in: priced
    assert got[T0 + timedelta(seconds=120)] == 0.0           # 90 s in: no mid


def test_book_age_is_the_time_since_the_last_message_before(tmp_path):
    import numpy as np

    from crypto_lob_stream.features.extended import book_age
    ms = lambda s: int((T0 + timedelta(seconds=s)).timestamp() * 1000)  # noqa: E731
    f1, f2 = tmp_path / "a.parquet", tmp_path / "b.parquet"
    pl.DataFrame({"event_time": [ms(5), ms(10), ms(30)]}).write_parquet(f1)
    pl.DataFrame({"event_time": [ms(100), ms(150)]}).write_parquet(f2)
    age = book_age([str(f1), str(f2)], np.array([ms(1), ms(10), ms(60), ms(100), ms(120), ms(200)]))
    assert np.isnan(age[0])
    assert age[1:].tolist() == [5.0, 30.0, 70.0, 20.0, 50.0]  # strictly before: at 10 s the 10 s message isn't seen


# ── Round 3 (Gemini on #57) ─────────────────────────────────────────────────

def _seam(tmp_path, cap, name):
    """Nov 1's first quarter hour: built continuing from October, and built fresh with a lead-in day."""
    from crypto_lob_stream.export import run_export
    from crypto_lob_stream.features import read_features
    both = _build(tmp_path / f"{name}2", cap, "binance.BTCUSDT", date(2026, 10, 31), date(2026, 11, 1))
    run_export(cap, tmp_path / f"{name}1", ["binance.BTCUSDT"], date(2026, 10, 31), date(2026, 11, 1))
    build_features(str(tmp_path / f"{name}1"), str(tmp_path / f"{name}1"), ["binance.BTCUSDT"],
                   date(2026, 11, 1), date(2026, 11, 1), log=None)
    fresh = read_features(str(tmp_path / f"{name}1"), "binance.BTCUSDT")
    window = (pl.col("time") > datetime(2026, 11, 1, tzinfo=UTC)) & \
        (pl.col("time") <= datetime(2026, 11, 1, 0, 15, tzinfo=UTC))
    return both.filter(window).sort("time"), fresh.filter(window).sort("time")


def test_a_trade_from_before_midnight_that_arrives_after_it_counts_once(tmp_path):
    cut = int(datetime(2026, 11, 1, tzinfo=UTC).timestamp() * 1000)
    _month_end_capture(tmp_path / "cap", {"timestamp_ms": pl.lit(cut + 20), "exchange_ts": pl.lit(cut - 20),
                                          "trade_id": pl.lit(10**12), "price": pl.col("price") * 1.01,
                                          "quantity": pl.lit(10.0)})
    cont, fresh = _seam(tmp_path, tmp_path / "cap", "t")
    for c in ("eff_spread_bps_300s", "eff_spread_bps_900s", "trade_gap_cv_300s", "trade_gap_cv_900s"):
        a, b = cont[c].to_list(), fresh[c].to_list()
        assert a == pytest.approx(b, nan_ok=True), c


def test_order_flow_after_a_months_last_sample_is_carried_over():
    import types

    from crypto_lob_stream.features import extra
    acc = np.arange(7, dtype=float) + 1
    tail = extra._carry_out(pl.DataFrame({"time": [datetime(2026, 11, 1, tzinfo=UTC)]}), None, None, None, None,
                            acc=acc)
    assert extra._carry_acc_in(tail).tolist() == acc.tolist()
    state = types.SimpleNamespace(bids={100.0: 1.0}, asks={101.0: 1.0}, bids_t={}, asks_t={}, valid=True,
                                  last_final_id=None, heal_until_us=-1, expected_hour=None)
    made = []
    real = extra.Book.__init__

    def spy(self, st=None):
        real(self, st)
        made.append(self)
    extra.Book.__init__ = spy
    try:
        with pytest.raises(extra.NoBook):
            extra.build_extra("r", "binance", "BTCUSDT", date(2026, 11, 1), date(2026, 11, 1), CFG, set(), state,
                              [], tail)
    finally:
        extra.Book.__init__ = real
    assert made and made[0].acc.tolist() == acc.tolist()          # the new month starts with it


def test_a_month_built_only_part_way_is_not_continued(monkeypatch):
    import types

    from crypto_lob_stream.features import extra
    asked = []
    monkeypatch.setattr(extra, "raw_hours", lambda root, ex, table, sym, a, b, known: (asked.append((table, a)), [])[1])
    state = types.SimpleNamespace(bids={}, asks={}, bids_t={}, asks_t={}, valid=True, last_final_id=None,
                                  heal_until_us=-1, expected_hour=None)
    tail = pl.DataFrame({"time": [datetime(2026, 10, 21, tzinfo=UTC)]})   # October was built to the 20th
    with pytest.raises(extra.NoBook):
        extra.build_extra("r", "binance", "BTCUSDT", date(2026, 11, 1), date(2026, 11, 30), CFG, set(), state, [], tail)
    assert ("orderbook", date(2026, 10, 31)) in asked                  # a lead-in day instead


def test_no_order_flow_is_counted_against_a_book_that_lost_a_message():
    T = lambda s: T0 + timedelta(seconds=s)  # noqa: E731
    schema = {"first_update_id": pl.Int64, "prev_final_update_id": pl.Int64}

    def frame(d):
        return pl.DataFrame(d, schema_overrides=schema).with_columns(
            pl.col("time").dt.replace_time_zone("UTC").dt.cast_time_unit("us"))
    book = Book()
    book.replay(frame({"time": [T(1), T(1)], "event_type": ["snapshot", "snapshot"], "side": ["bid", "ask"],
                       "price": [100.0, 101.0], "qty": [1.0, 1.0], "first_update_id": [None, None],
                       "final_update_id": [1, 1], "prev_final_update_id": [None, None]}), T(1), T(3600), CFG, 0)
    book.st[K.VALID] = 0                                              # an hour went missing
    sec, _ = book.replay(frame({
        "time": [T(7205.2), T(7205.6), T(7205.6)], "event_type": ["update", "snapshot", "snapshot"],
        "side": ["bid", "bid", "ask"], "price": [199.0, 199.0, 201.0], "qty": [50.0, 1.0, 1.0],
        "first_update_id": [500, None, None], "final_update_id": [500, 600, 600],
        "prev_final_update_id": [None, None, None]}), T(7201), T(7210), CFG, 0)
    row = sec.filter(pl.col("time") == T(7206)).row(0, named=True)
    assert row["ok"] and not row["ofi_1"] and not row["bid_added"]


def test_a_month_without_any_book_still_reports_its_outage(tmp_path):
    import shutil

    from crypto_lob_stream.features import read_features
    _as_venue(tmp_path / "cap", "coinbase")
    for t in ("depth", "snapshots"):
        shutil.rmtree(tmp_path / "cap" / t)
    for extra in (True, False):
        x = tmp_path / f"x{extra}"
        from crypto_lob_stream.export import run_export
        run_export(tmp_path / "cap", x, [SERIES["coinbase"]], D - timedelta(days=1), D)
        res = build_features(str(x), str(x), [SERIES["coinbase"]], D, D, log=None, extra=extra)
        assert res[0]["status"] == "ok", res
        assert res[0]["quality"].get("book_outage_s", 0) > 0
        assert "qc_book_outage_s" in read_features(str(x), SERIES["coinbase"]).columns


def test_a_trusted_mid_comes_back_when_healing_ends_early_in_the_next_hour():
    T = lambda s: T0 + timedelta(seconds=s)  # noqa: E731
    schema = {"first_update_id": pl.Int64, "prev_final_update_id": pl.Int64}

    def frame(d):
        return pl.DataFrame(d, schema_overrides=schema).with_columns(
            pl.col("time").dt.replace_time_zone("UTC").dt.cast_time_unit("us"))
    book = Book()
    _, m0 = book.replay(frame({"time": [T(1), T(1), T(3590)], "event_type": ["snapshot", "snapshot", "update"],
                               "side": ["bid", "ask", "bid"], "price": [99.0, 101.0, 98.0], "qty": [1.0, 1.0, 1.0],
                               "first_update_id": [None, None, 5], "final_update_id": [1, 1, 5],
                               "prev_final_update_id": [None, None, None]}), T(1), T(3601), CFG, 0)
    assert m0["mid"].to_list()[-1] is None                           # ids jumped at 3590 s: healing until 3610 s
    _, m1 = book.replay(frame({"time": [T(3620)], "event_type": ["update"], "side": ["bid"], "price": [97.0],
                               "qty": [1.0], "first_update_id": [6], "final_update_id": [6],
                               "prev_final_update_id": [None]}), T(3601), T(7201), CFG, 0)
    at = lambda s: m1.filter(pl.col("time") < int(T(s).timestamp() * 1e6)).tail(1)["mid"]  # noqa: E731
    assert at(3611).to_list() == [100.0]                              # back at 3610 s, before the 3620 s message
