"""0.11.0: export to MAIC's hourly raw layout, and the uvloop runner."""
from datetime import date

import pytest

pl = pytest.importorskip("polars")

from crypto_lob_stream.export import export_series, venue_symbol  # noqa: E402

H = 3_600_000
T0 = 1765065600000  # 2025-12-07 00:00 UTC


def _write(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(path)


def _capture(root, venue, asset, daily=False):
    depth = {"timestamp_ms": [T0 + 10, T0 + 20, T0 + H + 5], "exchange_ts": [T0 + 8, T0 + 15, T0 + H + 1],
             "side": ["bid", "ask", "bid"], "price": [100.0, 101.0, 99.0], "quantity": [1.0, 2.0, 0.0],
             "first_update_id": [5, 7, 9], "last_update_id": [6, 8, 10]}
    snaps = {"timestamp_ms": [T0 + 10, T0 + 10], "side": ["bid", "ask"], "price": [100.0, 101.0],
             "quantity": [1.0, 1.0], "last_update_id": [4, 4]}
    trades = {"timestamp_ms": [T0 + 30, T0 + H + 30], "exchange_ts": [T0 + 25, T0 + H + 25],
              "price": [100.5, 100.0], "quantity": [0.1, 0.2], "buyer_maker": [True, False],
              "trade_id": [1, 2], "fill_count": [3, None]}
    name = "2025-12-07.parquet" if daily else "2025-12-07-011000.parquet"
    for table, rows in (("depth", depth), ("snapshots", snaps), ("trades", trades)):
        _write(root / table / venue / asset / name, rows)


def test_okx_symbol():
    assert venue_symbol("okx", "BTCUSDT") == "BTC-USDT"
    assert venue_symbol("binance", "btcusdt") == "BTCUSDT"


@pytest.mark.parametrize("daily", [False, True])
def test_binance_export_layout_order_and_ids(tmp_path, daily):
    _capture(tmp_path / "cap", "binance", "BTCUSDT", daily)
    st = export_series(tmp_path / "cap", tmp_path / "out", "binance.BTCUSDT", date(2025, 12, 7), date(2025, 12, 7))
    assert st["book_rows"] == 5 and st["trade_rows"] == 2
    b0 = pl.read_parquet(tmp_path / "out/raw/binance_spot/orderbook/BTCUSDT/2025-12-07/00.parquet")
    # snapshot first on the tie at T0+10, then updates in receive order
    assert b0["event_type"].to_list() == ["snapshot", "snapshot", "update", "update"]
    assert b0["final_update_id"].to_list() == [4, 4, 6, 8]
    assert b0["first_update_id"].to_list()[2:] == [5, 7]
    assert b0["event_time"].to_list() == [T0 + 10, T0 + 10, T0 + 10, T0 + 15]  # kept non-decreasing
    b1 = pl.read_parquet(tmp_path / "out/raw/binance_spot/orderbook/BTCUSDT/2025-12-07/01.parquet")
    assert b1.height == 1
    t0 = pl.read_parquet(tmp_path / "out/raw/binance_spot/trades/BTCUSDT/2025-12-07/00.parquet")
    assert t0["trade_time"].to_list() == [T0 + 25] and t0["fill_count"].to_list() == [3]


def test_okx_ids_map_to_prev_final(tmp_path):
    _capture(tmp_path / "cap", "okx", "BTC-USDT")
    export_series(tmp_path / "cap", tmp_path / "out", "okx.BTCUSDT", date(2025, 12, 7), date(2025, 12, 7))
    b = pl.read_parquet(tmp_path / "out/raw/okx_spot/orderbook/BTC-USDT/2025-12-07/00.parquet")
    upd = b.filter(pl.col("event_type") == "update")
    assert upd["prev_final_update_id"].to_list() == [5, 7]
    assert upd["final_update_id"].to_list() == [6, 8]
    assert upd["first_update_id"].null_count() == 2


def test_unsupported_venue(tmp_path):
    with pytest.raises(ValueError):
        export_series(tmp_path, tmp_path, "bitmex.BTCUSD", date(2025, 12, 7), date(2025, 12, 7))


def test_run_loop_runs_a_coroutine():
    from crypto_lob_stream.streamer import _run_loop

    async def f():
        return 42
    assert _run_loop(f()) == 42
