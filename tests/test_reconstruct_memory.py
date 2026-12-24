"""A day file from the published dataset is rebuilt without holding it in memory as
Python rows (#78): reconstruct() reads each depth file in pieces."""
import importlib
import tracemalloc

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

# the module, not the reconstruct() function the package exports under the same name
rc = importlib.import_module("crypto_lob_stream.reconstruct")
from crypto_lob_stream.schemas import DEPTH_SCHEMA, SNAPSHOT_SCHEMA

ROWS = 300_000          # read whole, these alone take a few hundred MB as Python rows


def _day(base, exchange, asset, *, chained=False):
    """One snapshot, then ROWS updates in one file, as a published day stores them."""
    snap = base / "snapshots" / exchange / asset / "2026-12-22.parquet"
    snap.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(
        [{"timestamp_ms": 1000, "exchange": exchange, "asset": asset, "side": s, "price": p,
          "quantity": 1.0, "last_update_id": 10} for s, p in (("bid", 100.0), ("ask", 101.0))],
        schema=SNAPSHOT_SCHEMA), str(snap))
    n = ROWS
    ids = pa.array(range(11, 11 + n), pa.int64())
    first = pa.array(range(11, 11 + n), pa.int64()) if not chained else pa.array(range(10, 10 + n), pa.int64())
    table = pa.Table.from_arrays([
        pa.array(range(2000, 2000 + n), pa.int64()), pa.array([exchange] * n), pa.array([asset] * n),
        pa.array(["bid", "ask"] * (n // 2)), pa.array([99.0 - (i % 50) * 0.01 if i % 2 == 0 else 102.0 + (i % 50) * 0.01
                                                    for i in range(n)], pa.float64()),
        pa.array([float(i % 7) for i in range(n)], pa.float64()), first, ids,
    ], names=["timestamp_ms", "exchange", "asset", "side", "price", "quantity", "first_update_id", "last_update_id"])
    table = table.cast(pa.schema([DEPTH_SCHEMA.field(c) for c in table.column_names]))
    out = base / "depth" / exchange / asset / "2026-12-22.parquet"
    out.parent.mkdir(parents=True)
    pq.write_table(table, str(out), row_group_size=50_000)


@pytest.mark.parametrize("exchange,asset,chained", [("binance", "BTCUSDT", False), ("kraken", "BTC/USD", False),
                                                     ("okx", "BTC-USDT", True)])
def test_a_day_in_one_file_is_rebuilt_without_holding_it_in_memory(tmp_path, monkeypatch, exchange, asset, chained):
    monkeypatch.setattr(rc, "PIECE", 20_000, raising=False)
    _day(tmp_path, exchange, asset, chained=chained)
    small = rc.reconstruct(str(tmp_path), exchange, asset, until_ms=2000 + 999)       # the first thousand updates
    tracemalloc.start()
    try:
        book = rc.reconstruct(str(tmp_path), exchange, asset)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert book.bids and book.asks and book.bids != small.bids                        # the whole day was replayed
    assert peak < 60 * 2**20, f"{peak / 2**20:.0f} MB of Python objects for one file"
