"""A day file from the published dataset is rebuilt without holding it in memory (#78):
reconstruct() reads each depth file in batches, so memory doesn't grow with the file.

Measured in a fresh process, at two file sizes, as what reconstruct() itself allocates:
Arrow's peak (its memory pool) and Python's (tracemalloc). Not the process's peak RSS: on
Linux a child inherits its parent's, here the test's, which built the large day. Each day
ends with one update unlike any other, so a replay that stopped early is caught."""
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from crypto_lob_stream.schemas import DEPTH_SCHEMA, SNAPSHOT_SCHEMA

LAST = (99.5, 123.0)    # the day's last update: a new best bid, size 123


def _day(base, exchange, asset, n, *, chained=False, backwards=0):
    """One snapshot, then n updates in one file (row groups of 25,000), as a published day stores them.
    With ``backwards``, every block of that many updates is stored newest first."""
    snap = base / "snapshots" / exchange / asset / "2026-12-22.parquet"
    snap.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(
        [{"timestamp_ms": 1000, "exchange": exchange, "asset": asset, "side": s, "price": p,
          "quantity": 1.0, "last_update_id": 10} for s, p in (("bid", 99.0), ("ask", 101.0))],
        schema=SNAPSHOT_SCHEMA), str(snap))
    side = ["bid", "ask"] * (n // 2)
    price = [98.99 - (i % 50) * 0.01 if i % 2 == 0 else 102.0 + (i % 50) * 0.01 for i in range(n)]
    size = [float(i % 7) for i in range(n)]
    side[-1], price[-1], size[-1] = "bid", *LAST
    table = pa.table({
        "timestamp_ms": pa.array(range(2000, 2000 + n), pa.int64()),
        "exchange": pa.array([exchange] * n), "asset": pa.array([asset] * n),
        "side": pa.array(side), "price": pa.array(price, pa.float64()), "quantity": pa.array(size, pa.float64()),
        "first_update_id": pa.array(range(10, 10 + n) if chained else range(11, 11 + n), pa.int64()),
        "last_update_id": pa.array(range(11, 11 + n), pa.int64()),
    })
    table = table.cast(pa.schema([DEPTH_SCHEMA.field(c) for c in table.column_names]))
    if backwards:
        order = [b + backwards - 1 - i for b in range(0, n, backwards) for i in range(backwards)]
        table = table.take(pa.array(order))
    out = base / "depth" / exchange / asset / "2026-12-22.parquet"
    out.parent.mkdir(parents=True)
    pq.write_table(table, str(out), row_group_size=25_000)


RUN = """
import sys, tracemalloc
import pyarrow as pa
from crypto_lob_stream import reconstruct
tracemalloc.start()
book = reconstruct(sys.argv[1], sys.argv[2], sys.argv[3])
python = tracemalloc.get_traced_memory()[1]
print(book.bids.get({price}), (pa.default_memory_pool().max_memory() + python) / 2**20)
""".format(price=LAST[0])


def _peak_mb(base, exchange, asset):
    out = subprocess.run([sys.executable, "-c", RUN, str(base), exchange, asset],
                         capture_output=True, text=True, check=True).stdout.split()
    assert float(out[0]) == LAST[1], "the replay didn't reach the day's last update"
    return float(out[1])


@pytest.mark.parametrize("exchange,asset,chained", [("binance", "BTCUSDT", False), ("kraken", "BTC/USD", False),
                                                     ("okx", "BTC-USDT", True)])
def test_memory_does_not_grow_with_the_file(tmp_path, exchange, asset, chained):
    small, large = tmp_path / "small", tmp_path / "large"
    # from about 100,000 rows (two batches) memory is level, at some 80 MB; reading the file
    # whole, or buffered ahead, takes some 10 MB more for the larger, and growing with the file
    _day(small, exchange, asset, 200_000, chained=chained)
    _day(large, exchange, asset, 800_000, chained=chained)
    grew = _peak_mb(large, exchange, asset) - _peak_mb(small, exchange, asset)
    assert grew < 5, f"4 times the rows took {grew:.1f} MB more"


def test_memory_does_not_grow_with_a_binance_file_stored_out_of_id_order(tmp_path):
    """Replayed in id order, sorted as it is read: only rows ahead of their turn are held."""
    small, large = tmp_path / "small", tmp_path / "large"
    _day(small, "binance", "BTCUSDT", 200_000, backwards=1000)
    _day(large, "binance", "BTCUSDT", 800_000, backwards=1000)
    grew = _peak_mb(large, "binance", "BTCUSDT") - _peak_mb(small, "binance", "BTCUSDT")
    assert grew < 5, f"4 times the rows took {grew:.1f} MB more"
