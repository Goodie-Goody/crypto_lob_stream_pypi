"""reconstruct() reads each depth file in pieces (#78), so a day file from the published
dataset doesn't have to fit in memory as Python rows.

Every reconstruct and check_books test runs again here with pieces of 1 and 3 rows: the
book must come out the same however a file is cut, including a message cut in two. The
memory bound is in test_reconstruct_memory.py."""
import importlib

import pytest

# the module, not the reconstruct() function the package exports under the same name
rc = importlib.import_module("crypto_lob_stream.reconstruct")

# the same tests, collected again in this module, each run with tiny pieces
from test_check_books import *  # noqa: F401,F403,E402
from test_reconstruct import *  # noqa: F401,F403,E402
from test_reconstruct_audit import *  # noqa: F401,F403,E402
from test_v0122_reconnect import *  # noqa: F401,F403,E402


@pytest.fixture(autouse=True, params=[1, 3], ids=["pieces of 1", "pieces of 3"])
def tiny_pieces(request, monkeypatch):
    monkeypatch.setattr(rc, "PIECE", request.param, raising=False)



# The tests above use recordings too small for the book to pass its depth, so two that do:
# with the book trimmed after each piece, or a message cut in two, these come out wrong.

def _recording(base, exchange, asset, snapshot_id, updates):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from crypto_lob_stream.schemas import DEPTH_SCHEMA, SNAPSHOT_SCHEMA
    for table, rows, schema in (
            ("snapshots", [{"timestamp_ms": 1000, "exchange": exchange, "asset": asset, "side": "bid", "price": p,
                            "quantity": 1.0, "last_update_id": snapshot_id} for p in (100.0, 99.0)]
             + [{"timestamp_ms": 1000, "exchange": exchange, "asset": asset, "side": "ask", "price": p,
                 "quantity": 1.0, "last_update_id": snapshot_id} for p in (101.5, 102.0)], SNAPSHOT_SCHEMA),
            ("depth", [{"exchange": exchange, "asset": asset, **u} for u in updates], DEPTH_SCHEMA)):
        out = base / table / exchange / asset / "2026-12-22.parquet"
        out.parent.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), str(out))


def test_a_message_cut_between_pieces_is_still_one_message(tmp_path):
    # Kraken cuts its book after each message: one message adds 101 and then removes 100
    m = {"timestamp_ms": 2000, "first_update_id": 2000, "last_update_id": 2000, "side": "bid"}
    _recording(tmp_path, "kraken", "BTC/USD", 1000, [{**m, "price": 101.0, "quantity": 1.0},
                                                    {**m, "price": 100.0, "quantity": 0.0}])
    book = rc.reconstruct(str(tmp_path), "kraken", "BTC/USD", max_depth=2)
    assert book.bids == {101.0: 1.0, 99.0: 1.0}          # cut in the middle, 99 would be lost


def test_the_book_is_trimmed_once_a_file_not_once_a_piece(tmp_path):
    # Binance trims at the end of each file: 98 is third best until 100 goes, then second
    _recording(tmp_path, "binance", "BTCUSDT", 10, [
        {"timestamp_ms": 2000, "first_update_id": 11, "last_update_id": 11, "side": "bid", "price": 98.0, "quantity": 1.0},
        {"timestamp_ms": 2001, "first_update_id": 12, "last_update_id": 12, "side": "bid", "price": 100.0, "quantity": 0.0}])
    book = rc.reconstruct(str(tmp_path), "binance", "BTCUSDT", max_depth=2)
    assert book.bids == {99.0: 1.0, 98.0: 1.0}            # trimmed after the first piece, 98 would be lost


def test_a_binance_file_out_of_id_order_is_still_replayed_in_id_order(tmp_path):
    # stored newest first: replayed by id, 98 ends at size 2 (as one stable sort of the file gives)
    _recording(tmp_path, "binance", "BTCUSDT", 10, [
        {"timestamp_ms": 2001, "first_update_id": 12, "last_update_id": 12, "side": "bid", "price": 98.0, "quantity": 2.0},
        {"timestamp_ms": 2000, "first_update_id": 11, "last_update_id": 11, "side": "bid", "price": 98.0, "quantity": 1.0}])
    book = rc.reconstruct(str(tmp_path), "binance", "BTCUSDT", max_depth=5)
    assert book.bids[98.0] == 2.0


def test_a_binance_update_stored_far_out_of_place_still_comes_in_id_order(tmp_path):
    # id 11 stored last, after 12 to 15, all on one level: replayed by id, 98 ends at size 15
    rows = [{"timestamp_ms": 2000 + i, "first_update_id": u, "last_update_id": u, "side": "bid", "price": 98.0,
             "quantity": float(u)} for i, u in enumerate((12, 13, 14, 15, 11))]
    _recording(tmp_path, "binance", "BTCUSDT", 10, rows)
    book = rc.reconstruct(str(tmp_path), "binance", "BTCUSDT", max_depth=5)
    assert book.bids[98.0] == 15.0


def test_rows_sharing_an_id_stay_in_the_order_stored(tmp_path):
    # one Binance message is many rows with one id: held back together, they keep their order
    rows = [{"timestamp_ms": 2000 + i, "first_update_id": u, "last_update_id": u, "side": "bid", "price": p,
             "quantity": q} for i, (u, p, q) in enumerate(((14, 97.0, 1.0), (12, 98.0, 1.0), (12, 98.0, 2.0),
                                                            (11, 96.0, 1.0)))]
    _recording(tmp_path, "binance", "BTCUSDT", 10, rows)
    book = rc.reconstruct(str(tmp_path), "binance", "BTCUSDT", max_depth=5)
    assert book.bids[98.0] == 2.0                          # the later of the two rows sharing id 12
