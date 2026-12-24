"""Book rebuilding fixes from Gemini's audit of reconstruct.py."""
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

import importlib

rc = importlib.import_module("crypto_lob_stream.reconstruct")
from crypto_lob_stream.reconstruct import BookReconstructor, reconstruct
from crypto_lob_stream.schemas import DEPTH_SCHEMA, SNAPSHOT_SCHEMA

T0 = int(datetime(2026, 6, 1, tzinfo=timezone.utc).timestamp() * 1000)


def _snap(ts, uid, bids, ex, asset):
    return [{"timestamp_ms": ts, "exchange": ex, "asset": asset, "side": "bid", "price": p,
             "quantity": q, "last_update_id": uid} for p, q in bids]


def _diff(ts, uid, price, qty, ex, asset):
    return {"timestamp_ms": ts, "exchange_ts": ts, "exchange": ex, "asset": asset, "side": "bid", "price": price,
            "quantity": qty, "first_update_id": uid, "last_update_id": uid}


def _write(base, table, ex, asset, name, rows, schema):
    out = base / table / ex / asset / f"{name}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), out)


def test_a_compacted_file_of_snapshots_uses_only_the_last(tmp_path):
    ex, a = "binance", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06", _snap(T0, 100, [(100.0, 5.0), (99.0, 1.0)], ex, a)
           + _snap(T0 + 3_600_000, 500, [(100.0, 2.0)], ex, a), SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06", [_diff(T0 + 1, 101, 100.0, 9.0, ex, a)], DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {100.0: 2.0}


def test_a_level_pushed_out_of_a_fixed_depth_does_not_come_back(tmp_path):
    book = BookReconstructor(max_depth=2, exchange="kraken")
    book.load_snapshot([{"side": "bid", "price": 100.0, "quantity": 1.0},
                        {"side": "bid", "price": 99.0, "quantity": 1.0}])
    book.apply_diffs([{"side": "bid", "price": 101.0, "quantity": 1.0, "last_update_id": 2},  # 99 drops out
                      {"side": "bid", "price": 101.0, "quantity": 0.0, "last_update_id": 3}])  # 99 must not reappear
    assert book.bids == {100.0: 1.0}


def test_a_message_is_applied_whole_before_cutting():
    """One message adds a new best bid and removes another: nothing still in the top N may be cut."""
    book = BookReconstructor(max_depth=3, exchange="kraken")
    book.load_snapshot([{"side": "bid", "price": p, "quantity": 1.0} for p in (100.0, 99.0, 98.0)])
    book.apply_diffs([{"side": "bid", "price": 101.0, "quantity": 1.0, "last_update_id": 2},
                      {"side": "bid", "price": 100.0, "quantity": 0.0, "last_update_id": 2}])
    assert book.bids == {101.0: 1.0, 99.0: 1.0, 98.0: 1.0}


def test_binance_is_still_cut_once_per_batch():
    book = BookReconstructor(max_depth=2, exchange="binance")      # its stream isn't limited to 1000
    book.load_snapshot([{"side": "bid", "price": 100.0, "quantity": 1.0},
                        {"side": "bid", "price": 99.0, "quantity": 1.0}])
    book.apply_diffs([{"side": "bid", "price": 101.0, "quantity": 1.0},
                      {"side": "bid", "price": 101.0, "quantity": 0.0}])
    assert book.bids == {100.0: 1.0, 99.0: 1.0}


def test_updates_from_before_a_sequence_reset_are_not_replayed(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    snap_ts = T0 + 600_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _snap(snap_ts, 1, [(60000.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-001500", [
        _diff(snap_ts - 1000, 500_001, 59000.0, 99.0, ex, a),     # before the reset
        _diff(snap_ts + 1000, 2, 60000.0, 3.0, ex, a),            # after it
    ], DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {60000.0: 3.0}


def test_binance_still_replays_updates_received_just_before_its_rest_snapshot(tmp_path):
    ex, a = "binance", "BTCUSDT"
    snap_ts = T0 + 600_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _snap(snap_ts, 100, [(100.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-001500", [
        _diff(snap_ts - 300, 101, 100.0, 7.0, ex, a),            # received first, but newer than the snapshot
    ], DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {100.0: 7.0}


def test_files_saved_long_before_the_snapshot_are_not_read(tmp_path, monkeypatch):
    ex, a = "okx", "BTC-USDT"
    for day in (1, 2, 3):
        _write(tmp_path, "depth", ex, a, f"2026-06-0{day}-000500",
               [_diff(T0 + (day - 1) * 86_400_000, day, 1.0, 1.0, ex, a)], DEPTH_SCHEMA)
    snap_ts = T0 + 29 * 86_400_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-30-000000", _snap(snap_ts, 10, [(100.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    read = []
    real = rc.pq.read_table
    monkeypatch.setattr(rc.pq, "read_table", lambda p, *x, **k: (read.append(str(p)), real(p, *x, **k))[1])
    reconstruct(str(tmp_path), ex, a)
    assert not any("/depth/" in p for p in read)


def test_a_file_saved_in_the_snapshots_second_is_read(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _snap(T0 + 600_200, 10, [(60000.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-001000",            # named 00:10:00, saved at 00:10:00.8
           [{**_diff(T0 + 600_500, 11, 60000.0, 9.0, ex, a), "first_update_id": 11}], DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {60000.0: 9.0}


def test_a_clock_set_back_after_the_snapshot_loses_nothing(tmp_path):
    ex, a = "okx", "BTC-USDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _snap(T0 + 600_500, 100, [(60000.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    rows = [{**_diff(T0 + 600_350, 101, 60000.0, 0.0, ex, a), "first_update_id": 100},   # clock stepped back
            {**_diff(T0 + 600_600, 102, 59999.0, 2.0, ex, a), "first_update_id": 101}]
    _write(tmp_path, "depth", ex, a, "2026-06-01-001500", rows, DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {59999.0: 2.0}


def test_an_update_from_before_a_reset_in_the_same_millisecond_is_not_replayed(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    snap_ts = T0 + 600_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _snap(snap_ts, 1, [(60000.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-001500", [
        {**_diff(snap_ts, 500_001, 59000.0, 99.0, ex, a), "first_update_id": 500_001},   # just before the reset
        {**_diff(snap_ts + 100, 2, 60000.0, 3.0, ex, a), "first_update_id": 2},
    ], DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {60000.0: 3.0}


def test_a_repeated_id_from_before_a_reset_does_not_start_the_replay(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    day = 86_400_000
    snaps = (_snap(T0, 50, [(50000.0, 1.0)], ex, a) + _snap(T0 + 14 * day, 1, [(59000.0, 1.0)], ex, a)
             + _snap(T0 + 15 * day, 200, [(60000.0, 1.0)], ex, a))
    _write(tmp_path, "snapshots", ex, a, "2026-06", snaps, SNAPSHOT_SCHEMA)
    depth = [{**_diff(T0 + 1000, 201, 70000.0, 7.0, ex, a), "first_update_id": 201},      # June 1, before the reset
             {**_diff(T0 + 2000, 500_000, 50000.0, 9.0, ex, a), "first_update_id": 500_000},
             {**_diff(T0 + 15 * day + 1000, 201, 60000.0, 3.0, ex, a), "first_update_id": 201}]
    _write(tmp_path, "depth", ex, a, "2026-06", depth, DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {60000.0: 3.0}


def test_chained_replay_goes_a_file_at_a_time(tmp_path, monkeypatch):
    ex, a = "okx", "BTC-USDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _snap(T0 + 600_000, 10, [(100.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    uid = 10
    for minute in (15, 20, 25):
        rows = []
        for _ in range(3):
            rows.append({**_diff(T0 + minute * 60_000 - 1000, uid + 1, 100.0, float(uid), ex, a),
                         "first_update_id": uid})
            uid += 1
        _write(tmp_path, "depth", ex, a, f"2026-06-01-00{minute}00", rows, DEPTH_SCHEMA)
    events = []
    real_apply, real_batches = BookReconstructor.apply_diffs, rc.pq.ParquetFile.iter_batches
    monkeypatch.setattr(BookReconstructor, "apply_diffs",
                        lambda self, rows, **k: (events.append("apply"), real_apply(self, rows, **k))[1])
    monkeypatch.setattr(rc.pq.ParquetFile, "iter_batches",            # how depth files are read
                        lambda self, *x, **k: (events.append("read"), real_batches(self, *x, **k))[1])
    reconstruct(str(tmp_path), ex, a)
    # a file can take more than one apply (its batches, then the prune at its end); reads stay as they are
    depth = [e for i, e in enumerate(events) if not (e == "apply" and i and events[i - 1] == "apply")]
    assert depth[:4] == ["read", "apply", "read", "apply"]   # each file applied before the next is read


def test_two_kraken_messages_in_the_same_millisecond_are_cut_separately():
    book = BookReconstructor(max_depth=2, exchange="kraken")
    book.load_snapshot([{"side": "bid", "price": 100.0, "quantity": 1.0},
                        {"side": "bid", "price": 99.0, "quantity": 1.0}])
    book.apply_diffs([{"side": "bid", "price": 101.0, "quantity": 1.0, "first_update_id": T0, "last_update_id": T0,
                       "timestamp_ms": T0 + 1},
                      {"side": "bid", "price": 101.0, "quantity": 0.0, "first_update_id": T0, "last_update_id": T0,
                       "timestamp_ms": T0 + 2}])
    assert book.bids == {100.0: 1.0}


def test_binance_keeps_newer_updates_whatever_our_clock_did(tmp_path):
    ex, a = "binance", "BTCUSDT"
    snap_ts = T0 + 600_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001200", _snap(snap_ts, 100, [(100.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    # update 101 was received before our clock jumped two minutes forward, then the snapshot came
    _write(tmp_path, "depth", ex, a, "2026-06-01-001300", [_diff(snap_ts - 120_000, 101, 100.0, 7.0, ex, a)],
           DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {100.0: 7.0}


def test_a_kraken_file_with_an_old_name_but_new_updates_is_read(tmp_path):
    ex, a = "kraken", "BTC/USD"
    snap_ts = T0 + 600_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _snap(snap_ts, snap_ts - 30, [(100.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    # our clock was set back five minutes after the snapshot: the file's name is "before" it
    row = {**_diff(snap_ts - 300_000, snap_ts + 500, 100.0, 4.0, ex, a), "first_update_id": snap_ts + 500}
    _write(tmp_path, "depth", ex, a, "2026-06-01-000600", [row], DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {100.0: 4.0}


# ── Round 3 (Gemini on #55) ─────────────────────────────────────────────────

def test_a_reset_seconds_before_the_snapshot_does_not_start_the_replay(tmp_path):
    import warnings
    ex, a = "bybit", "BTCUSDT"
    snap_ts = T0 + 35_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000035", _snap(snap_ts, 1, [(60000.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [
        _diff(T0 + 10_100, 2, 70000.0, 7.0, ex, a),             # after an earlier reset, 25 s before
        _diff(T0 + 10_200, 3, 50000.0, 9.0, ex, a),
        _diff(snap_ts + 100, 2, 60000.0, 3.0, ex, a),           # after this one
    ], DEPTH_SCHEMA)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert reconstruct(str(tmp_path), ex, a).bids == {60000.0: 3.0}


def test_a_second_connection_replaying_the_same_ids_is_not_applied_twice(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    snap_ts = T0 + 20_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000020",
           _snap(snap_ts, 10, [(102.0, 1.0), (101.0, 1.0), (100.0, 1.0)], ex, a), SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [
        _diff(snap_ts - 500, 11, 98.0, 1.0, ex, a),             # the first connection, just before
        _diff(snap_ts - 400, 12, 99.0, 1.0, ex, a),
        _diff(snap_ts - 300, 13, 100.0, 0.0, ex, a),
        _diff(snap_ts + 100, 11, 98.0, 1.0, ex, a),             # the new connection: the same updates
        _diff(snap_ts + 200, 12, 99.0, 1.0, ex, a),
        _diff(snap_ts + 300, 13, 100.0, 0.0, ex, a),
        _diff(snap_ts + 400, 14, 98.0, 0.0, ex, a),
    ], DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a, max_depth=3).bids == {102.0: 1.0, 101.0: 1.0}   # no ghost 99


def test_updates_from_before_a_reset_in_a_later_named_file_are_left_out(tmp_path):
    import pytest
    ex, a = "bybit", "BTCUSDT"
    snap_ts = T0 + 602_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001002", _snap(snap_ts, 1, [(60000.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-001003", [_diff(snap_ts + 500, 2, 60000.0, 3.0, ex, a)],
           DEPTH_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-001005", [_diff(snap_ts - 2_000, 500_000, 70000.0, 99.0, ex, a)],
           DEPTH_SCHEMA)                                          # saved before a clock step back
    _write(tmp_path, "depth", ex, a, "2026-06-01-001500", [_diff(snap_ts + 9_000, 3, 60000.0, 4.0, ex, a)],
           DEPTH_SCHEMA)
    with pytest.warns(UserWarning, match="don't follow on"):
        assert reconstruct(str(tmp_path), ex, a).bids == {60000.0: 4.0}


def test_with_nothing_linked_the_book_is_the_snapshot_not_older_updates(tmp_path):
    import pytest
    ex, a = "bybit", "BTCUSDT"
    snap_ts = T0 + 600_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _snap(snap_ts, 1, [(60000.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-001000", [
        _diff(snap_ts, 500_001, 60000.0, 99.0, ex, a),           # from before the reset, same millisecond
        _diff(snap_ts + 500, 3, 60000.0, 3.0, ex, a),            # u=2 was lost
    ], DEPTH_SCHEMA)
    with pytest.warns(UserWarning, match="snapshot alone"):
        assert reconstruct(str(tmp_path), ex, a).bids == {60000.0: 1.0}


def test_a_compacted_day_and_a_later_flush_are_read_in_time_order(tmp_path):
    ex, a = "binance", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01", _snap(T0, 100, [(100.0, 5.0)], ex, a), SNAPSHOT_SCHEMA)
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-180500", _snap(T0 + 64_800_000, 500, [(100.0, 2.0)], ex, a),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01", [_diff(T0 + 1, 101, 100.0, 9.0, ex, a)], DEPTH_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-180500", [_diff(T0 + 64_800_001, 501, 100.0, 3.0, ex, a)],
           DEPTH_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {100.0: 3.0}
