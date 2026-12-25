"""Bad or unexpected input must never loop, crash a feed, or pass silently (from Gemini's audit)."""
import asyncio
import logging

import pyarrow.parquet as pq
import pytest

from crypto_lob_stream import LOBStreamer, writers
from crypto_lob_stream.exchanges import Exchange
from crypto_lob_stream.schemas import TRADE_SCHEMA


def streamer(tmp_path, **kw):
    return LOBStreamer(assets=["BTCUSDT"], exchange=kw.pop("exchange", "binance"), output_dir=str(tmp_path),
                       log_dir=str(tmp_path / "logs"), **kw)


@pytest.mark.parametrize("fetch_s", [0.05, 1.0], ids=["fast fetch", "slow fetch, as on a loaded machine"])
def test_a_stale_resync_snapshot_does_not_start_a_loop_of_false_gaps(tmp_path, fetch_s):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    fetches = []

    async def slow_snapshot(e, asset):
        fetches.append(1)
        await asyncio.sleep(fetch_s)    # the live stream moves on meanwhile
        uid = 125 if len(fetches) == 1 else 200     # first too old to cover the gap, then newer
        return [{**r, "exchange": e.name} for r in
                e.parse_snapshot(asset, {"lastUpdateId": uid, "bids": [["1", "1"]], "asks": [["2", "1"]]})]

    s._get_snapshot = slow_snapshot

    async def run():
        s._check_gap(exch, "BTCUSDT", 100, 120)
        s._check_gap(exch, "BTCUSDT", 130, 135)           # one real gap
        for lo in range(136, 436, 10):                    # then a contiguous stream
            s._check_gap(exch, "BTCUSDT", lo, lo + 9)
            await asyncio.sleep(0.05)
        # Then wait for the resync the gap started to finish, its retry included (a second's
        # wait after a snapshot that is too old): not a fixed time, which a slow machine overruns.
        for _ in range(200):
            tasks = {t for ts in s._tasks.values() for t in ts}
            if not tasks and not s._resyncing:
                break
            await (asyncio.wait(tasks, timeout=0.1) if tasks else asyncio.sleep(0.1))
        # and one more update after it: a snapshot that wrongly rewound the live position
        # would make this one look like a gap
        s._check_gap(exch, "BTCUSDT", 436, 445)

    asyncio.run(run())
    assert len(s._gap_buffer["binance:BTCUSDT"]) == 1             # no false gaps after it
    assert len(fetches) == 2                                        # the too-old snapshot was asked for again
    saved = list((tmp_path / "snapshots" / "binance" / "BTCUSDT").glob("*.parquet"))
    assert len(saved) == 1                                          # and only the usable one saved


def test_only_one_resync_at_a_time(tmp_path):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    fetches = []

    async def never_returns(e, asset):
        fetches.append(1)
        await asyncio.sleep(10)

    s._get_snapshot = never_returns

    async def run():
        s._check_gap(exch, "BTCUSDT", 100, 120)
        for lo in (130, 140, 150):                        # three gaps while the first fetch is under way
            s._check_gap(exch, "BTCUSDT", lo, lo + 1)
        await asyncio.sleep(0.01)

    asyncio.run(run())
    assert len(fetches) == 1


def test_a_snapshot_that_could_not_be_saved_is_not_reported_as_stored(tmp_path, monkeypatch, caplog):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    s._last_update_id["binance:BTCUSDT"] = 100

    async def snap(e, asset):
        return [{**r, "exchange": e.name} for r in
                e.parse_snapshot(asset, {"lastUpdateId": 500, "bids": [["1", "1"]], "asks": [["2", "1"]]})]

    s._get_snapshot = snap
    monkeypatch.setattr("crypto_lob_stream.streamer.write_local", lambda *a, **k: False)
    with caplog.at_level(logging.INFO, logger="crypto_lob_stream"):
        asyncio.run(s._fetch_snapshot(exch, "BTCUSDT"))
    assert "could NOT be saved" in caplog.text
    assert "Snapshot stored" not in caplog.text
    assert s._last_update_id["binance:BTCUSDT"] == 100


def test_exchange_errors_are_recognised():
    cases = {
        "okx": {"event": "error", "code": "60018", "msg": "Doesn't exist"},
        "kraken": {"method": "subscribe", "success": False, "error": "Currency pair not supported"},
        "bybit": {"op": "subscribe", "success": False, "ret_msg": "Invalid symbol"},
        "coinbase": {"type": "error", "message": "Failed to subscribe", "reason": "BAD-USD is not a valid product"},
        "binance": {"error": {"code": 2, "msg": "Invalid request"}, "id": 1},
    }
    for name, raw in cases.items():
        assert Exchange.error_message(raw), name
    for ok in ({"success": True, "ret_msg": "pong"}, {"event": "subscribe"}, {"type": "match"}, {"stream": "x"}):
        assert Exchange.error_message(ok) is None


def test_a_reply_that_cannot_be_read_is_skipped_not_fatal(tmp_path, caplog):
    s = streamer(tmp_path, exchange="binance_futures")
    exch = s.feeds[0].exchange
    with caplog.at_level(logging.WARNING, logger="crypto_lob_stream"):
        out = s._parse(exch, lambda r: exch.parse_open_interest("BTCUSDT", r), {"openInterest": "", "time": 1})
        s._parse(exch, lambda r: exch.parse_open_interest("BTCUSDT", r), {"openInterest": "", "time": 2})
    assert out == []
    assert caplog.text.count("could not be read") == 1           # logged once a minute, not per message


def test_writer_messages_reach_streamer_log(tmp_path):
    pkg = logging.getLogger("crypto_lob_stream")
    saved = pkg.handlers[:]
    pkg.handlers.clear()
    try:
        streamer(tmp_path)
        writers.logger.error("COLLISION: test")
        for h in pkg.handlers:
            h.flush()
        assert "COLLISION: test" in (tmp_path / "logs" / "streamer.log").read_text()
    finally:
        for h in pkg.handlers:
            h.close()
        pkg.handlers[:] = saved


def test_one_bad_row_does_not_block_its_table(tmp_path):
    good = {"timestamp_ms": 1, "exchange_ts": 1, "exchange": "bybit", "asset": "BTCUSDT",
            "trade_id": 1, "price": 1.0, "quantity": 1.0, "buyer_maker": True}
    bad = {**good, "trade_id": 2 ** 64}                           # too big for int64
    assert writers.write_local([good, bad], TRADE_SCHEMA, str(tmp_path), "trades", "bybit", "BTCUSDT", "t")
    saved = pq.read_table(tmp_path / "trades" / "bybit" / "BTCUSDT" / "t.parquet")
    assert saved.column("trade_id").to_pylist() == [1]
    aside = list((tmp_path / "_unwritable").rglob("*.jsonl"))
    assert len(aside) == 1 and str(2 ** 64) in aside[0].read_text()


def test_max_buffer_rows_caps_a_buffer_that_keeps_failing(tmp_path):
    s = streamer(tmp_path, max_buffer_rows=5)
    buf = {"binance:BTCUSDT": [{"n": i} for i in range(4)]}
    s._requeue([(buf, "binance:BTCUSDT", [{"n": -i} for i in range(3, 0, -1)], None, "trades")])
    assert [r["n"] for r in buf["binance:BTCUSDT"]] == [-1, 0, 1, 2, 3]     # oldest dropped, newest kept


def test_bad_rows_are_found_quickly_and_set_aside_only_once_saved(tmp_path, monkeypatch):
    good = {"timestamp_ms": 1, "exchange_ts": 1, "exchange": "bybit", "asset": "BTCUSDT",
            "trade_id": 1, "price": 1.0, "quantity": 1.0, "buyer_maker": True}
    rows = [dict(good) for _ in range(20_000)] + [{**good, "trade_id": 2 ** 64}]
    import types
    calls, pa = [], writers.pa
    counting = types.SimpleNamespace(
        Table=types.SimpleNamespace(from_pylist=lambda r, **k: (calls.append(1), pa.Table.from_pylist(r, **k))[1]),
        ArrowException=pa.ArrowException, concat_tables=pa.concat_tables)
    monkeypatch.setattr(writers, "pa", counting)
    real_write = writers.pq.write_table
    monkeypatch.setattr(writers.pq, "write_table", lambda *a, **k: (_ for _ in ()).throw(OSError("disk full")))
    for _ in range(3):                                                # the save keeps failing...
        assert writers.write_local(rows, TRADE_SCHEMA, str(tmp_path), "trades", "bybit", "BTCUSDT", "t") is False
    assert not list(tmp_path.rglob("*.jsonl"))                         # ...so nothing set aside yet
    assert len(calls) < 3 * 60                                         # halving, not one call per row
    monkeypatch.setattr(writers.pq, "write_table", real_write)
    assert writers.write_local(rows, TRADE_SCHEMA, str(tmp_path), "trades", "bybit", "BTCUSDT", "t")
    assert len(list(tmp_path.rglob("*.jsonl"))) == 1


def test_a_new_connections_snapshot_is_anchored_on_even_after_a_reset(tmp_path):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    s._last_update_id["binance:BTCUSDT"] = 5000                      # the old connection
    s._reconnected.add("binance:BTCUSDT")                            # what a disconnect does

    async def snap(e, asset):
        return [{**r, "exchange": e.name} for r in
                e.parse_snapshot(asset, {"lastUpdateId": 50, "bids": [["1", "1"]], "asks": [["2", "1"]]})]

    s._get_snapshot = snap
    asyncio.run(s._fetch_snapshot(exch, "BTCUSDT"))
    assert s._last_update_id["binance:BTCUSDT"] == 50


def test_binance_stream_errors_are_recognised():
    assert Exchange.error_message({"code": 2, "msg": "Invalid request", "id": 1})
    assert Exchange.error_message({"code": "0", "msg": "", "data": []}) is None


def test_socket_snapshots_are_written_off_the_event_loop(tmp_path, monkeypatch):
    import time as _time
    s = streamer(tmp_path, exchange="bybit")
    exch = s.feeds[0].exchange
    monkeypatch.setattr(s, "_write", lambda *a, **k: (_time.sleep(0.3), True)[1])
    raw = {"topic": "orderbook.50.BTCUSDT", "type": "snapshot", "ts": 1,
           "data": {"s": "BTCUSDT", "b": [["1", "1"]], "a": [["2", "1"]], "u": 1, "seq": 1}}

    async def run():
        t0 = _time.monotonic()
        s._store_socket_snapshot(exch, "BTCUSDT", raw)
        took = _time.monotonic() - t0
        for w in list(s._pending_writes):
            await w
        return took

    assert asyncio.run(run()) < 0.1                                  # the loop wasn't held for the write


def _snap_of(uid):
    async def snap(e, asset):
        return [{**r, "exchange": e.name} for r in
                e.parse_snapshot(asset, {"lastUpdateId": uid, "bids": [["1", "1"]], "asks": [["2", "1"]]})]
    return snap


def test_a_reconnect_forgets_what_the_old_connection_was_waiting_for(tmp_path):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    s._resyncing.add("binance:BTCUSDT")                 # its resync is under way when the line drops
    s._check_gap(exch, "BTCUSDT", 4990, 4999)
    s._check_gap(exch, "BTCUSDT", 5005, 5005)          # a gap: the next snapshot must reach 5004
    s._gen["binance"] = 1                               # what a disconnect does...
    s._reconnected.add("binance:BTCUSDT")
    s._need_from.pop("binance:BTCUSDT")
    s._get_snapshot = _snap_of(50)                      # the exchange restarted its counter meanwhile
    asyncio.run(s._fetch_snapshot(exch, "BTCUSDT"))
    assert s._last_update_id["binance:BTCUSDT"] == 50
    assert len(list((tmp_path / "snapshots").rglob("*.parquet"))) == 1


def test_a_failed_reconnect_snapshot_does_not_rewind_a_later_resync(tmp_path):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    s._last_update_id["binance:BTCUSDT"] = 5005
    s._reconnected.add("binance:BTCUSDT")
    s._check_gap(exch, "BTCUSDT", 5100, 5110)           # the new connection's first update
    s._get_snapshot = _snap_of(5100)                    # a resync that lands behind the live stream
    asyncio.run(s._fetch_snapshot(exch, "BTCUSDT"))
    assert s._last_update_id["binance:BTCUSDT"] == 5110
    s._check_gap(exch, "BTCUSDT", 5111, 5120)
    assert len(s._gap_buffer["binance:BTCUSDT"]) == 1   # only the real gap across the reconnect


def test_an_older_resync_does_not_clear_a_newer_gaps_requirement(tmp_path):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    s._need_from["binance:BTCUSDT"] = 199
    s._get_snapshot = _snap_of(200)

    def write_while_a_second_gap_arrives(*a, **k):
        s._need_from["binance:BTCUSDT"] = 499
        return True

    s._write = write_while_a_second_gap_arrives
    asyncio.run(s._fetch_snapshot(exch, "BTCUSDT"))
    assert s._need_from["binance:BTCUSDT"] == 499       # the newer gap still needs its own snapshot


def test_a_snapshot_that_could_not_be_fetched_is_asked_for_again(tmp_path, monkeypatch):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    calls = []

    async def flaky(e, asset):
        calls.append(1)
        return [] if len(calls) == 1 else await _snap_of(10)(e, asset)

    s._get_snapshot = flaky
    real_sleep = asyncio.sleep
    monkeypatch.setattr("crypto_lob_stream.streamer.asyncio.sleep", lambda t: real_sleep(0))

    async def run():
        await s._fetch_snapshot(exch, "BTCUSDT")
        for _ in range(20):
            await real_sleep(0.01)

    asyncio.run(run())
    assert len(calls) == 2 and len(list((tmp_path / "snapshots").rglob("*.parquet"))) == 1


def test_snapshots_are_saved_in_the_order_received(tmp_path, monkeypatch):
    import time as _time
    s = streamer(tmp_path, exchange="bybit")
    exch = s.feeds[0].exchange
    done = []
    slow_first = iter([0.3, 0.0])

    def write(records, *a, **k):
        _time.sleep(next(slow_first))
        done.append(records[0]["last_update_id"])
        return True

    monkeypatch.setattr(s, "_write", write)

    def raw(u):
        return {"topic": "orderbook.50.BTCUSDT", "type": "snapshot", "ts": 1,
                "data": {"s": "BTCUSDT", "b": [["1", "1"]], "a": [["2", "1"]], "u": u, "seq": u}}

    async def run():
        s._store_socket_snapshot(exch, "BTCUSDT", raw(100))
        s._store_socket_snapshot(exch, "BTCUSDT", raw(1))     # a reset, right after
        for w in list(s._pending_writes):
            await w

    asyncio.run(run())
    assert done == [100, 1]


def test_rows_saved_before_setting_aside_fails_are_not_saved_again(tmp_path, monkeypatch):
    good = {"timestamp_ms": 1, "exchange_ts": 1, "exchange": "bybit", "asset": "BTCUSDT",
            "trade_id": 1, "price": 1.0, "quantity": 1.0, "buyer_maker": True}
    bad = {**good, "trade_id": 2 ** 64}
    monkeypatch.setattr(writers, "_set_aside", lambda *a, **k: (_ for _ in ()).throw(OSError("no space")))
    # only the row not saved is handed back to retry
    assert writers.write_local_rows([good, bad], TRADE_SCHEMA, str(tmp_path), "trades", "bybit", "BTCUSDT", "t") == [bad]
    assert len(list(tmp_path.rglob("*.parquet"))) == 1
    # nothing saved at all: a failure, so the batch is retried
    assert writers.write_local([bad], TRADE_SCHEMA, str(tmp_path), "trades", "bybit", "BTCUSDT", "u") is False


def test_the_recorder_retries_only_the_rows_not_saved(tmp_path, monkeypatch):
    s = streamer(tmp_path, exchange="bybit")
    good = {"timestamp_ms": 1, "exchange_ts": 1, "exchange": "bybit", "asset": "BTCUSDT",
            "trade_id": 1, "price": 1.0, "quantity": 1.0, "buyer_maker": True}
    bad = {**good, "trade_id": 2 ** 64}
    monkeypatch.setattr(writers, "_set_aside", lambda *a, **k: (_ for _ in ()).throw(OSError("no space")))
    s._trade_buffer["bybit:BTCUSDT"] = [good, bad]
    s._flush(force=True)
    assert s._trade_buffer["bybit:BTCUSDT"] == [bad]
    assert len(list((tmp_path / "trades").rglob("*.parquet"))) == 1
