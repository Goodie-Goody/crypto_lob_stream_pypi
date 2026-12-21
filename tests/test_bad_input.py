"""Bad or unexpected input must never loop, crash a feed, or pass silently (from Gemini's audit)."""
import asyncio
import logging

import pyarrow.parquet as pq

from crypto_lob_stream import LOBStreamer, writers
from crypto_lob_stream.exchanges import Exchange
from crypto_lob_stream.schemas import TRADE_SCHEMA


def streamer(tmp_path, **kw):
    return LOBStreamer(assets=["BTCUSDT"], exchange=kw.pop("exchange", "binance"), output_dir=str(tmp_path),
                       log_dir=str(tmp_path / "logs"), **kw)


def test_a_stale_resync_snapshot_does_not_start_a_loop_of_false_gaps(tmp_path):
    s = streamer(tmp_path)
    exch = s.feeds[0].exchange
    fetches = []

    async def slow_old_snapshot(e, asset):
        fetches.append(1)
        await asyncio.sleep(0.05)       # the live stream moves on meanwhile
        return [{**r, "exchange": e.name} for r in
                e.parse_snapshot(asset, {"lastUpdateId": 125, "bids": [["1", "1"]], "asks": [["2", "1"]]})]

    s._get_snapshot = slow_old_snapshot

    async def run():
        s._check_gap(exch, "BTCUSDT", 100, 120)
        s._check_gap(exch, "BTCUSDT", 130, 135)           # one real gap
        for lo in range(136, 236, 10):                    # then a contiguous stream
            s._check_gap(exch, "BTCUSDT", lo, lo + 9)
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.1)
        for lo in range(236, 336, 10):
            s._check_gap(exch, "BTCUSDT", lo, lo + 9)

    asyncio.run(run())
    assert len(s._gap_buffer["binance:BTCUSDT"]) == 1
    assert len(fetches) == 1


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
