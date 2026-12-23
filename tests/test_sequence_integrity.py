"""
Sequence-integrity edge cases added in 0.9.3, run through the same mocked
WebSocket pipeline as test_integration_mock.py:

- a second snapshot on the same connection (Bybit/OKX "reset your book")
  is stored and re-anchors gap detection, instead of being dropped;
- an update counter that goes backwards with no new snapshot is recorded
  as a gap row with a negative gap_size, instead of passing silently;
- OKX chains messages by prevSeqId == previous seqId, so a gap of exactly
  one is caught (the old "+1" rule missed it);
- Binance messages already covered by a fresh REST snapshot are not
  mistaken for a counter reset.
"""

import asyncio
import json
from pathlib import Path
from unittest.mock import patch

from crypto_lob_stream.streamer import LOBStreamer
from test_integration_mock import (  # tests/ is on sys.path under pytest
    _FakeConnectCtx,
    _FakeSession,
    _FakeWS,
    _wait_until,
)


def _bybit(kind, u, bid="65000.0"):
    return json.dumps({
        "topic": "orderbook.50.BTCUSDT", "type": kind, "ts": 1700000000000,
        "data": {"s": "BTCUSDT", "u": u, "seq": u * 1000,
                 "b": [[bid, "0.5"]], "a": [["65001.0", "0.3"]]},
    })


def _okx(action, seq, prev=None):
    book = {"ts": "1700000000000", "seqId": seq,
            "bids": [["65000.0", "0.5", "0", "1"]], "asks": []}
    if prev is not None:
        book["prevSeqId"] = prev
    return json.dumps({"arg": {"channel": "books", "instId": "BTC-USDT"},
                       "action": action, "data": [book]})


async def _run(tmp_path, exchange, asset, messages, snapshot_payload=None,
               done=lambda s: False, timeout=1.0):
    s = LOBStreamer(assets=[asset], exchange=exchange, output="local",
                    output_dir=str(tmp_path), flush_interval=9999,
                    log_dir=str(tmp_path / "logs"))
    session = _FakeSession(snapshot_payload or {})

    def fake_connect(url, **kwargs):
        return _FakeConnectCtx(_FakeWS(list(messages)))

    with patch("crypto_lob_stream.streamer.websockets.connect", side_effect=fake_connect), \
         patch("crypto_lob_stream.streamer.aiohttp.ClientSession", return_value=session):
        task = asyncio.create_task(s._stream_feed(s.feeds[0]))
        await _wait_until(lambda: done(s), timeout=timeout)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    return s


def _snapshot_files(tmp_path, exchange, asset):
    return sorted((Path(tmp_path) / "snapshots" / exchange / asset).glob("*.parquet"))


def test_bybit_mid_connection_snapshot_is_stored_and_reanchors(tmp_path):
    msgs = [
        _bybit("snapshot", 100),
        _bybit("delta", 101),
        _bybit("snapshot", 1),   # exchange-side reset: counter restarts
        _bybit("delta", 2),
    ]
    s = asyncio.run(_run(
        tmp_path, "bybit", "BTCUSDT", msgs,
        done=lambda s: len(s._depth_buffer.get("bybit:BTCUSDT", [])) >= 4
        and len(_snapshot_files(tmp_path, "bybit", "BTCUSDT")) >= 2,     # saved in the background
        timeout=10.0,
    ))
    assert len(_snapshot_files(tmp_path, "bybit", "BTCUSDT")) == 2
    assert s._gap_buffer.get("bybit:BTCUSDT", []) == []
    assert s._last_update_id["bybit:BTCUSDT"] == 2


def test_backwards_counter_without_snapshot_is_recorded(tmp_path):
    msgs = [
        _bybit("snapshot", 100),
        _bybit("delta", 101),
        _bybit("delta", 5),      # went backwards, no snapshot
        _bybit("delta", 6),      # continues from the new counter
    ]
    s = asyncio.run(_run(
        tmp_path, "bybit", "BTCUSDT", msgs,
        done=lambda s: len(s._depth_buffer.get("bybit:BTCUSDT", [])) >= 6,
    ))
    gaps = s._gap_buffer["bybit:BTCUSDT"]
    assert len(gaps) == 1
    assert gaps[0]["gap_size"] < 0
    assert gaps[0]["received_update_id"] == 5
    assert s._last_update_id["bybit:BTCUSDT"] == 6


def test_okx_single_missed_message_is_detected(tmp_path):
    msgs = [
        _okx("snapshot", 100),
        _okx("update", 150, prev=100),   # chains correctly
        _okx("update", 170, prev=160),   # message with seqId 160 was missed
    ]
    s = asyncio.run(_run(
        tmp_path, "okx", "BTC-USDT", msgs,
        done=lambda s: len(s._gap_buffer.get("okx:BTC-USDT", [])) >= 1,
    ))
    gaps = s._gap_buffer["okx:BTC-USDT"]
    assert len(gaps) == 1
    assert gaps[0]["expected_update_id"] == 150
    assert gaps[0]["received_update_id"] == 160


def test_okx_exact_one_off_gap_is_caught(tmp_path):
    # prevSeqId = last seqId + 1: the old "first > last + 1" rule let this pass.
    msgs = [
        _okx("snapshot", 100),
        _okx("update", 120, prev=101),
    ]
    s = asyncio.run(_run(
        tmp_path, "okx", "BTC-USDT", msgs,
        done=lambda s: len(s._gap_buffer.get("okx:BTC-USDT", [])) >= 1,
    ))
    assert len(s._gap_buffer["okx:BTC-USDT"]) == 1


def test_binance_messages_covered_by_snapshot_are_not_a_reset(tmp_path):
    snapshot = {"lastUpdateId": 100, "bids": [["65000.0", "0.5"]],
                "asks": [["65001.0", "0.3"]]}
    msgs = [
        json.dumps({"stream": "btcusdt@depth@100ms",
                    "data": {"U": 90, "u": 95, "b": [["65000.0", "0.4"]], "a": []}}),
        json.dumps({"stream": "btcusdt@depth@100ms",
                    "data": {"U": 96, "u": 105, "b": [["65000.0", "0.6"]], "a": []}}),
        json.dumps({"stream": "btcusdt@depth@100ms",
                    "data": {"U": 106, "u": 110, "b": [["65000.0", "0.7"]], "a": []}}),
    ]
    s = asyncio.run(_run(
        tmp_path, "binance", "BTCUSDT", msgs, snapshot_payload=snapshot,
        done=lambda s: len(s._depth_buffer.get("binance:BTCUSDT", [])) >= 3,
    ))
    assert s._gap_buffer.get("binance:BTCUSDT", []) == []
    assert s._last_update_id["binance:BTCUSDT"] == 110
