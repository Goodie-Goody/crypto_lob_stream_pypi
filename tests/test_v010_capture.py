"""
0.10.0 additions: native bookTicker, full liquidation fields, funding
settlements, connection log, raw message capture and coverage manifests.
"""

import asyncio
import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pyarrow.parquet as pq

from crypto_lob_stream import build_manifest, summarize_by_day, write_manifest
from crypto_lob_stream.exchanges import BinanceExchange, BinanceFuturesExchange
from crypto_lob_stream.streamer import LOBStreamer
from test_integration_mock import _FakeConnectCtx, _FakeSession, _FakeWS, _wait_until  # tests/ is on sys.path under pytest


def _streamer(tmp_path, **kw):
    kw.setdefault("assets", ["BTCUSDT"])
    return LOBStreamer(output="local", output_dir=str(tmp_path),
                       flush_interval=9999, log_dir=str(tmp_path / "logs"), **kw)


# ── bookTicker ───────────────────────────────────────────────────────────

def test_book_ticker_stream_only_requested_when_enabled():
    b = BinanceExchange()
    assert "@bookTicker" not in b.ws_url(["btcusdt"])
    b.book_ticker = True
    assert "btcusdt@bookTicker" in b.ws_url(["btcusdt"])
    f = BinanceFuturesExchange()
    f.book_ticker = True
    assert "btcusdt@bookTicker" in f.ws_url(["btcusdt"])


def test_book_ticker_parse_spot_and_futures():
    spot = {"stream": "btcusdt@bookTicker",
            "data": {"u": 400900217, "s": "BTCUSDT", "b": "25.35", "B": "31.2",
                     "a": "25.36", "A": "40.6"}}
    (r,) = BinanceExchange().parse_message(spot)
    assert r["type"] == "book_ticker" and r["exchange_ts"] is None
    assert (r["update_id"], r["bid_price"], r["bid_qty"], r["ask_price"], r["ask_qty"]) == (
        400900217, 25.35, 31.2, 25.36, 40.6)
    fut = {"stream": "btcusdt@bookTicker",
           "data": {"e": "bookTicker", "u": 7, "E": 1568014460893, "T": 1568014460891,
                    "s": "BTCUSDT", "b": "1.0", "B": "2.0", "a": "1.1", "A": "3.0"}}
    (r,) = BinanceFuturesExchange().parse_message(fut)
    assert r["type"] == "book_ticker" and r["exchange_ts"] == 1568014460893


# ── liquidations ─────────────────────────────────────────────────────────

def test_force_order_keeps_full_fields():
    msg = {"stream": "btcusdt@forceOrder", "data": {"e": "forceOrder", "E": 1, "o": {
        "s": "BTCUSDT", "S": "SELL", "o": "LIMIT", "f": "IOC", "q": "0.014",
        "p": "9910", "ap": "9910.5", "X": "FILLED", "l": "0.014", "z": "0.014",
        "T": 1568014460893}}}
    (r,) = BinanceFuturesExchange().parse_message(msg)
    assert r["order_type"] == "LIMIT" and r["time_in_force"] == "IOC"
    assert r["order_status"] == "FILLED"
    assert r["avg_price"] == 9910.5 and r["filled_qty_cum"] == 0.014
    assert r["last_filled_qty"] == 0.014


def test_liquidations_without_extra_fields_still_flush(tmp_path):
    s = _streamer(tmp_path, exchange="bybit_linear")
    s._ingest("bybit_linear", s.exchange, {
        "type": "liquidation", "asset": "BTCUSDT", "timestamp_ms": 1,
        "exchange_ts": 1, "side": "buy", "price": 1.0, "quantity": 2.0})
    s._flush(force=True)
    (f,) = (Path(tmp_path) / "liquidations" / "bybit_linear" / "BTCUSDT").glob("*.parquet")
    t = pq.read_table(f)
    assert t.column("avg_price").to_pylist() == [None]
    assert t.column("order_status").to_pylist() == [None]


# ── funding settlements ──────────────────────────────────────────────────

FUNDING_HISTORY = [
    {"symbol": "BTCUSDT", "fundingTime": 1700006400000, "fundingRate": "0.00010000", "markPrice": "37000.1"},
    {"symbol": "BTCUSDT", "fundingTime": 1700035200000, "fundingRate": "-0.00005000", "markPrice": ""},
]


def test_funding_history_parse():
    recs = BinanceFuturesExchange().parse_funding_history("BTCUSDT", FUNDING_HISTORY)
    assert [r["exchange_ts"] for r in recs] == [1700006400000, 1700035200000]
    assert recs[0]["mark_price"] == 37000.1 and recs[1]["mark_price"] is None
    assert BinanceExchange().funding_history_url("BTCUSDT") == ""


def test_funding_settlements_are_polled_and_deduplicated(tmp_path):
    s = _streamer(tmp_path, exchange="binance_futures")
    session = _FakeSession(FUNDING_HISTORY)

    async def run():
        with patch("crypto_lob_stream.streamer.aiohttp.ClientSession", return_value=session):
            await s._poll_funding_history(s.exchange, "BTCUSDT")
            await s._poll_funding_history(s.exchange, "BTCUSDT")   # same two again

    asyncio.run(run())
    rows = s._funding_settlement_buffer["binance_futures:BTCUSDT"]
    assert [r["exchange_ts"] for r in rows] == [1700006400000, 1700035200000]
    assert session.get_calls == 2


# ── connection log and raw capture ───────────────────────────────────────

def test_connection_log_and_raw_capture(tmp_path):
    s = _streamer(tmp_path, exchange="binance", book_ticker=True, keep_raw=True)
    msgs = [
        json.dumps({"stream": "btcusdt@bookTicker",
                    "data": {"u": 1, "b": "1.0", "B": "2.0", "a": "1.1", "A": "3.0"}}),
        json.dumps({"stream": "btcusdt@trade",
                    "data": {"T": 1, "t": 1, "p": "1.0", "q": "1.0", "m": False}}),
    ]
    snapshot = {"lastUpdateId": 1, "bids": [], "asks": []}

    async def run():
        with patch("crypto_lob_stream.streamer.websockets.connect",
                   side_effect=lambda url, **k: _FakeConnectCtx(_FakeWS(list(msgs)))), \
             patch("crypto_lob_stream.streamer.aiohttp.ClientSession",
                   return_value=_FakeSession(snapshot)):
            task = asyncio.create_task(s._stream_feed(s.feeds[0]))
            await _wait_until(lambda: len(s._raw_buffer.get("binance:ALL", [])) >= 2)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())

    assert len(s._book_ticker_buffer["binance:BTCUSDT"]) == 1
    raw = s._raw_buffer["binance:ALL"]
    assert [r["payload"] for r in raw] == msgs
    assert [r["seq"] for r in raw] == [1, 2]
    events = [(c["feed"], c["event"]) for c in s._connection_buffer["binance:ALL"]]
    assert events == [("main", "connect"), ("main", "disconnect")]
    assert s._connection_buffer["binance:ALL"][-1]["detail"] == "stopped"

    s._flush(force=True)
    for table in ("raw", "connections", "book_ticker"):
        assert list((Path(tmp_path) / table / "binance").rglob("*.parquet")), table


def test_raw_capture_off_by_default(tmp_path):
    s = _streamer(tmp_path)
    s._capture_raw("binance", "main", "{}")
    assert not s._raw_buffer


# ── manifests ────────────────────────────────────────────────────────────

def test_manifest_rows_checksums_and_day_summary(tmp_path):
    s = _streamer(tmp_path)
    for i, ts in enumerate([1700000000000, 1700000060000, 1700090000000]):
        s._trade_buffer["binance:BTCUSDT"].append({
            "timestamp_ms": ts, "exchange_ts": ts, "exchange": "binance",
            "asset": "BTCUSDT", "trade_id": i, "price": 1.0, "quantity": 1.0,
            "buyer_maker": False})
    s._flush(force=True)

    rows = build_manifest(str(tmp_path))
    (r,) = [x for x in rows if x["table"] == "trades"]
    f = Path(tmp_path) / r["path"]
    assert r["sha256"] == hashlib.sha256(f.read_bytes()).hexdigest()
    assert r["rows"] == 3 and r["bytes"] == f.stat().st_size
    assert (r["exchange"], r["asset"]) == ("binance", "BTCUSDT")
    assert (r["min_timestamp_ms"], r["max_timestamp_ms"]) == (1700000000000, 1700090000000)

    (d,) = [x for x in summarize_by_day(rows) if x["table"] == "trades"]
    assert d["day"] == "2023-11-14" and d["files"] == 1 and d["rows"] == 3

    out = Path(tmp_path) / "m" / "MANIFEST.json"
    write_manifest(rows, str(out))
    assert json.loads(out.read_text())[0]["sha256"]
