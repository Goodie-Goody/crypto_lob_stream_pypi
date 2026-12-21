"""Full books at a regular interval (checkpoint_interval)."""
import asyncio
import json
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
import websockets

from crypto_lob_stream import LOBStreamer
from crypto_lob_stream.reconstruct import BookReconstructor


def recorder(tmp_path, exchange, *assets, **kw):
    return LOBStreamer(assets=list(assets), exchange=exchange, output_dir=str(tmp_path / "data"),
                       log_dir=str(tmp_path / "logs"), **kw)


def book(symbol, size):
    return json.dumps({"channel": "book", "type": "snapshot", "data": [{
        "symbol": symbol, "timestamp": "2026-12-19T12:00:00.500000Z", "checksum": 1,
        "bids": [{"price": 100.0, "qty": size}], "asks": [{"price": 101.0, "qty": 1.0}]}]})


async def checkpoint(rec, messages, monkeypatch, timeout=5):
    """Take one checkpoint from a server that sends `messages`; returns what it was asked for."""
    asked = []

    async def serve(ws):
        asked.append(json.loads(await ws.recv()))
        for m in messages:
            await ws.send(m)
        await ws.wait_closed()

    async with websockets.serve(serve, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        monkeypatch.setattr(rec.feeds[0].exchange, "ws_url", lambda assets: f"ws://127.0.0.1:{port}")
        await rec._take_checkpoint(rec.feeds[0], timeout)
    return asked


def saved(tmp_path, table):
    return [r for p in sorted((tmp_path / "data" / table).rglob("*.parquet")) for r in pq.read_table(p).to_pylist()]


def test_socket_exchange(tmp_path, monkeypatch):
    rec = recorder(tmp_path, "kraken", "BTC/USD", "ETH/USD")
    asked = asyncio.run(checkpoint(rec, ["not json", "[]", json.dumps({"channel": "heartbeat"}), book("BTC/USD", 2.0),
                                         book("BTC/USD", 9.0), book("ETH/USD", 3.0)], monkeypatch))
    assert asked[0]["method"] == "subscribe"
    rec._flush(force=True)
    rows = saved(tmp_path, "checkpoints")
    assert {(r["asset"], r["quantity"]) for r in rows if r["side"] == "bid"} == {("BTC/USD", 2.0), ("ETH/USD", 3.0)}
    assert len(rows) == 4 and {r["exchange"] for r in rows} == {"kraken"}
    assert saved(tmp_path, "snapshots") == []            # a separate table: nothing that reads snapshots changes


def test_a_silent_exchange_keeps_what_did_arrive(tmp_path, monkeypatch):
    rec = recorder(tmp_path, "kraken", "BTC/USD", "ETH/USD")
    asyncio.run(checkpoint(rec, [book("BTC/USD", 2.0)], monkeypatch, timeout=0.5))
    rec._flush(force=True)
    assert {r["asset"] for r in saved(tmp_path, "checkpoints")} == {"BTC/USD"}


def test_rest_exchange_leaves_gap_detection_alone(tmp_path, monkeypatch):
    rec = recorder(tmp_path, "binance", "BTCUSDT", resync_on_gap=False)
    exch, asset = rec.feeds[0].exchange, rec.feeds[0].assets[0]

    async def get(e, a):
        return [{"timestamp_ms": 1, "exchange": "binance", "asset": "BTCUSDT", "side": "bid",
                 "price": 100.0, "quantity": 1.0, "last_update_id": 999}]

    monkeypatch.setattr(rec, "_get_snapshot", get)
    rec._check_gap(exch, asset, 1, 10)
    asyncio.run(rec._take_checkpoint(rec.feeds[0]))       # far ahead of the stream
    rec._check_gap(exch, asset, 15, 20)                   # 11 to 14 are missing
    assert [g["gap_size"] for b in rec._gap_buffer.values() for g in b] == [4]


def test_timing_and_off_by_default(tmp_path, monkeypatch, caplog):
    assert recorder(tmp_path, "kraken", "BTC/USD").checkpoint_interval == 0
    with pytest.raises(ValueError, match="checkpoint_interval"):
        recorder(tmp_path, "kraken", "BTC/USD", checkpoint_interval=5)
    rec, waits = recorder(tmp_path, "kraken", "BTC/USD", checkpoint_interval=3600), []

    async def sleep(s):
        waits.append(round(s))
        if len(waits) == 3:
            raise asyncio.CancelledError

    async def take(feed):
        pass

    clock = iter([7200 + 3000, 7200 + 3610.2, 7200 + 3 * 3600 + 11])     # the second one ran far too long
    monkeypatch.setattr("crypto_lob_stream.streamer.time", SimpleNamespace(time=lambda: next(clock)))
    monkeypatch.setattr("crypto_lob_stream.streamer.asyncio.sleep", sleep)
    monkeypatch.setattr(rec, "_take_checkpoint", take)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(rec._checkpoint_loop(rec.feeds[0]))
    assert waits == [610, 3600, 3599]                     # ten seconds past the hour, once an hour
    assert [r.message for r in caplog.records if "skipped" in r.message] == ["[kraken] Running late: 1 checkpoint(s) skipped"]


def test_the_documented_replay():
    """Received from the whole interval (0 s), used from 10 s after the checkpoint: right whether the
    separate connection was ahead of the recorded one or behind."""
    import random
    rng = random.Random(1)
    updates = [(t, rng.choice([99.0, 98.0, 97.0]), rng.choice([0, 1, 2, 3])) for t in range(-5_000, 40_000, 7)]
    updates = [(-5_001, 90.0, 5.0)] + updates             # 90.0 never changes again: only the checkpoint has it

    def book_at(end, start=-9_999, base=()):
        book = BookReconstructor()
        for _t, price, size in [*base, *(u for u in updates if start <= u[0] <= end)]:
            book.apply_diff("bid", price, size)
        return book.bids

    received = 10_400
    for shown in (1_000, 10_000, 10_400, 20_000):         # from 9.4 s behind the recording to 9.6 s ahead
        checkpoint = [(shown, p, q) for p, q in book_at(shown).items()]
        for now in (received + 10_000, 30_000, 39_999):
            assert book_at(now, start=0, base=checkpoint) == book_at(now)


def test_a_table_that_cannot_be_written_does_not_stop_the_others(tmp_path):
    rec = recorder(tmp_path, "kraken", "BTC/USD")
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "checkpoints").write_text("a file where the folder should be")
    level = {"timestamp_ms": 1, "exchange": "kraken", "asset": "BTC/USD", "side": "bid", "price": 1.0,
             "quantity": 1.0, "last_update_id": 1}
    rec._checkpoint_buffer["kraken:BTC/USD"].append(dict(level))
    rec._depth_buffer["kraken:BTC/USD"].append(level | {"exchange_ts": 1, "first_update_id": 1})
    rec._flush(force=True)
    assert len(saved(tmp_path, "depth")) == 1
    assert len(rec._checkpoint_buffer["kraken:BTC/USD"]) == 1        # kept, and tried again next time
