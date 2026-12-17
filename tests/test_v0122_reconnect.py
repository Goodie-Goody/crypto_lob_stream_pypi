"""0.12.2: reconnect at once after a drop; notice a dead connection within seconds.
Real WebSocket connections to a local server, through a pipe that can be frozen."""
import asyncio
import json
import time
from unittest.mock import patch

import pytest
import websockets

from crypto_lob_stream import LOBStreamer, streamer


def _trade(i):
    return json.dumps({"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": 1_765_900_800_000 + i, "data": [
        {"T": 1_765_900_800_000 + i, "s": "BTCUSDT", "S": "Buy", "v": "0.1", "p": "100", "i": str(i), "BT": False}]})


class Exchange:
    """A fake exchange behind a TCP pipe. ``frozen``: the network died, nobody was told."""

    def __init__(self, talk):
        self.talk, self.opened, self.frozen = talk, [], False

    async def __aenter__(self):
        async def serve(ws):
            self.opened.append(time.monotonic())
            try:
                await self.talk(ws, len(self.opened))
            except websockets.ConnectionClosed:
                pass
        self.server = await websockets.serve(serve, "127.0.0.1", 0)
        port = self.server.sockets[0].getsockname()[1]

        async def pipe(r, w):
            try:
                while data := await r.read(65536):
                    if not frozen_at_start(self, w):
                        w.write(data)
                        await w.drain()
            except (ConnectionError, asyncio.CancelledError):
                pass
            finally:
                w.close()

        def frozen_at_start(ex, w):
            return ex.frozen and w in ex.old

        self.old = set()

        async def accept(r, w):
            r2, w2 = await asyncio.open_connection("127.0.0.1", port)
            if not self.frozen:
                self.old |= {w, w2}              # freezing hits the connections open at that moment
            await asyncio.gather(pipe(r, w2), pipe(r2, w))
        self.front = await asyncio.start_server(accept, "127.0.0.1", 0)
        self.url = f"ws://127.0.0.1:{self.front.sockets[0].getsockname()[1]}"
        return self

    async def __aexit__(self, *a):
        self.front.close()
        self.server.close()


async def _run(ex, tmp_path, seconds, **kw):
    s = LOBStreamer(assets=["BTCUSDT"], exchange="bybit", output_dir=str(tmp_path / "d"),
                    log_dir=str(tmp_path / "l"), **kw)
    events = []
    s._log_connection = lambda name, feed, event, detail: events.append((time.monotonic(), event, detail))
    with patch.object(s.feeds[0].exchange, "ws_url", return_value=ex.url):
        task = asyncio.create_task(s._stream_feed(s.feeds[0]))
        await asyncio.sleep(seconds)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    return s, events


async def _chatty(ws, n):
    for i in range(10_000):
        await ws.send(_trade(i))
        await asyncio.sleep(0.05)


def test_a_dropped_connection_is_replaced_at_once(tmp_path):
    async def drops_first(ws, n):
        for i in range(10 if n == 1 else 1000):
            await ws.send(_trade(i))
            await asyncio.sleep(0.05)

    async def go():
        async with Exchange(drops_first) as ex:
            return ex, await _run(ex, tmp_path, 1.5)
    with patch.object(streamer, "STABLE_S", 0.3):
        ex, (s, ev) = asyncio.run(go())
    down = next(t for t, e, _ in ev if e == "disconnect")
    assert len(ex.opened) == 2 and ex.opened[1] - down < 0.3          # was 5 s


def test_a_dead_network_is_noticed_in_seconds(tmp_path):
    async def go():
        async with Exchange(_chatty) as ex:
            async def freeze():
                await asyncio.sleep(1)
                ex.frozen = True
                return time.monotonic()
            t, out = await asyncio.gather(freeze(), _run(ex, tmp_path, 9, silence_timeout=2))
            return ex, t, out
    with patch.object(streamer, "PONG_WAIT_S", 1), patch.object(streamer, "STABLE_S", 0.5):
        ex, t, (s, ev) = asyncio.run(go())
    assert len(ex.opened) == 2 and ex.opened[1] - t < 7
    assert any(e == "disconnect" and "no answer to a ping" in d for _, e, d in ev)


async def _quiet(ws, n):
    await ws.send(_trade(0))
    await asyncio.sleep(60)


def test_a_quiet_market_is_left_alone(tmp_path):
    async def go():
        async with Exchange(_quiet) as ex:
            await _run(ex, tmp_path, 5, silence_timeout=1)
            return ex
    assert len(asyncio.run(go()).opened) == 1


def test_max_silence_reconnects_even_if_pings_are_answered(tmp_path):
    async def go():
        async with Exchange(_quiet) as ex:
            return ex, await _run(ex, tmp_path, 4.5, silence_timeout=1, max_silence=3)
    ex, (s, ev) = asyncio.run(go())
    assert any("no message for 3 s" == d for _, e, d in ev if e == "disconnect")


def test_a_stalled_program_does_not_blame_the_exchange(tmp_path):
    async def go():
        async with Exchange(_chatty) as ex:
            async def stall():
                await asyncio.sleep(0.5)
                time.sleep(3)                                          # everything stops, as under heavy load
            await asyncio.gather(stall(), _run(ex, tmp_path, 6, silence_timeout=1, max_silence=2))
            return ex
    assert len(asyncio.run(go()).opened) == 1


def test_waits_grow_only_while_connections_keep_failing():
    d, waits = 0, []
    for _ in range(9):
        d = LOBStreamer._next_delay(d, 0)
        waits.append(d)
    assert waits == [1, 2, 4, 8, 16, 32, 60, 60, 60]
    assert LOBStreamer._next_delay(60, 3600) == 0
    assert LOBStreamer._next_delay(0, 5) == 1                          # accepted, then thrown out: not at once


@pytest.mark.parametrize("off", [0, None])
def test_the_check_can_be_switched_off(tmp_path, off):
    async def go():
        async with Exchange(_quiet) as ex:
            await _run(ex, tmp_path, 2.5, silence_timeout=off)
            return ex
    assert len(asyncio.run(go()).opened) == 1
