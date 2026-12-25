"""Stopping the recorder must not lose what it has buffered.

systemd, docker and kill stop a process with SIGTERM. Before 0.14.1 nothing handled it, so the
final flush never ran and every stop or restart lost up to flush_interval seconds of data.
"""
import asyncio
import signal
import subprocess
import sys
import textwrap
import time

import pyarrow.parquet as pq
import pytest

from crypto_lob_stream import LOBStreamer

TRADE = {"timestamp_ms": 1, "exchange_ts": 1, "exchange": "binance", "asset": "BTCUSDT",
         "trade_id": 7, "price": 100.0, "quantity": 1.0, "buyer_maker": True}

SCRIPT = textwrap.dedent(f"""
    import sys
    from unittest.mock import patch
    from crypto_lob_stream import LOBStreamer
    from crypto_lob_stream.exchanges import BinanceExchange
    out = sys.argv[1]
    s = LOBStreamer(assets=["BTCUSDT"], exchange="binance", output_dir=out,
                    flush_interval=3600, log_dir=out + "/logs")
    s._trade_buffer["binance:BTCUSDT"] = [{TRADE!r}]
    # nothing listens on port 9: the feed keeps retrying, as a recorder would during an outage
    with patch.object(BinanceExchange, "ws_url", return_value="ws://127.0.0.1:9"):
        print("running", flush=True)
        s.run()
""")


@pytest.mark.skipif(sys.platform == "win32", reason="SIGTERM is not a catchable signal on Windows")
def test_sigterm_saves_the_buffer(tmp_path):
    p = subprocess.Popen([sys.executable, "-c", SCRIPT, str(tmp_path)],
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "running"
    time.sleep(2)                                   # let the loop start and the feed fail to connect
    p.send_signal(signal.SIGTERM)
    _, err = p.communicate(timeout=30)
    assert p.returncode == 0, err
    files = list((tmp_path / "trades" / "binance" / "BTCUSDT").glob("*.parquet"))
    assert len(files) == 1, err
    assert pq.read_table(files[0]).column("trade_id").to_pylist() == [7]


def test_a_write_under_way_when_stopping_is_not_lost(tmp_path):
    s = LOBStreamer(assets=["BTCUSDT"], exchange="binance", output_dir=str(tmp_path),
                    log_dir=str(tmp_path / "logs"))

    def slow_failing_write(batches, ts_str):
        time.sleep(0.5)
        return {}, batches                          # every batch failed, e.g. the disk was full

    s._write_batches = slow_failing_write
    s._trade_buffer["binance:BTCUSDT"] = [dict(TRADE)]

    async def stop_mid_write():
        flush = asyncio.create_task(s._flush_async(force=True))
        await asyncio.sleep(0.1)
        flush.cancel()
        with pytest.raises(asyncio.CancelledError):
            await flush

    asyncio.run(stop_mid_write())
    # back in the buffer, so the final flush on shutdown tries it again
    assert [r["trade_id"] for r in s._trade_buffer["binance:BTCUSDT"]] == [7]


SLOW = textwrap.dedent(f"""
    import sys, time
    from unittest.mock import patch
    from crypto_lob_stream import LOBStreamer
    from crypto_lob_stream.exchanges import BinanceExchange
    out = sys.argv[1]
    s = LOBStreamer(assets=["BTCUSDT"], exchange="binance", output_dir=out,
                    flush_interval=1, log_dir=out + "/logs")
    real, calls = s._write_batches, []

    def slow(batches, ts_str):          # the first write is slow and fails, as on a full disk
        calls.append(1)
        if len(calls) == 1:
            print("writing", flush=True)
            time.sleep(1.5)
            return {{}}, batches
        return real(batches, ts_str)

    s._write_batches = slow
    s._trade_buffer["binance:BTCUSDT"] = [{TRADE!r}]
    with patch.object(BinanceExchange, "ws_url", return_value="ws://127.0.0.1:9"):
        s.run()
""")


@pytest.mark.skipif(sys.platform == "win32", reason="SIGTERM is not a catchable signal on Windows")
def test_a_second_sigterm_during_a_write_does_not_lose_it(tmp_path):
    p = subprocess.Popen([sys.executable, "-c", SLOW, str(tmp_path)],
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "writing"
    p.send_signal(signal.SIGTERM)
    time.sleep(0.15)
    p.send_signal(signal.SIGTERM)                   # impatient: a second one
    _, err = p.communicate(timeout=30)
    assert p.returncode == 0, err
    files = list((tmp_path / "trades" / "binance" / "BTCUSDT").glob("*.parquet"))
    assert len(files) == 1, err


def test_cancelling_every_task_at_once_does_not_lose_a_write(tmp_path):
    """What asyncio.run does on the way out, and Ctrl+C did on Python 3.10: every task is cancelled together."""
    s = LOBStreamer(assets=["BTCUSDT"], exchange="binance", output_dir=str(tmp_path),
                    log_dir=str(tmp_path / "logs"))

    def slow_failing_write(batches, ts_str):
        time.sleep(0.5)
        return {}, batches

    s._write_batches = slow_failing_write
    s._trade_buffer["binance:BTCUSDT"] = [dict(TRADE)]

    async def cancel_all():
        flush = asyncio.create_task(s._flush_async(force=True))
        await asyncio.sleep(0.1)
        for t in asyncio.all_tasks():
            if t is not asyncio.current_task():
                t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await flush

    asyncio.run(cancel_all())
    assert [r["trade_id"] for r in s._trade_buffer["binance:BTCUSDT"]] == [7]


def test_a_clock_step_back_does_not_stop_flushing(tmp_path, monkeypatch):
    s = LOBStreamer(assets=["BTCUSDT"], exchange="binance", output_dir=str(tmp_path),
                    flush_interval=300, log_dir=str(tmp_path / "logs"))
    s._last_flush -= 301                            # five minutes of steady time have passed
    monkeypatch.setattr(time, "time", lambda: 0.0)  # and the wall clock has jumped back
    s._trade_buffer["binance:BTCUSDT"] = [dict(TRADE)]
    s._flush()
    assert list((tmp_path / "trades" / "binance" / "BTCUSDT").glob("*.parquet"))


@pytest.mark.skipif(sys.platform == "win32", reason="SIGTERM is not a catchable signal on Windows")
def test_the_sigterm_handler_is_removed_when_run_returns(tmp_path):
    script = SCRIPT + "import signal\nprint('after', signal.getsignal(signal.SIGTERM) == signal.SIG_DFL, flush=True)\n"
    p = subprocess.Popen([sys.executable, "-c", script, str(tmp_path)],
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "running"
    time.sleep(2)
    p.send_signal(signal.SIGTERM)
    out, err = p.communicate(timeout=30)
    assert "after True" in out, err
