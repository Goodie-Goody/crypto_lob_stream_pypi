"""Maintenance announced by the exchanges (maintenance_interval). The messages are the examples in their documentation."""
import asyncio
import time

import pyarrow.parquet as pq
import pytest
from aiohttp import web

from crypto_lob_stream import LOBStreamer
from crypto_lob_stream.exchanges import CoinbaseExchange, KrakenExchange, OKXExchange

KRAKEN = {"error": [], "result": {"events": [{
    "event_id": 34, "title": "REST API infrastructure upgrade", "expected_start_utc": "2026-05-14T02:00:00Z",
    "expected_end_utc": "2026-05-14T02:30:00Z", "time_to_start_s": 236940, "phase": "announced",
    "affected_services": ["spot_rest", "spot_ws"], "source_url": "https://status.kraken.com/incidents/d3f8h1xpqv62"}]}}
OKX = {"code": "0", "msg": "", "data": [{
    "begin": "1672823400000", "end": "1672823520000", "href": "", "preOpenBegin": "", "scheDesc": "",
    "serviceType": "8", "state": "scheduled", "maintType": "1", "env": "1", "system": "unified",
    "title": "Trading account system upgrade (in batches of accounts)"}]}


def notice(**kw):
    return {"notice_id": "1", "state": "scheduled", "start_ms": 1, "end_ms": 2, "affects": "", "title": "t", "url": ""} | kw


def recorder(tmp_path, *exchanges, **kw):
    return LOBStreamer(exchanges=[{"exchange": e, "assets": [a]} for e, a in exchanges],
                       output_dir=str(tmp_path / "data"), log_dir=str(tmp_path / "logs"), **kw)


def saved(rec, tmp_path):
    rec._flush(force=True)
    return [r for p in sorted((tmp_path / "data" / "maintenance").rglob("*.parquet")) for r in pq.read_table(p).to_pylist()]


def test_each_feed():
    assert KrakenExchange().parse_maintenance(KRAKEN) == [{
        "notice_id": "34", "state": "scheduled", "start_ms": 1778724000000, "end_ms": 1778725800000,
        "affects": "spot_rest, spot_ws", "title": "REST API infrastructure upgrade",
        "url": "https://status.kraken.com/incidents/d3f8h1xpqv62"}]
    okx, = OKXExchange().parse_maintenance(OKX)
    assert (okx["state"], okx["start_ms"], okx["end_ms"]) == ("scheduled", 1672823400000, 1672823520000)
    assert okx["affects"] == "trading (some accounts)"
    assert CoinbaseExchange().maintenance_url == ""


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="no way to change the zone of a running Python on Windows")
def test_a_time_without_a_zone_is_utc(monkeypatch):
    from crypto_lob_stream.exchanges import _iso_ms
    monkeypatch.setenv("TZ", "JST-9")          # nine hours ahead, needs no time zone files
    time.tzset()
    try:
        assert _iso_ms("2026-05-14T02:00:00") == _iso_ms("2026-05-14T02:00:00Z") == 1778724000000
        assert _iso_ms("2026-05-14T11:00:00+09:00") == 1778724000000          # a given zone is kept
        for exchange in (KrakenExchange(), CoinbaseExchange()):           # the message times too
            assert exchange._parse_iso_ms("2026-05-14T02:00:00") == 1778724000000
            assert exchange._parse_iso_ms("2026-05-14T02:00:00.123456Z") == 1778724000123
            assert exchange._parse_iso_ms("nonsense") is None
    finally:
        monkeypatch.undo()
        time.tzset()


def test_nothing_planned():
    """The answers received on 20 December 2026. Anything else without a list is still an error."""
    assert KrakenExchange().parse_maintenance({"error": [], "result": {}}) == []
    assert OKXExchange().parse_maintenance({"code": "0", "data": [], "msg": ""}) == []
    with pytest.raises(KeyError):
        KrakenExchange().parse_maintenance({"error": [], "result": {"renamed": []}})
    with pytest.raises(KeyError):
        KrakenExchange().parse_maintenance({"result": {}})
    for odd in (None, "", False, ["EService:Unavailable"]):
        with pytest.raises(ValueError):
            KrakenExchange().parse_maintenance({"error": odd, "result": {}})


def test_demo_trading_is_left_out():
    assert OKXExchange().parse_maintenance({"code": "0", "data": [OKX["data"][0] | {"env": "2"}]}) == []


@pytest.mark.parametrize("exchange, answer", [
    (KrakenExchange, {"error": ["EService:Unavailable"]}),
    (OKXExchange, {"code": "50011", "msg": "Too Many Requests", "data": []})])
def test_an_error_is_not_mistaken_for_no_maintenance(exchange, answer):
    with pytest.raises(ValueError):
        exchange().parse_maintenance(answer)


def test_only_news_is_saved(tmp_path):
    rec = recorder(tmp_path, ("kraken", "BTC/USD"))
    for listed in ([notice()], [notice()], [notice(end_ms=9)], [], []):
        rec._store_notices("kraken", listed)
    assert [(r["state"], r["end_ms"]) for r in saved(rec, tmp_path)] == [("scheduled", 2), ("scheduled", 9), ("removed", 9)]


def test_one_request_per_feed_and_a_failure_changes_nothing(tmp_path, monkeypatch):
    rec, asked = recorder(tmp_path, ("okx", "BTC-USDT"), ("okx_swap", "BTC-USDT-SWAP"), ("coinbase", "BTC-USD"),
                          maintenance_interval=60), []
    answers = [web.json_response(OKX), web.Response(status=503), web.json_response({"code": "50011", "data": []}),
               web.Response(text="<html>", content_type="text/html")]

    async def serve(request):
        asked.append(request.path)
        return answers[len(asked) - 1]

    async def main():
        app = web.Application()
        app.router.add_get("/status", serve)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        url = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/status"
        for f in rec.feeds[:2]:
            monkeypatch.setattr(f.exchange, "maintenance_url", url)
        real_sleep = asyncio.sleep

        async def sleep(s):
            assert s == 60
            if len(asked) == len(answers):
                raise asyncio.CancelledError
            await real_sleep(0)

        monkeypatch.setattr("crypto_lob_stream.streamer.asyncio.sleep", sleep)
        try:
            await rec._maintenance_loop()
        except asyncio.CancelledError:
            pass
        monkeypatch.undo()
        await runner.cleanup()

    asyncio.run(main())
    assert len(asked) == 4
    assert sorted((r["exchange"], r["asset"], r["state"]) for r in saved(rec, tmp_path)) == [
        ("okx", "ALL", "scheduled"), ("okx_swap", "ALL", "scheduled")]


def test_off_by_default(tmp_path):
    assert recorder(tmp_path, ("kraken", "BTC/USD")).maintenance_interval == 0
    with pytest.raises(ValueError, match="maintenance_interval"):
        recorder(tmp_path, ("kraken", "BTC/USD"), maintenance_interval=5)
