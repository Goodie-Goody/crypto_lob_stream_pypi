"""Exchange adapter fixes from Gemini's audit of exchanges.py."""
import zlib

import pyarrow as pa

from crypto_lob_stream import LOBStreamer
from crypto_lob_stream.exchanges import (BinanceFuturesExchange, BybitExchange, BybitLinearExchange, CoinbaseExchange,
                                         KrakenExchange, OKXExchange, OKXSwapExchange, _iso_ms)
from crypto_lob_stream.schemas import TRADE_SCHEMA


def test_okx_empty_strings_are_missing_values_not_errors():
    swap = OKXSwapExchange()
    oi = swap.parse_message({"arg": {"channel": "open-interest", "instId": "BTC-USDT-SWAP"},
                             "data": [{"instId": "BTC-USDT-SWAP", "oi": "100", "oiCcy": "1", "oiUsd": "", "ts": ""}]})
    assert len(oi) == 1 and oi[0]["open_interest_value"] is None and oi[0]["exchange_ts"] is None
    book = OKXExchange().parse_message({"arg": {"channel": "books", "instId": "BTC-USDT"}, "action": "update",
                                        "data": [{"bids": [["1", "1", "0", "1"]], "asks": [], "ts": "",
                                                  "seqId": 2, "prevSeqId": 1}]})
    assert book and book[0]["exchange_ts"] is None
    notices = OKXExchange().parse_maintenance({"code": "0", "data": [
        {"begin": "", "end": "", "state": "scheduled", "serviceType": "0", "title": "t"}]})
    assert notices[0]["start_ms"] is None


def test_bybit_numeric_trade_ids_always_fit_int64():
    big = BybitExchange._trade_id("9223372036854775808")
    assert 0 <= big < 2 ** 63
    assert BybitExchange._trade_id("2290000001224566789") == 2290000001224566789
    pa.Table.from_pylist([{"timestamp_ms": 1, "exchange_ts": 1, "exchange": "bybit", "asset": "X",
                           "trade_id": big, "price": 1.0, "quantity": 1.0, "buyer_maker": True}], schema=TRADE_SCHEMA)


def test_binance_futures_without_pu_is_not_a_gap(tmp_path):
    s = LOBStreamer(assets=["BTCUSDT"], exchange="binance_futures", output_dir=str(tmp_path),
                    log_dir=str(tmp_path / "logs"))
    bf = s.feeds[0].exchange
    for U, u in ((100, 110), (111, 120)):
        for r in bf.parse_message({"stream": "btcusdt@depth@100ms",
                                   "data": {"U": U, "u": u, "b": [["1", "1"]], "a": []}}):
            s._ingest(bf.name, bf, r)
    assert not s._gap_buffer["binance_futures:BTCUSDT"]


def test_binance_futures_error_replies_are_errors_not_empty():
    bf = BinanceFuturesExchange()
    for parse in (bf.parse_funding_history, bf.parse_open_interest):
        try:
            parse("BTCUSDT", {"code": -1121, "msg": "Invalid symbol."})
        except ValueError as e:
            assert "Invalid symbol" in str(e)
        else:
            raise AssertionError("an error reply was taken for no data")


def _match(kind, trade_id):
    return {"type": kind, "product_id": "BTC-USD", "trade_id": trade_id, "price": "1", "size": "1",
            "side": "buy", "time": "2026-12-21T00:00:00.000000Z"}


def test_coinbase_last_match_is_saved_only_when_it_was_missed():
    cb = CoinbaseExchange()
    assert cb.parse_message(_match("last_match", 10)) == []        # before the recording started
    assert len(cb.parse_message(_match("match", 11))) == 1
    assert cb.parse_message(_match("last_match", 11)) == []        # reconnect, nothing traded: a repeat
    assert len(cb.parse_message(_match("last_match", 15))) == 1    # traded while reconnecting: missed
    assert cb.parse_message(_match("match", 15))[0]["trade_id"] == 15


def test_coinbase_l2update_ignores_unknown_sides_and_missing_products():
    cb = CoinbaseExchange()
    base = {"type": "l2update", "product_id": "BTC-USD", "time": "2026-12-21T00:00:00.000000Z"}
    assert [r["side"] for r in cb.parse_message({**base, "changes": [["buy", "1", "1"], ["??", "1", "1"],
                                                                    ["sell", "2", "1"]]})] == ["bid", "ask"]
    assert cb.parse_message({**base, "product_id": "", "changes": [["buy", "1", "1"]]}) == []


def test_kraken_checksum_numbers_in_exponent_form():
    assert KrakenExchange._fmt_num("1e-5") == KrakenExchange._fmt_num("0.00001") == "1"
    assert KrakenExchange._fmt_num("1.5e-05") == "15"
    assert KrakenExchange._fmt_num("65000.10") == "6500010"
    assert zlib.crc32(b"1") == zlib.crc32(KrakenExchange._fmt_num("1e-5").encode())


def test_kraken_asks_for_no_trade_snapshot():
    msgs = KrakenExchange().subscribe_messages(["BTCUSD"])
    trade = [m for m in msgs if m["params"]["channel"] == "trade"][0]
    assert trade["params"]["snapshot"] is False


def test_times_with_any_number_of_decimals():
    assert _iso_ms("2026-01-01T00:00:00.12Z") == 1767225600120
    assert _iso_ms("2026-01-01T00:00:00.12345Z") == 1767225600123
    assert _iso_ms("2026-01-01T00:00:00.123456789Z") == 1767225600123


def test_settlements_already_saved_are_not_saved_again_after_a_restart(tmp_path):
    def run_once():
        s = LOBStreamer(assets=["BTCUSDT"], exchange="binance_futures", output_dir=str(tmp_path),
                        log_dir=str(tmp_path / "logs"))
        bf = s.feeds[0].exchange
        for r in bf.parse_funding_history("BTCUSDT", [{"symbol": "BTCUSDT", "fundingTime": t, "fundingRate": "0.0001"}
                                                      for t in (1000, 2000, 3000)]):
            s._ingest(bf.name, bf, r)
        n = len(s._funding_settlement_buffer["binance_futures:BTCUSDT"])
        s._flush(force=True)
        return n

    assert run_once() == 3
    assert run_once() == 0


def test_bybit_open_interest_takes_the_value_bybit_last_sent():
    by = BybitLinearExchange()

    def tick(kind, **d):
        return by.parse_message({"topic": "tickers.BTCUSDT", "type": kind, "ts": 1, "data": {"symbol": "BTCUSDT", **d}})

    tick("snapshot", openInterest="100", openInterestValue="500000", fundingRate="0.0001")
    for oi in ("150", "160", "170"):                   # open interest moves, its value isn't resent
        got = [r for r in tick("delta", openInterest=oi) if r["type"] == "open_interest"]
        assert got[0]["open_interest"] == float(oi) and got[0]["open_interest_value"] == 500000.0
    got = [r for r in tick("delta", openInterest="180", openInterestValue="900000") if r["type"] == "open_interest"]
    assert got[0]["open_interest_value"] == 900000.0
    fresh = BybitLinearExchange()                      # never sent a value: saved without one, not dropped
    got = [r for r in fresh.parse_message({"topic": "tickers.BTCUSDT", "type": "snapshot", "ts": 1,
                                           "data": {"symbol": "BTCUSDT", "openInterest": "5"}})
           if r["type"] == "open_interest"]
    assert got and got[0]["open_interest_value"] is None
