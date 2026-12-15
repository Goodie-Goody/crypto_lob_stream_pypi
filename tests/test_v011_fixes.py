"""0.11.0: Bybit subscribe batching and OKX fill counts."""
from crypto_lob_stream.exchanges import (BybitExchange, BybitLinearExchange,
                                         OKXExchange, BYBIT_MAX_ARGS)


def test_bybit_spot_batches_at_ten_topics():
    msgs = BybitExchange().subscribe_messages(["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT",
                                               "DOGEUSDT", "LINKUSDT", "ADAUSDT"])
    assert [len(m["args"]) for m in msgs] == [10, 4]
    assert all(m["op"] == "subscribe" for m in msgs)
    topics = [t for m in msgs for t in m["args"]]
    assert len(topics) == len(set(topics)) == 14


def test_bybit_small_subscription_is_one_message():
    msgs = BybitExchange().subscribe_messages(["BTCUSDT"])
    assert msgs == [{"op": "subscribe", "args": ["orderbook.50.BTCUSDT", "publicTrade.BTCUSDT"]}]


def test_bybit_linear_batches_too():
    msgs = BybitLinearExchange().subscribe_messages(["BTCUSDT", "ETHUSDT", "SOLUSDT"])
    assert all(len(m["args"]) <= BYBIT_MAX_ARGS for m in msgs)
    assert sum(len(m["args"]) for m in msgs) == 12


def _okx_trade(**extra):
    t = {"instId": "BTC-USDT", "tradeId": "1", "px": "100", "sz": "0.5", "side": "buy", "ts": "1700000000000"}
    t.update(extra)
    return {"arg": {"channel": "trades", "instId": "BTC-USDT"}, "data": [t]}


def test_okx_keeps_fill_count():
    out = OKXExchange().parse_message(_okx_trade(count="7"))
    assert out[0]["fill_count"] == 7


def test_okx_fill_count_defaults_to_one():
    out = OKXExchange().parse_message(_okx_trade())
    assert out[0]["fill_count"] == 1
