"""0.12.0 recorder changes: Bybit funding from partial ticker messages; deeper Bybit linear and Kraken books."""
import pytest

from crypto_lob_stream.exchanges import get_exchange
from crypto_lob_stream.reconstruct import captured_depth

T = 1_765_900_800_000


def _tick(ex, ts, kind="delta", symbol="BTCUSDT", **fields):
    out = ex.parse_message({"topic": f"tickers.{symbol}", "type": kind, "ts": ts, "data": {"symbol": symbol, **fields}})
    return [r for r in out if r["type"] == "funding"], [r for r in out if r["type"] == "open_interest"]


FULL = dict(markPrice="48000.5", fundingRate="0.0001", nextFundingTime=str(T + 3_600_000),
            openInterest="70000.1", openInterestValue="3360000000")


def test_funding_is_built_from_partial_messages():
    ex = get_exchange("bybit_linear")
    f, oi = _tick(ex, T, "snapshot", **FULL)
    assert len(f) == len(oi) == 1
    f, oi = _tick(ex, T + 100, fundingRate="0.00012")          # the rate alone: sent at once
    assert oi == [] and f[0]["funding_rate"] == 0.00012
    assert f[0]["mark_price"] == 48000.5 and f[0]["next_funding_ms"] == T + 3_600_000 and f[0]["exchange_ts"] == T + 100
    f, _ = _tick(ex, T + 3_600_000, nextFundingTime=str(T + 32_400_000))
    assert f[0]["next_funding_ms"] == T + 32_400_000 and f[0]["funding_rate"] == 0.00012


def test_mark_price_gives_at_most_one_funding_row_a_second():
    ex = get_exchange("bybit_linear")
    _tick(ex, T, "snapshot", **FULL)
    rows = [f for i in range(1, 101) for f in _tick(ex, T + 100 * i, markPrice=str(48000 + i))[0]]
    assert len(rows) == 10 and rows[-1]["mark_price"] == 48100 and rows[-1]["funding_rate"] == 0.0001
    assert _tick(ex, T + 20_000, lastPrice="1") == ([], [])      # nothing of ours changed


def test_symbols_and_reconnects_do_not_mix():
    ex = get_exchange("bybit_linear")
    _tick(ex, T, "snapshot", **FULL)
    assert _tick(ex, T + 5000, symbol="ETHUSDT", markPrice="3000") == ([], [])   # nothing known about ETH yet
    assert _tick(ex, T + 9000, "snapshot", markPrice="48001") == ([], [])        # old values are forgotten
    f, _ = _tick(ex, T + 9100, fundingRate="0.0003", nextFundingTime=str(T + 1))
    assert f[0]["mark_price"] == 48001


def test_open_interest_needs_a_new_figure():
    ex = get_exchange("bybit_linear")
    _tick(ex, T, "snapshot", **FULL)
    assert _tick(ex, T + 100, openInterestValue="3360000001")[1] == []           # only the price moved
    _, oi = _tick(ex, T + 200, openInterest="70001")
    # the value sent at T + 100 was for 70000.1 contracts: scaled to the new figure, not reused as is
    assert oi[0]["open_interest"] == 70001
    assert oi[0]["open_interest_value"] == pytest.approx(3360000001 * 70001 / 70000.1)
    assert _tick(ex, T + 300, openInterest="")[1] == []


def test_subscribed_depths():
    args = [a for m in get_exchange("bybit_linear").subscribe_messages(["BTCUSDT"]) for a in m["args"]]
    assert "orderbook.200.BTCUSDT" in args and not any("orderbook.50" in a for a in args)
    assert "orderbook.50.BTCUSDT" in get_exchange("bybit").subscribe_messages(["BTCUSDT"])[0]["args"]
    assert get_exchange("kraken").subscribe_messages(["BTC/USD"])[0]["params"]["depth"] == 100


@pytest.mark.parametrize("exchange,levels,depth", [("kraken", 25, 25), ("kraken", 24, 25), ("kraken", 100, 100),
                                                   ("bybit_linear", 50, 50), ("bybit_linear", 200, 200),
                                                   ("okx", 400, 400), ("coinbase", 30000, None)])
def test_depth_of_old_and_new_captures(exchange, levels, depth):
    assert captured_depth(exchange, levels) == depth
