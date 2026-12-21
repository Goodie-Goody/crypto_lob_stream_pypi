"""Google Cloud output (deprecated, removed in 1.0) must still never lose, mangle or duplicate rows."""
import sys
import types

import pyarrow.parquet as pq
import pytest

from crypto_lob_stream import writers
from crypto_lob_stream.schemas import TRADE_SCHEMA

ROW = {"timestamp_ms": 1, "exchange_ts": 1, "exchange": "okx_swap", "asset": "BTC-USDT-SWAP",
       "trade_id": 1, "price": 1.0, "quantity": 1.0, "buyer_maker": True}


class FakeBucket:
    def __init__(self, store, fail):
        self.store, self.fail = store, fail

    def blob(self, path):
        bucket = self

        class Blob:
            def upload_from_filename(self, local, if_generation_match=None):
                if bucket.fail:
                    raise ConnectionError("network down")
                if if_generation_match == 0 and path in bucket.store:
                    err = Exception("412 conditionNotMet")
                    err.code = 412
                    raise err
                bucket.store[path] = pq.read_table(local).num_rows
        return Blob()


@pytest.fixture
def gcs(monkeypatch):
    state = {"store": {}, "fail": False}
    mod = types.ModuleType("google.cloud.storage")
    mod.Client = lambda: types.SimpleNamespace(bucket=lambda name: FakeBucket(state["store"], state["fail"]))
    google, cloud = types.ModuleType("google"), types.ModuleType("google.cloud")
    google.cloud, cloud.storage = cloud, mod
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.cloud", cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", mod)
    monkeypatch.setattr(writers.time, "sleep", lambda s: None)
    return state


@pytest.mark.parametrize("prefix,exchange,asset", [
    ("open_interest", "binance_futures", "BTCUSDT"),
    ("trades", "okx_swap", "BTC-USDT-SWAP"),
    ("trades", "kraken", "BTC/USD"),
])
def test_an_outage_saves_once_and_uploads_to_the_right_path(gcs, tmp_path, prefix, exchange, asset):
    gcs["fail"] = True
    assert writers.write_gcs([ROW], TRADE_SCHEMA, "b", prefix, exchange, asset, "2026-12-21-000000",
                             fallback_dir=str(tmp_path)) is True      # safe on disk: don't keep it in memory too
    gcs["fail"] = False
    writers.retry_gcs_fallbacks(str(tmp_path), "b")
    assert gcs["store"] == {f"{prefix}/{exchange}/{asset}/2026-12-21-000000.parquet": 1}
    assert not list(tmp_path.rglob("*.parquet"))


def test_old_flat_fallback_names_still_upload(gcs, tmp_path):
    gcs["fail"] = True
    writers.write_gcs([ROW], TRADE_SCHEMA, "b", "open_interest", "binance_futures", "BTCUSDT", "2026-12-21-000000",
                      fallback_dir=str(tmp_path / "x"))
    (next((tmp_path / "x").rglob("*.parquet"))).rename(
        tmp_path / "open_interest_binance_futures_BTCUSDT_2026-12-21-000000.parquet")
    gcs["fail"] = False
    writers.retry_gcs_fallbacks(str(tmp_path), "b")
    assert "open_interest/binance_futures/BTCUSDT/2026-12-21-000000.parquet" in gcs["store"]


def test_taken_names_get_the_next_free_dup(gcs):
    for _ in range(3):
        assert writers.write_gcs([ROW], TRADE_SCHEMA, "b", "trades", "okx", "BTC-USDT", "2026-12-21-000000")
    assert sorted(gcs["store"]) == [
        "trades/okx/BTC-USDT/2026-12-21-000000.parquet",
        "trades/okx/BTC-USDT/2026-12-21-000000_dup1.parquet",
        "trades/okx/BTC-USDT/2026-12-21-000000_dup2.parquet",
    ]


def test_no_temp_file_is_left_behind(gcs, tmp_path, monkeypatch):
    monkeypatch.setattr(writers.tempfile, "tempdir", str(tmp_path))
    # a row the schema can't hold: the serialisation-failure path
    assert writers.write_gcs([{**ROW, "trade_id": 2 ** 64}], TRADE_SCHEMA, "b", "trades", "okx", "BTC-USDT", "t",
                             fallback_dir=str(tmp_path / "fb")) is True
    writers.write_gcs([ROW], TRADE_SCHEMA, "b", "trades", "okx", "BTC-USDT", "t")
    assert not list(tmp_path.glob("*.parquet"))


def test_an_error_mentioning_412_is_not_a_name_clash(gcs, monkeypatch):
    calls = []

    class Flaky(FakeBucket):
        def blob(self, path):
            calls.append(path)

            class B:
                def upload_from_filename(self, local, if_generation_match=None):
                    raise ConnectionError("Connection reset on local port 41200")
            return B()

    monkeypatch.setattr(sys.modules["google.cloud.storage"], "Client",
                        lambda: types.SimpleNamespace(bucket=lambda n: Flaky({}, False)))
    assert writers.write_gcs([ROW], TRADE_SCHEMA, "b", "trades", "okx", "BTC-USDT", "t") is False
    assert len(calls) == writers.MAX_RETRY_ATTEMPTS                    # retried, not looped through _dupN


def test_fallbacks_in_the_same_second_are_both_kept(gcs, tmp_path):
    gcs["fail"] = True
    for _ in range(2):
        writers.write_gcs([ROW], TRADE_SCHEMA, "b", "trades", "okx", "BTC-USDT", "t", fallback_dir=str(tmp_path))
    assert len(list(tmp_path.rglob("*.parquet"))) == 2


def test_old_kraken_flat_fallbacks_still_upload(gcs, tmp_path):
    gcs["fail"] = True
    writers.write_gcs([ROW], TRADE_SCHEMA, "b", "trades", "kraken", "BTC/USD", "2026-12-21-000000",
                      fallback_dir=str(tmp_path / "x"))
    old = tmp_path / "trades_kraken_BTC" / "USD_2026-12-21-000000.parquet"     # how 0.14.0 saved it
    old.parent.mkdir()
    next((tmp_path / "x").rglob("*.parquet")).rename(old)
    gcs["fail"] = False
    writers.retry_gcs_fallbacks(str(tmp_path), "b")
    assert "trades/kraken/BTC/USD/2026-12-21-000000.parquet" in gcs["store"]


def test_startup_retries_do_not_wait(gcs, tmp_path, monkeypatch):
    gcs["fail"] = True
    for i in range(3):
        writers.write_gcs([ROW], TRADE_SCHEMA, "b", "trades", "okx", "BTC-USDT", f"t{i}", fallback_dir=str(tmp_path))
    saved = sorted(str(p) for p in tmp_path.rglob("*.parquet"))
    assert len(saved) == 3                          # all three outage writes were kept as fallbacks
    sent, slept = [], []

    class Down:                                     # GCS still down: record which local file each try sent
        def bucket(self, name):
            return self

        def blob(self, path):
            class B:
                def upload_from_filename(self, local, if_generation_match=None):
                    sent.append(str(local))
                    raise ConnectionError("network down")
            return B()

    monkeypatch.setattr(sys.modules["google.cloud.storage"], "Client", Down)
    monkeypatch.setattr(writers.time, "sleep", slept.append)
    writers.retry_gcs_fallbacks(str(tmp_path), "b")                  # try each once, move on, no waiting
    assert slept == []
    assert sorted(sent) == saved                                      # every file sent, each exactly once
    assert sorted(str(p) for p in tmp_path.rglob("*.parquet")) == saved
