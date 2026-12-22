"""download() and load(), against a fake copy of the dataset (no network)."""
import hashlib
import importlib
import shutil
import warnings

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

dl = importlib.import_module("crypto_lob_stream.download")


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A folder laid out like the dataset, served in place of Hugging Face."""
    src = tmp_path / "hub"
    calls = []

    def put(day, table, rows, ex="binance", asset="BTCUSDT"):
        p = src / "v2" / table / ex / asset / f"{day}.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), p)
        man = src / "v2" / "manifests" / f"{day}.csv"
        man.parent.mkdir(parents=True, exist_ok=True)
        lines = man.read_text().splitlines() if man.exists() else ["path,bytes,rows,sha256"]
        rel = p.relative_to(src).as_posix()
        lines.append(f"{rel},{p.stat().st_size},{len(rows)},{hashlib.sha256(p.read_bytes()).hexdigest()}")
        man.write_text("\n".join(lines) + "\n")

    def fetch(repo_id, path, revision, staging):
        calls.append(path)
        f = src / path
        if not f.exists():
            raise type("EntryNotFoundError", (Exception,), {})(path)
        out = staging / path
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(f, out)
        return out

    monkeypatch.setattr(dl, "_fetch", fetch)
    put.src, put.calls = src, calls
    return put


def test_download_lays_files_out_like_the_recorder(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1, "price": 1.0}])
    repo("2026-12-02", "trades", [{"timestamp_ms": 2, "price": 2.0}])
    root = dl.download("binance", "BTCUSDT", "2026-12-01", "2026-12-02", tables=["trades"], dest=tmp_path / "d")
    assert sorted(p.name for p in (root / "trades" / "binance" / "BTCUSDT").iterdir()) == \
        ["2026-12-01.parquet", "2026-12-02.parquet"]
    assert not (root / ".download").exists()


def test_a_file_already_there_is_not_downloaded_again(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    repo.calls.clear()
    dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert repo.calls == ["v2/manifests/2026-12-01.csv"]


def test_a_file_that_does_not_match_its_checksum_is_refused(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    pq.write_table(pa.Table.from_pylist([{"timestamp_ms": 666}]),
                   repo.src / "v2" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet")
    with pytest.raises(ValueError, match="checksum"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert not (tmp_path / "d" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet").exists()


def test_missing_days_and_tables_are_named_not_fatal(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        dl.download("binance", "BTCUSDT", "2026-12-01", "2026-12-02", tables=["trades", "depth"], dest=tmp_path / "d")
    text = " ".join(str(x.message) for x in w)
    assert "2026-12-02" in text and "depth/binance/BTCUSDT/2026-12-01.parquet" in text


def test_load_joins_the_days_and_fills_new_columns(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1, "price": 1.0}])
    repo("2026-12-02", "trades", [{"timestamp_ms": 2, "price": 2.0, "exchange_ts": 3}])
    t = dl.load("trades", "binance", "BTCUSDT", "2026-12-01", "2026-12-02", dest=tmp_path / "d")
    assert t.column("price").to_pylist() == [1.0, 2.0]
    assert t.column("exchange_ts").to_pylist() == [None, 3]


def test_unknown_tables_and_backwards_dates_are_refused(tmp_path, repo):
    with pytest.raises(ValueError, match="unknown table"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["book"], dest=tmp_path)
    with pytest.raises(ValueError, match="before start"):
        dl.download("binance", "BTCUSDT", "2026-12-02", "2026-12-01", dest=tmp_path)


def test_the_command_line_downloads(tmp_path, repo, monkeypatch):
    import sys

    from crypto_lob_stream import cli
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}], ex="kraken", asset="BTC/USD")
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "download", "--exchange", "kraken", "--asset", "BTC/USD",
                                      "--start", "2026-12-01", "--tables", "trades", "--out", str(tmp_path / "d")])
    cli.main()
    assert (tmp_path / "d" / "trades" / "kraken" / "BTC" / "USD" / "2026-12-01.parquet").exists()


# ── CodeRabbit on #63 ───────────────────────────────────────────────────────

def test_two_downloads_into_one_folder_do_not_delete_each_others_files(tmp_path, repo, monkeypatch):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    repo("2026-12-01", "trades", [{"timestamp_ms": 2}], asset="ETHUSDT")
    real, inner = dl._fetch, []

    def fetch(repo_id, path, revision, staging):
        got = real(repo_id, path, revision, staging)
        if "BTCUSDT" in path and not inner:              # another download finishes meanwhile
            inner.append(dl.download("binance", "ETHUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d"))
        return got
    monkeypatch.setattr(dl, "_fetch", fetch)
    dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    for a in ("BTCUSDT", "ETHUSDT"):
        assert (tmp_path / "d" / "trades" / "binance" / a / "2026-12-01.parquet").exists()
    assert not list((tmp_path / "d").glob(".download*"))


def test_a_different_file_already_there_is_never_replaced_silently(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    mine = tmp_path / "d" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet"
    mine.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([{"timestamp_ms": 42}]), mine)            # my own recording
    with pytest.raises(FileExistsError, match="overwrite"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert pq.read_table(mine).column("timestamp_ms").to_pylist() == [42]
    dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d", overwrite=True)
    assert pq.read_table(mine).column("timestamp_ms").to_pylist() == [1]


def test_load_reads_only_files_checked_against_the_manifest(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    other = tmp_path / "d" / "trades" / "binance" / "BTCUSDT" / "2026-12-02.parquet"     # not published
    other.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([{"timestamp_ms": 2}]), other)
    with pytest.warns(UserWarning, match="2026-12-02"):
        t = dl.load("trades", "binance", "BTCUSDT", "2026-12-01", "2026-12-02", dest=tmp_path / "d")
    assert t.column("timestamp_ms").to_pylist() == [1]


def test_a_file_that_appears_during_the_download_is_not_replaced(tmp_path, repo, monkeypatch):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    mine = tmp_path / "d" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet"
    real = dl._fetch

    def fetch(repo_id, path, revision, staging):
        got = real(repo_id, path, revision, staging)
        if path.endswith(".parquet"):                     # compaction writes the day meanwhile
            mine.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pylist([{"timestamp_ms": 42}]), mine)
        return got
    monkeypatch.setattr(dl, "_fetch", fetch)
    with pytest.raises(FileExistsError, match="appeared"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert pq.read_table(mine).column("timestamp_ms").to_pylist() == [42]
    assert not list((tmp_path / "d").glob(".download*"))
