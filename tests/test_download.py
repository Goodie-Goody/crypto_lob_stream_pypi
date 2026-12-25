"""download() and load(), against a fake copy of the dataset (no network)."""
import hashlib
import importlib
import shutil
import sys
import warnings
from pathlib import Path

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
    assert not list(root.glob(".download*"))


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


# ── Gemini on #63 ───────────────────────────────────────────────────────────

def test_clear_cache_never_empties_a_folder_it_did_not_fill(tmp_path, repo):
    mine = tmp_path / "work"
    (mine / "notes").mkdir(parents=True)
    (mine / "paper.tex").write_text("keep me")
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=mine)
    gone = dl.clear_cache(mine)
    assert [p.name for p in gone] == ["2026-12-01.parquet"]
    assert not (mine / "trades").exists()                         # emptied folders tidied away
    assert (mine / "paper.tex").read_text() == "keep me" and (mine / "notes").is_dir()
    with pytest.raises(ValueError, match="empty"):
        dl.clear_cache("")


def test_an_empty_environment_setting_means_the_default_folder(monkeypatch, tmp_path):
    monkeypatch.setenv("CRYPTO_LOB_STREAM_DATA", "")
    assert dl.default_dir().name == "crypto-lob-stream"
    monkeypatch.setenv("CRYPTO_LOB_STREAM_DATA", "~/lob_cache")
    assert dl.default_dir() == Path.home() / "lob_cache"           # read at the call, ~ expanded


@pytest.mark.parametrize("asset", ["../../../outside", "/tmp/outside", "BTC/../../x", "..", ""])
def test_asset_names_cannot_reach_outside_the_folder(tmp_path, repo, asset):
    with pytest.raises(ValueError):
        dl.download("kraken", asset, "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    with pytest.raises(ValueError):
        dl.load("trades", "kraken", asset, "2026-12-01", dest=tmp_path / "d")


def test_an_unknown_exchange_is_refused(tmp_path, repo):
    with pytest.raises(ValueError, match="unknown exchange"):
        dl.download("binace", "BTCUSDT", "2026-12-01", dest=tmp_path / "d")


def test_assets_may_be_written_either_way(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}], ex="okx", asset="BTC-USDT")
    t = dl.load("trades", "okx", "BTCUSDT", "2026-12-01", dest=tmp_path / "d")
    assert t.num_rows == 1


def test_connections_are_fetched_for_the_whole_exchange(tmp_path, repo):
    repo("2026-12-01", "connections", [{"timestamp_ms": 1}], asset="ALL")
    root = dl.download("binance", "BTCUSDT", "2026-12-01", tables=["connections"], dest=tmp_path / "d")
    assert (root / "connections" / "binance" / "ALL" / "2026-12-01.parquet").exists()


def test_datetimes_count_as_their_day(tmp_path, repo):
    from datetime import datetime
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    repo("2026-12-02", "trades", [{"timestamp_ms": 2}])
    t = dl.load("trades", "binance", "BTCUSDT", datetime(2026, 12, 1, 18), datetime(2026, 12, 2, 6),
                dest=tmp_path / "d")
    assert t.column("timestamp_ms").to_pylist() == [1, 2]


@pytest.mark.parametrize("text,why", [("", "empty"), ("<html>proxy</html>\n", "not a manifest"),
                                      ("path,bytes,rows,sha256\nv2/trades/binance/BTCUSDT/2026-12-01.parquet,1,1\n",
                                       "incomplete")])
def test_a_broken_manifest_is_an_error_not_a_missing_day(tmp_path, repo, text, why):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    (repo.src / "v2" / "manifests" / "2026-12-01.csv").write_text(text)
    with pytest.raises(ValueError, match=why):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")


def test_no_tables_and_a_single_table_name(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    with pytest.raises(ValueError, match="no tables"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=[], dest=tmp_path / "d")
    dl.download("binance", "BTCUSDT", "2026-12-01", tables="trades", dest=tmp_path / "d")
    assert (tmp_path / "d" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet").exists()


def test_a_failed_download_leaves_no_staging_behind(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    pq.write_table(pa.Table.from_pylist([{"timestamp_ms": 666}]),
                   repo.src / "v2" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet")
    with pytest.raises(ValueError, match="checksum"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert not list((tmp_path / "d").glob(".download*"))


def test_the_command_line_fails_when_nothing_was_saved(tmp_path, repo, monkeypatch):
    import sys

    from crypto_lob_stream import cli
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "download", "--exchange", "binance", "--asset", "BTCUSDT",
                                      "--start", "2099-01-01", "--out", str(tmp_path / "d")])
    with pytest.warns(UserWarning), pytest.raises(SystemExit, match="nothing published"):
        cli.main()


def test_the_real_fetch_asks_hugging_face_for_the_right_file(tmp_path, monkeypatch):
    import sys
    import types
    seen = {}

    def fake(repo_id, filename, repo_type, revision, local_dir):
        seen.update(repo_id=repo_id, filename=filename, repo_type=repo_type, revision=revision)
        p = Path(local_dir) / filename
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")
        return str(p)
    monkeypatch.setitem(sys.modules, "huggingface_hub", types.SimpleNamespace(hf_hub_download=fake))
    got = dl._fetch("Goooddy/crypto-lob-stream", "v2/x.csv", "abc123", tmp_path)
    assert got == tmp_path / "v2" / "x.csv"
    assert seen == {"repo_id": "Goooddy/crypto-lob-stream", "filename": "v2/x.csv", "repo_type": "dataset",
                    "revision": "abc123"}


def _no_hard_links(monkeypatch):
    def refuse(*a, **k):
        raise OSError("hard links not supported")
    monkeypatch.setattr(dl.os, "link", refuse)


def test_without_hard_links_the_file_still_arrives_whole(tmp_path, repo, monkeypatch):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    _no_hard_links(monkeypatch)
    root = dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    day = root / "trades" / "binance" / "BTCUSDT"
    assert pq.read_table(day / "2026-12-01.parquet").num_rows == 1
    assert [p.name for p in day.iterdir()] == ["2026-12-01.parquet"]      # no hidden copy left


def test_a_copy_that_fails_leaves_nothing_at_the_place(tmp_path, repo, monkeypatch):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    _no_hard_links(monkeypatch)

    def broken(fin, fout, *a, **k):
        fout.write(fin.read(10))
        raise OSError("disk full")
    monkeypatch.setattr(dl.shutil, "copyfileobj", broken)
    with pytest.raises(OSError, match="disk full"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    day = tmp_path / "d" / "trades" / "binance" / "BTCUSDT"
    assert list(day.iterdir()) == []                                        # no half file, no hidden copy


def test_without_hard_links_a_file_made_meanwhile_is_not_replaced(tmp_path, repo, monkeypatch):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    _no_hard_links(monkeypatch)
    mine = tmp_path / "d" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet"
    real = dl.shutil.copyfileobj

    def copy_then_someone_writes(fin, fout, *a, **k):
        real(fin, fout, *a, **k)
        pq.write_table(pa.Table.from_pylist([{"timestamp_ms": 42}]), mine)    # between the copy and the rename
    monkeypatch.setattr(dl.shutil, "copyfileobj", copy_then_someone_writes)
    real_exists = Path.exists
    # as if the file were made in the instant after any check: only the rename itself can see it
    monkeypatch.setattr(Path, "exists", lambda p: False if p == mine else real_exists(p))
    with pytest.raises(FileExistsError, match="appeared"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert pq.read_table(mine).column("timestamp_ms").to_pylist() == [42]
    assert [p.name for p in mine.parent.iterdir()] == [mine.name]


@pytest.mark.skipif(sys.platform == "win32", reason="Windows always has a rename that refuses to replace")
def test_with_no_safe_way_to_place_a_file_nothing_is_published(tmp_path, repo, monkeypatch):
    import ctypes
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    _no_hard_links(monkeypatch)
    monkeypatch.setattr(dl.os, "name", "posix")
    monkeypatch.setattr(ctypes, "CDLL", lambda *a, **k: object())         # no renameat2 / renamex_np
    with pytest.raises(OSError, match="overwrite=True"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert list((tmp_path / "d" / "trades" / "binance" / "BTCUSDT").iterdir()) == []


def test_clear_cache_keeps_your_own_files_inside_the_table_folders(tmp_path, repo):
    mine = tmp_path / "lob_data"
    own = mine / "trades" / "binance" / "BTCUSDT" / "2026-12-01-120000.parquet"   # a recorder flush file
    own.parent.mkdir(parents=True)
    own.write_bytes(b"my recording")
    compacted = mine / "depth" / "binance" / "BTCUSDT" / "2026-11-30.parquet"     # compacted, same name style
    compacted.parent.mkdir(parents=True)
    compacted.write_bytes(b"my compacted day")
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    root = dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=mine)
    got = root / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet"
    gone = dl.clear_cache(mine)
    assert gone == [got] and not got.exists()
    assert own.read_bytes() == b"my recording" and compacted.read_bytes() == b"my compacted day"
    assert dl.clear_cache(mine) == []                     # nothing left of its own


def test_clear_cache_leaves_a_download_that_is_still_running(tmp_path, repo, monkeypatch):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    repo("2026-12-02", "trades", [{"timestamp_ms": 2}])
    real = dl._fetch
    cleared = []

    def fetch(repo_id, path, revision, staging):
        if path.endswith(".parquet") and not cleared:
            cleared.extend(dl.clear_cache(tmp_path / "d"))   # someone clears mid-download
            cleared.append(None)
        return real(repo_id, path, revision, staging)

    monkeypatch.setattr(dl, "_fetch", fetch)
    t = dl.load("trades", "binance", "BTCUSDT", "2026-12-01", "2026-12-02", dest=tmp_path / "d")
    assert t.num_rows == 2
    assert cleared == [None]                                # the running staging was left alone


def test_clear_cache_removes_staging_left_by_a_killed_download(tmp_path):
    import os
    left = tmp_path / "d" / ".download-abc123" / "v2" / "trades"
    left.mkdir(parents=True)
    (left / "x.parquet").write_bytes(b"x")
    old = 1_000_000_000
    for p in [left / "x.parquet", left, left.parent, left.parent.parent]:
        os.utime(p, (old, old))
    assert dl.clear_cache(tmp_path / "d") == [tmp_path / "d" / ".download-abc123"]
    assert not (tmp_path / "d" / ".download-abc123").exists()


def test_a_time_with_a_zone_counts_as_its_utc_day(tmp_path, repo):
    from datetime import datetime, timedelta, timezone
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    repo("2026-12-02", "trades", [{"timestamp_ms": 2}])
    plus2 = timezone(timedelta(hours=2))
    t = dl.load("trades", "binance", "BTCUSDT", datetime(2026, 12, 2, 0, 30, tzinfo=plus2), dest=tmp_path / "d")
    assert t.column("timestamp_ms").to_pylist() == [1]       # 1 Dec 22:30 UTC


def test_exchange_names_in_capitals_find_the_data(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}], ex="okx", asset="BTC-USDT")
    t = dl.load("trades", "OKX", "BTCUSDT", "2026-12-01", dest=tmp_path / "d")
    assert t.num_rows == 1
    assert (tmp_path / "d" / "trades" / "okx" / "BTC-USDT" / "2026-12-01.parquet").exists()


@pytest.mark.parametrize("asset", [".", "BTC//USD", "BTC/./USD"])
def test_asset_names_with_empty_or_dot_parts_are_refused(tmp_path, repo, asset):
    with pytest.raises(ValueError, match="not an asset"):
        dl.download("kraken", asset, "2026-12-01", tables=["trades"], dest=tmp_path / "d")


def test_a_manifest_checksum_in_capitals_is_accepted(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    man = repo.src / "v2" / "manifests" / "2026-12-01.csv"
    head, row = man.read_text().splitlines()
    path, size, rows, sha = row.split(",")
    man.write_text(f"{head}\n{path},{size},{rows},{sha.upper()}\n")
    assert dl.load("trades", "binance", "BTCUSDT", "2026-12-01", dest=tmp_path / "d").num_rows == 1


@pytest.mark.parametrize("sha", ["z" * 64, "a" * 63])
def test_a_checksum_that_is_not_hex_is_a_broken_manifest(tmp_path, repo, sha):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    man = repo.src / "v2" / "manifests" / "2026-12-01.csv"
    head, row = man.read_text().splitlines()
    path, size, rows, _ = row.split(",")
    man.write_text(f"{head}\n{path},{size},{rows},{sha}\n")
    with pytest.raises(ValueError, match="incomplete"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")


def test_a_manifest_naming_one_file_twice_differently_is_broken(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    man = repo.src / "v2" / "manifests" / "2026-12-01.csv"
    head, row = man.read_text().splitlines()
    path, size, rows, _ = row.split(",")
    man.write_text(f"{head}\n{row}\n{path},{size},{rows},{'0' * 64}\n")
    with pytest.raises(ValueError, match="twice"):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")


def test_the_command_line_reports_drive_and_network_errors_plainly(tmp_path, repo, monkeypatch):
    from crypto_lob_stream import cli

    def fetch(repo_id, path, revision, staging):
        raise ConnectionError("network is down")

    monkeypatch.setattr(dl, "_fetch", fetch)
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "download", "--exchange", "binance", "--asset",
                                      "BTCUSDT", "--start", "2026-12-01", "--out", str(tmp_path / "d")])
    with pytest.raises(SystemExit, match="download: network is down"):
        cli.main()


# ── CodeRabbit on #65 ───────────────────────────────────────────────────────

def _day_file(root, asset="BTCUSDT", day="2026-12-01"):
    return root / "trades" / "binance" / asset / f"{day}.parquet"


def test_clear_cache_keeps_a_downloaded_file_you_replaced_with_your_own(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    root = dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    _day_file(root).write_bytes(b"my own recording now")
    assert dl.clear_cache(root) == []
    assert _day_file(root).read_bytes() == b"my own recording now"


def test_clear_cache_never_follows_a_link_out_of_the_folder(tmp_path, repo):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    root = dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    elsewhere = tmp_path / "recordings" / "trades"
    shutil.copytree(root / "trades", elsewhere)                 # the same file, in another tree
    shutil.rmtree(root / "trades")
    try:
        (root / "trades").symlink_to(elsewhere, target_is_directory=True)
    except OSError:
        pytest.skip("no symbolic links here")
    dl.clear_cache(root)
    assert _day_file(tmp_path / "recordings").exists()


def test_a_download_whose_record_cannot_be_written_places_nothing(tmp_path, repo, monkeypatch):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    real = dl._mark

    def broken(root, rel, sha):
        raise PermissionError("read-only")
    monkeypatch.setattr(dl, "_mark", broken)
    with pytest.raises(PermissionError):
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert not _day_file(tmp_path / "d").exists()
    monkeypatch.setattr(dl, "_mark", real)
    root = dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert dl.clear_cache(root) == [_day_file(root)]           # the retry is tracked


def test_clear_cache_leaves_a_running_download_however_long_it_is_quiet(tmp_path, repo, monkeypatch):
    import os
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    real, cleared = dl._sha, []

    def slow_hash(path):                                       # a long hash: staging looks old
        if ".download-" in str(path) and not cleared:
            staging = next(p for p in path.parents if p.name.startswith(".download-"))
            for p in [staging, *staging.rglob("*")]:
                os.utime(p, (1_000_000_000, 1_000_000_000))
            cleared.append(dl.clear_cache(tmp_path / "d"))
        return real(path)
    monkeypatch.setattr(dl, "_sha", slow_hash)
    root = dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    assert cleared == [[]] and _day_file(root).exists()


def test_clear_cache_says_so_when_it_cannot_remove_staging(tmp_path, monkeypatch):
    import os
    (tmp_path / "d" / ".download-abc123").mkdir(parents=True)
    os.utime(tmp_path / "d" / ".download-abc123", (1_000_000_000, 1_000_000_000))     # left long ago

    def refuse(path, *a, **k):
        raise PermissionError("not allowed")
    monkeypatch.setattr(dl.shutil, "rmtree", refuse)
    with pytest.raises(PermissionError):
        dl.clear_cache(tmp_path / "d")


def _in_thread(fn, *a, **k):
    """Run fn in a thread; returns (thread, box) where box holds its result or error."""
    import threading
    box = {}

    def run():
        try:
            box["result"] = fn(*a, **k)
        except BaseException as e:                              # noqa: BLE001 - reported by the test
            box["error"] = e
    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t, box


def _untracked(root):
    """Downloaded-looking files with no mark: what clear_cache() could never find."""
    marks = root / ".lob-downloads"
    return [p for p in (root / "trades").rglob("*.parquet")
            if not (marks / (p.relative_to(root).as_posix() + ".sha256")).exists()]


def test_a_download_during_clear_cache_stays_tracked(tmp_path, repo, monkeypatch):
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    repo("2026-12-01", "trades", [{"timestamp_ms": 2}], asset="ETHUSDT")
    root = dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    real, workers = dl._sha, []

    def sha_while_another_download_starts(path):
        if not workers:
            workers.append(_in_thread(dl.download, "binance", "ETHUSDT", "2026-12-01", tables=["trades"], dest=root))
        return real(path)
    monkeypatch.setattr(dl, "_sha", sha_while_another_download_starts)
    assert dl.clear_cache(root) == [_day_file(root)]
    (t, box), = workers
    t.join(10)
    assert "error" not in box and _untracked(root) == []
    monkeypatch.setattr(dl, "_sha", real)
    assert dl.clear_cache(root) == [_day_file(root, "ETHUSDT")]


@pytest.mark.parametrize("overwrite", [False, True])
def test_clear_cache_waits_for_a_download_paused_after_marking(tmp_path, repo, monkeypatch, overwrite):
    import threading
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    root = tmp_path / "d"
    if overwrite:                                               # an older file is there, and tracked
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=root)
        pq.write_table(pa.Table.from_pylist([{"timestamp_ms": 9}]),
                       repo.src / "v2" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet")
        man = repo.src / "v2" / "manifests" / "2026-12-01.csv"
        f = repo.src / "v2" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet"
        man.write_text("path,bytes,rows,sha256\n"
                       f"v2/trades/binance/BTCUSDT/2026-12-01.parquet,{f.stat().st_size},1,"
                       f"{hashlib.sha256(f.read_bytes()).hexdigest()}\n")
    marked, go = threading.Event(), threading.Event()
    real_replace, real_place = dl.os.replace, dl._place_new

    def paused(fn):
        def wrapper(*a, **k):
            if ".download-" in str(a[0]):
                marked.set()
                go.wait(10)
            return fn(*a, **k)
        return wrapper
    monkeypatch.setattr(dl.os, "replace", paused(real_replace))
    monkeypatch.setattr(dl, "_place_new", paused(real_place))
    worker, wbox = _in_thread(dl.download, "binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=root,
                              overwrite=overwrite)
    assert marked.wait(10)                                      # marked, not yet placed
    cleaner, cbox = _in_thread(dl.clear_cache, root)
    cleaner.join(0.5)
    go.set()
    worker.join(10)
    cleaner.join(10)
    assert "error" not in wbox and "error" not in cbox
    assert _untracked(root) == []                               # whatever the order, never an untracked file


def test_clear_cache_never_removes_staging_before_its_download_locks_it(tmp_path, repo, monkeypatch):
    import os
    import threading
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    root = tmp_path / "d"
    root.mkdir()
    made, go = threading.Event(), threading.Event()
    real_mkdtemp = dl.tempfile.mkdtemp

    def mkdtemp_then_pause(*a, **k):                            # staging made, lock not yet taken
        d = real_mkdtemp(*a, **k)
        os.utime(d, (1_000_000_000, 1_000_000_000))            # as if the pause lasted for hours
        made.set()
        go.wait(10)
        return d
    monkeypatch.setattr(dl.tempfile, "mkdtemp", mkdtemp_then_pause)
    cleaned, real_fetch = threading.Event(), dl._fetch

    def fetch_after_cleanup(repo_id, path, *a):                 # outside the folder lock, with staging locked:
        if path.endswith(".parquet"):                           # cleanup finishes before the file is placed,
            assert cleaned.wait(10)                             # so it can only have seen the staging
        return real_fetch(repo_id, path, *a)
    monkeypatch.setattr(dl, "_fetch", fetch_after_cleanup)
    worker, wbox = _in_thread(dl.download, "binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=root)
    assert made.wait(10)
    cleaner, cbox = _in_thread(dl.clear_cache, root)
    cleaner.join(0.5)
    assert cleaner.is_alive()                                   # waiting for the folder lock
    go.set()
    cleaner.join(10)
    assert not cleaner.is_alive()                               # finished before the download goes on
    cleaned.set()
    worker.join(10)
    assert not worker.is_alive()
    assert "error" not in wbox, wbox.get("error")
    assert "error" not in cbox and _day_file(root).exists()



def test_staging_that_disappears_during_clear_cache_is_not_an_error(tmp_path, monkeypatch):
    """A download finishing removes its staging while cleanup looks at it: gone is fine."""
    import os
    staging = tmp_path / "d" / ".download-abc123"
    staging.mkdir(parents=True)
    os.utime(staging, (1_000_000_000, 1_000_000_000))
    real = dl._running

    def finished_meanwhile(p):
        shutil.rmtree(p)                                        # the download cleaned up just now
        return real(p)
    monkeypatch.setattr(dl, "_running", finished_meanwhile)
    assert dl.clear_cache(tmp_path / "d") == []                 # nothing it removed, and no error


def test_if_the_last_folder_lock_fails_the_download_error_comes_through(tmp_path, repo, monkeypatch):
    """Removing staging at the end needs the folder lock; if that times out, the staging
    lock is still let go and the download's own error is the one raised."""
    from contextlib import contextmanager
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    pq.write_table(pa.Table.from_pylist([{"timestamp_ms": 666}]),
                   repo.src / "v2" / "trades" / "binance" / "BTCUSDT" / "2026-12-01.parquet")
    real, calls = dl._folder_lock, []

    @contextmanager
    def times_out_at_the_end(root, *a, **k):
        calls.append(root)
        if len(calls) == 2:                                     # 1: making staging, 2: removing it
            raise TimeoutError("folder locked by a long clear_cache()")
        with real(root, *a, **k):
            yield
    monkeypatch.setattr(dl, "_folder_lock", times_out_at_the_end)
    with pytest.raises(ValueError, match="checksum"):          # the download's error, not the timeout
        dl.download("binance", "BTCUSDT", "2026-12-01", tables=["trades"], dest=tmp_path / "d")
    left = list((tmp_path / "d").glob(".download-*"))
    assert left and not any(dl._running(p) for p in left)      # left for cleanup, and not held
    monkeypatch.setattr(dl, "_folder_lock", real)
    assert dl.clear_cache(tmp_path / "d") == left


def test_the_command_line_says_which_files_were_already_there(tmp_path, repo, monkeypatch, capsys):
    import sys

    from crypto_lob_stream import cli
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    argv = ["crypto-lob-stream", "download", "--exchange", "binance", "--asset", "BTCUSDT",
            "--start", "2026-12-01", "--tables", "trades", "--out", str(tmp_path / "d")]
    monkeypatch.setattr(sys, "argv", argv)
    cli.main()
    assert "1 downloaded" in capsys.readouterr().out
    cli.main()
    out = capsys.readouterr().out
    assert "1 already there" in out and "0 downloaded" in out


def test_a_table_asked_for_twice_is_downloaded_and_counted_once(tmp_path, repo, monkeypatch, capsys):
    import sys

    from crypto_lob_stream import cli
    repo("2026-12-01", "trades", [{"timestamp_ms": 1}])
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "download", "--exchange", "binance", "--asset", "BTCUSDT",
                                      "--start", "2026-12-01", "--tables", "trades,trades", "--out", str(tmp_path / "d")])
    cli.main()
    out = capsys.readouterr().out
    assert "1 files checked" in out and "1 downloaded, 0 already there" in out
