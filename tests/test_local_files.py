"""Local files: complete or absent, and never overwritten."""
import errno
import os
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from crypto_lob_stream import writers

SCHEMA = pa.schema([("x", pa.int64())])


def write(folder, x):
    return writers.write_local([{"x": x}], SCHEMA, folder, "trades", "okx", "BTC-USDT", "2026-12-20-120000")


def files(folder):
    return sorted(p.name for p in folder.rglob("*") if p.is_file())


def test_the_name_appears_only_when_the_file_is_complete(tmp_path, monkeypatch):
    seen, real = [], pq.write_table

    def spy(table, path, **kw):
        real(table, path, **kw)
        seen.extend(tmp_path.rglob("*.parquet"))

    monkeypatch.setattr(writers.pq, "write_table", spy)
    assert write(tmp_path, 1)
    assert seen == [] and files(tmp_path) == ["2026-12-20-120000.parquet"]


def test_a_failed_write_leaves_nothing(tmp_path, monkeypatch):
    def fail(table, path, **kw):
        open(path, "wb").write(b"PAR1 half")
        raise OSError(errno.ENOSPC, "disk full")

    monkeypatch.setattr(writers.pq, "write_table", fail)
    assert write(tmp_path, 1) is False
    assert files(tmp_path) == []


@pytest.fixture(params=["hard links", "no hard links"])
def disk(request, monkeypatch):
    """Some disks (exFAT, some network and shared folders) have no hard links."""
    if request.param == "no hard links":
        def refuse(a, b):
            raise OSError(errno.EPERM, "not supported")
        monkeypatch.setattr(os, "link", refuse)


def test_the_same_name_twice_keeps_both(tmp_path, disk):
    assert write(tmp_path, 1) and write(tmp_path, 2) and write(tmp_path, 3)
    assert files(tmp_path) == ["2026-12-20-120000.parquet", "2026-12-20-120000_dup1.parquet", "2026-12-20-120000_dup2.parquet"]
    assert sorted(pq.read_table(p)["x"][0].as_py() for p in tmp_path.rglob("*.parquet")) == [1, 2, 3]


def test_many_writers_at_the_same_moment(tmp_path, disk):
    with ThreadPoolExecutor(16) as pool:
        assert all(pool.map(lambda x: write(tmp_path, x), range(64)))
    assert sorted(pq.read_table(p)["x"][0].as_py() for p in tmp_path.rglob("*.parquet")) == list(range(64))
    assert len(files(tmp_path)) == 64                  # nothing else left behind


def test_a_lock_still_being_deleted_is_waited_for_not_a_failed_write(tmp_path, monkeypatch):
    """Windows says 'permission denied', not 'exists', while another writer's lock file
    is still being deleted. That is a busy name, not a failed write or a collision."""
    def refuse(a, b):
        raise OSError(errno.EPERM, "not supported")
    monkeypatch.setattr(os, "link", refuse)
    real_open, refused = os.open, []

    def open_busy_once(path, flags, *a):
        if str(path).endswith(".lock") and not refused:
            refused.append(path)
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        return real_open(path, flags, *a)
    monkeypatch.setattr(os, "open", open_busy_once)
    assert write(tmp_path, 1)
    assert refused and files(tmp_path) == ["2026-12-20-120000.parquet"]   # its own name, no _dup
