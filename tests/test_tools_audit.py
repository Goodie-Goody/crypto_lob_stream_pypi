"""Fixes from Gemini's audit of compaction, manifest, export, cli and audit."""
import sys
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from crypto_lob_stream import cli
from crypto_lob_stream.compaction import compact, compact_tree
from crypto_lob_stream.export import _files_for, _index
from crypto_lob_stream.manifest import build_manifest, summarize_by_day


def _put(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


def test_compacting_again_adds_to_the_month_instead_of_replacing_it(tmp_path):
    src, dest = tmp_path / "src", tmp_path / "dest"
    _put(src / "2026-06-01-000500.parquet", [{"x": 1}, {"x": 2}])
    compact(str(src), str(dest), granularity="month", delete_source=True)
    _put(src / "2026-06-16-000500.parquet", [{"x": 3}])
    assert compact(str(src), str(dest), granularity="month", delete_source=True) == {"2026-06": 3}
    assert pq.read_table(dest / "2026-06.parquet").column("x").to_pylist() == [1, 2, 3]
    assert not list(dest.glob(".*tmp"))


def test_files_with_a_column_added_later_still_merge(tmp_path):
    src = tmp_path / "src"
    _put(src / "2026-06-01-000500.parquet", [{"x": 1}])
    _put(src / "2026-06-01-001000.parquet", [{"x": 2, "exchange_ts": 5}])
    compact(str(src), str(tmp_path / "dest"), granularity="day")
    t = pq.read_table(tmp_path / "dest" / "2026-06-01.parquet")
    assert t.column("exchange_ts").to_pylist() == [None, 5]


def test_daily_files_can_be_compacted_into_months(tmp_path):
    src = tmp_path / "src"
    _put(src / "2026-06-01.parquet", [{"x": 1}])
    _put(src / "2026-06-02.parquet", [{"x": 2}])
    assert compact(str(src), str(tmp_path / "dest"), granularity="month") == {"2026-06": 2}
    _put(src / "2026-07.parquet", [{"x": 3}])                      # a month can't go into days: skipped
    assert compact(str(src), str(tmp_path / "days"), granularity="day") == {"2026-06-01": 1, "2026-06-02": 1}


def test_compact_tree_finds_kraken_folders(tmp_path):
    _put(tmp_path / "raw" / "depth" / "kraken" / "BTC" / "USD" / "2026-12-20-000500.parquet", [{"x": 1}])
    _put(tmp_path / "raw" / "trades" / "binance" / "BTCUSDT" / "2026-12-20-000500.parquet", [{"x": 1}])
    out = compact_tree(str(tmp_path / "raw"), str(tmp_path / "out"), granularity="day")
    assert set(out) == {"depth/kraken/BTC/USD", "trades/binance/BTCUSDT"}


def test_manifest_keeps_kraken_pairs_apart(tmp_path):
    for quote in ("USD", "EUR"):
        _put(tmp_path / "trades" / "kraken" / "BTC" / quote / "2026-12-20-000500.parquet",
             [{"timestamp_ms": 1_766_188_800_000}])
    rows = build_manifest(str(tmp_path))
    assert sorted(r["asset"] for r in rows) == ["BTC/EUR", "BTC/USD"]
    assert len(summarize_by_day(rows)) == 2


def test_manifest_of_a_missing_folder_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        build_manifest(str(tmp_path / "typo"))


def test_export_finds_the_hours_last_rows_when_saving_is_infrequent(tmp_path):
    _put(tmp_path / "2026-12-20-152500.parquet", [{"timestamp_ms": 1}])      # 30-minute flushes
    files = _files_for(_index(tmp_path), datetime(2026, 12, 20, 14, tzinfo=timezone.utc), 1)
    assert [p.name for p in files] == ["2026-12-20-152500.parquet"]


class _Parsed(Exception):
    pass


def test_stream_flags_before_the_subcommand_are_kept(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "--verify-checksums", "--output-dir", "/custom",
                                      "stream", "--assets", "BTC/USD", "--exchange", "kraken"])
    real = cli.argparse.ArgumentParser.parse_args

    def parse_then_stop(self, *a, **k):          # stop before anything starts recording
        raise _Parsed(real(self, *a, **k))

    monkeypatch.setattr(cli.argparse.ArgumentParser, "parse_args", parse_then_stop)
    with pytest.raises(_Parsed) as got:
        cli.main()
    ns = got.value.args[0]
    assert ns.verify_checksums is True and ns.output_dir == "/custom" and ns.assets == "BTC/USD"
