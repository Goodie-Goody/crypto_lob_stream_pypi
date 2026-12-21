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


def test_a_check_run_then_a_deleting_run_does_not_duplicate(tmp_path):
    src, dest = tmp_path / "src", tmp_path / "dest"
    _put(src / "2026-06-01-000500.parquet", [{"x": 1}, {"x": 2}])
    compact(str(src), str(dest), granularity="day")                       # look first...
    compact(str(src), str(dest), granularity="day", delete_source=True)   # ...then for real
    compact(str(src), str(dest), granularity="day")                       # and once more, for luck
    assert pq.read_table(dest / "2026-06-01.parquet").column("x").to_pylist() == [1, 2]
    assert not list(src.glob("*.parquet"))


def test_the_same_folder_by_another_name_is_refused(tmp_path, monkeypatch):
    d = tmp_path / "same"
    _put(d / "2026-06-01-000500.parquet", [{"x": 1}])
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValueError):
        compact("same", str(d), granularity="month", delete_source=True)
    assert len(list(d.glob("*.parquet"))) == 1


def test_compacted_files_are_read_a_row_group_at_a_time(tmp_path, monkeypatch):
    src, dest = tmp_path / "src", tmp_path / "dest"
    _put(src / "2026-06-01-000500.parquet", [{"x": 1}])
    compact(str(src), str(dest), granularity="month", delete_source=True)
    _put(src / "2026-06-16-000500.parquet", [{"x": 2}])
    monkeypatch.setattr(pq, "read_table", lambda *a, **k: (_ for _ in ()).throw(AssertionError("whole file read")))
    compact(str(src), str(dest), granularity="month", delete_source=True)
    monkeypatch.undo()
    assert pq.read_table(dest / "2026-06.parquet").column("x").to_pylist() == [1, 2]


def test_a_non_nullable_column_added_later_still_merges(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    pq.write_table(pa.table({"x": [1]}), src / "2026-06-01-000500.parquet")
    strict = pa.schema([pa.field("x", pa.int64()), pa.field("y", pa.int64(), nullable=False)])
    pq.write_table(pa.table({"x": [2], "y": [99]}, schema=strict), src / "2026-06-01-001000.parquet")
    compact(str(src), str(tmp_path / "dest"), granularity="day")
    assert pq.read_table(tmp_path / "dest" / "2026-06-01.parquet").column("y").to_pylist() == [None, 99]


def test_export_keeps_dup_files_saved_with_the_hours_last_file(tmp_path):
    _put(tmp_path / "2026-12-20-152500.parquet", [{"timestamp_ms": 1}])
    _put(tmp_path / "2026-12-20-152500_dup1.parquet", [{"timestamp_ms": 2}])
    files = _files_for(_index(tmp_path), datetime(2026, 12, 20, 14, tzinfo=timezone.utc), 1)
    assert sorted(p.name for p in files) == ["2026-12-20-152500.parquet", "2026-12-20-152500_dup1.parquet"]


def test_binance_futures_snapshot_order_holds_when_our_clock_runs_ahead(tmp_path):
    from crypto_lob_stream.export import run_export
    from crypto_lob_stream.schemas import DEPTH_SCHEMA, SNAPSHOT_SCHEMA
    ms = lambda h, m, s: int(datetime(2025, 7, 1, h, m, s, tzinfo=timezone.utc).timestamp() * 1000)  # noqa: E731
    cap = tmp_path / "cap"
    base = {"exchange": "binance_futures", "asset": "BTCUSDT", "side": "bid", "price": 100.0, "quantity": 1.0}
    snaps = [{**base, "timestamp_ms": ms(14, 0, 1), "last_update_id": 50},
             {**base, "timestamp_ms": ms(14, 15, 1), "last_update_id": 100}]       # REST resync just after :15
    depth = [{**base, "timestamp_ms": ms(14, 0, 2), "exchange_ts": ms(14, 0, 2), "first_update_id": 50,
              "last_update_id": 51},
             # received at 14:14:58 by our clock, which runs 16 s ahead of Binance's
             {**base, "timestamp_ms": ms(14, 14, 58), "exchange_ts": ms(14, 14, 42), "first_update_id": 104,
              "last_update_id": 105},
             {**base, "timestamp_ms": ms(14, 15, 2), "exchange_ts": ms(14, 14, 46), "first_update_id": 105,
              "last_update_id": 106}]
    for table, rows, schema in (("snapshots", snaps, SNAPSHOT_SCHEMA), ("depth", depth, DEPTH_SCHEMA)):
        p = cap / table / "binance_futures" / "BTCUSDT" / "2025-07-01.parquet"
        p.parent.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), p)
    run_export(cap, tmp_path / "x", ["binance_futures.BTCUSDT"], datetime(2025, 7, 1).date(), datetime(2025, 7, 1).date())
    out = pq.read_table(next((tmp_path / "x").rglob("orderbook/**/14.parquet"))).to_pylist()
    ids = [r["final_update_id"] for r in out]
    assert ids == sorted(ids), ids                     # the snapshot (100) before the update (105)


def test_a_file_rewritten_under_the_same_name_is_added(tmp_path):
    raw, daily, monthly = tmp_path / "raw", tmp_path / "daily", tmp_path / "monthly"
    _put(raw / "2026-06-01-000500.parquet", [{"x": 1}, {"x": 2}])
    compact(str(raw), str(daily), granularity="day", delete_source=True)
    compact(str(daily), str(monthly), granularity="month", delete_source=True)
    _put(raw / "2026-06-01-180500.parquet", [{"x": 3}, {"x": 4}])        # the evening's files
    compact(str(raw), str(daily), granularity="day", delete_source=True)  # a new 2026-06-01.parquet
    compact(str(daily), str(monthly), granularity="month", delete_source=True)
    assert pq.read_table(monthly / "2026-06.parquet").column("x").to_pylist() == [1, 2, 3, 4]


def test_another_folders_file_of_the_same_name_is_added(tmp_path):
    for i, d in enumerate(("s1", "s2"), 1):
        _put(tmp_path / d / "2026-06-01-000500.parquet", [{"x": i}])
        compact(str(tmp_path / d), str(tmp_path / "dest"), granularity="day", delete_source=True)
    assert pq.read_table(tmp_path / "dest" / "2026-06-01.parquet").column("x").to_pylist() == [1, 2]


# ── Round 3 (Gemini and CodeRabbit on #56) ─────────────────────────────────

def _ts(day, hour=0):
    return int(datetime(2026, 6, day, hour, tzinfo=timezone.utc).timestamp() * 1000)


def _xs(path):
    return pq.read_table(path).column("x").to_pylist()


def test_two_folders_files_with_the_same_name_size_and_time_are_both_kept(tmp_path):
    import os
    for i, d in enumerate(("r1", "r2"), 1):
        _put(tmp_path / d / "2026-06-01-120000.parquet", [{"timestamp_ms": _ts(1, 12), "x": 1000 + i}])
        os.utime(tmp_path / d / "2026-06-01-120000.parquet", (1_780_315_200, 1_780_315_200))
    for d in ("r1", "r2"):
        compact(str(tmp_path / d), str(tmp_path / "dest"), granularity="day", delete_source=True)
    assert sorted(_xs(tmp_path / "dest" / "2026-06-01.parquet")) == [1001, 1002]


def test_a_copied_source_file_is_not_added_twice(tmp_path):
    import os
    src, dest = tmp_path / "src", tmp_path / "dest"
    _put(src / "2026-06-01-000500.parquet", [{"x": 1}, {"x": 2}])
    compact(str(src), str(dest), granularity="day")
    os.utime(src / "2026-06-01-000500.parquet", None)                # same bytes, new time
    compact(str(src), str(dest), granularity="day", delete_source=True)
    assert _xs(dest / "2026-06-01.parquet") == [1, 2]
    assert not list(src.glob("*.parquet"))


def test_a_daily_file_that_grew_is_not_added_to_its_month_twice(tmp_path):
    raw, daily, monthly = tmp_path / "raw", tmp_path / "daily", tmp_path / "monthly"
    _put(raw / "2026-06-01-000500.parquet", [{"timestamp_ms": _ts(1, 0), "x": 1}, {"timestamp_ms": _ts(1, 0), "x": 2}])
    compact(str(raw), str(daily), granularity="day", delete_source=True)
    compact(str(daily), str(monthly), granularity="month")
    _put(raw / "2026-06-01-180500.parquet", [{"timestamp_ms": _ts(1, 18), "x": 3}, {"timestamp_ms": _ts(1, 18), "x": 4}])
    compact(str(raw), str(daily), granularity="day", delete_source=True)
    compact(str(daily), str(monthly), granularity="month")
    assert _xs(monthly / "2026-06.parquet") == [1, 2, 3, 4]


def test_an_output_from_before_this_version_is_left_alone(tmp_path):
    src, dest = tmp_path / "src", tmp_path / "dest"
    _put(src / "2026-06-01-000500.parquet", [{"x": 1}])
    _put(dest / "2026-06-01.parquet", [{"x": 1}])                   # 0.14.0's output: no list of sources
    assert compact(str(src), str(dest), granularity="day", delete_source=True) == {}
    assert _xs(dest / "2026-06-01.parquet") == [1]
    assert (src / "2026-06-01-000500.parquet").exists()               # nothing deleted


def test_a_file_that_comes_late_goes_where_it_belongs(tmp_path):
    src, dest = tmp_path / "src", tmp_path / "dest"
    _put(src / "2026-06-15-120000.parquet", [{"timestamp_ms": _ts(15, 12), "x": 2}])
    compact(str(src), str(dest), granularity="month", delete_source=True)
    _put(src / "2026-06-10-120000.parquet", [{"timestamp_ms": _ts(10, 12), "x": 1}])
    _put(src / "2026-06-20-120000.parquet", [{"timestamp_ms": _ts(20, 12), "x": 3}])
    compact(str(src), str(dest), granularity="month", delete_source=True)
    assert _xs(dest / "2026-06.parquet") == [1, 2, 3]


def test_files_are_merged_in_time_order_not_name_order(tmp_path):
    src = tmp_path / "src"
    _put(src / "2026-06-01.parquet", [{"timestamp_ms": _ts(1, 0), "x": 1}])
    _put(src / "2026-06-01-180500.parquet", [{"timestamp_ms": _ts(1, 18), "x": 2}])
    for n in (2, 10):
        _put(src / f"2026-06-02-000500_dup{n}.parquet", [{"timestamp_ms": _ts(2, 0), "x": 10 + n}])
    compact(str(src), str(tmp_path / "dest"), granularity="month")
    assert _xs(tmp_path / "dest" / "2026-06.parquet") == [1, 2, 12, 20]


def test_rows_partly_in_the_output_already_are_not_added(tmp_path):
    src, days, month = tmp_path / "src", tmp_path / "days", tmp_path / "month"
    _put(src / "2026-06-01-000500.parquet", [{"x": 1}])
    _put(src / "2026-06-02-000500.parquet", [{"x": 2}])
    compact(str(src), str(days), granularity="day", delete_source=True)
    compact(str(days), str(month), granularity="month")
    (days / "2026-06-01.parquet").unlink()                            # day 1 is only in the month now
    _put(src / "2026-06-02-120000.parquet", [{"x": 3}])
    compact(str(src), str(days), granularity="day", delete_source=True)   # day 2 grows: [2, 3]
    assert compact(str(days), str(month), granularity="month", delete_source=True) == {}
    assert _xs(month / "2026-06.parquet") == [1, 2]                 # not [1, 2, 2, 3]
    assert (days / "2026-06-02.parquet").exists()                     # and nothing deleted


def test_compact_tree_leaves_its_own_output_alone(tmp_path):
    root = tmp_path / "lob_data"
    _put(root / "depth" / "binance" / "BTCUSDT" / "2026-06-01-000500.parquet", [{"x": 1}])
    compact_tree(str(root), str(root / "compacted"), granularity="day", delete_source=True)
    _put(root / "depth" / "binance" / "BTCUSDT" / "2026-06-01-001000.parquet", [{"x": 2}])
    compact_tree(str(root), str(root / "compacted"), granularity="day", delete_source=True)
    assert _xs(root / "compacted" / "depth" / "binance" / "BTCUSDT" / "2026-06-01.parquet") == [1, 2]
    assert not (root / "compacted" / "compacted").exists()


def test_year_and_week_files_compact_again_and_bad_dates_are_skipped(tmp_path):
    src = tmp_path / "src"
    _put(src / "2026.parquet", [{"x": 1}])
    _put(src / "2026-W23.parquet", [{"x": 2}])
    _put(src / "2026-99-01.parquet", [{"x": 3}])
    assert compact(str(src), str(tmp_path / "y"), granularity="year") == {"2026": 1}
    assert compact(str(src), str(tmp_path / "w"), granularity="week") == {"2026-W23": 1}
