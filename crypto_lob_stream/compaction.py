"""
Merge many small time-partitioned Parquet files (the files LOBStreamer
writes every flush_interval, 5 minutes by default) into fewer, larger
files at a chosen calendar granularity.

This is a pure file-consolidation operation -- it doesn't reconstruct,
prune, or modify any row of data, it just regroups existing rows by time
window. Useful regardless of whether you ever run book reconstruction
(see reconstruct.py): querying a year of 5-minute files (tens of
thousands of tiny files per exchange/asset) is much slower than querying
the same year compacted into ~12 monthly files, both because each small
file carries its own read overhead and because cloud storage in
particular has real per-file latency on top of that.

Schema evolution: files within one bucket may span a schema change (a
column added in a newer package version, e.g. exchange_ts in 0.9.0).
compact() merges these by filling the missing column with null in the
older rows, rather than raising -- this is what most pipelines actually
want when compacting a window that straddles an upgrade. A genuine type
conflict on a column present in both schemas still raises, as it should.
"""

import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Literal

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

Granularity = Literal["day", "week", "month", "year"]

# Matches the start of every name this package writes: flush files ("2026-06-01-000500",
# hour and more), and files compact() wrote ("2026-06-01" for a day, "2026-06" for a month),
# so daily files can be compacted again into months or years.
_FILENAME_TS_RE = re.compile(r"^(\d{4})-(\d{2})(?:-(\d{2}))?(?:-(\d{2}))?")
_FINEST_NEEDED = {"day": 2, "week": 2, "month": 1, "year": 0}     # 0 year, 1 month, 2 day, 3 hour


def _bucket_key(dt: datetime, granularity: Granularity) -> str:
    if granularity == "day":
        return dt.strftime("%Y-%m-%d")
    if granularity == "week":
        iso_year, iso_week, _ = dt.isocalendar()
        return f"{iso_year}-W{iso_week:02d}"
    if granularity == "month":
        return dt.strftime("%Y-%m")
    if granularity == "year":
        return dt.strftime("%Y")
    raise ValueError(
        f"Unknown granularity '{granularity}'. Use 'day', 'week', 'month', or 'year'."
    )


def compact(
    source_dir: str,
    dest_dir: str,
    granularity: Granularity = "month",
    delete_source: bool = False,
) -> Dict[str, int]:
    """
    Merge every Parquet file directly inside `source_dir` into one file
    per calendar bucket under `dest_dir`.

    Point this at a single (prefix, exchange, asset) leaf directory, e.g.:

        compact("lob_data/depth/binance/BTCUSDT",
                "lob_data_compacted/depth/binance/BTCUSDT",
                granularity="month")

    -> lob_data_compacted/depth/binance/BTCUSDT/2026-06.parquet, etc.

    Parameters
    ----------
    source_dir : directory containing the small input Parquet files.
    dest_dir : directory to write the merged files into. Created if it
        doesn't exist. Safe to be the same tree as source_dir as long as
        it's a different leaf directory -- never point dest_dir at the
        same directory as source_dir.
    granularity : "day", "week", "month", or "year".
    delete_source : if True, deletes each small input file once it has
        been folded into its merged output file. Off by default --
        run once, inspect the output, then re-run with this on (or just
        delete the source tree yourself) once you trust the result.

    Returns
    -------
    Dict mapping each bucket key (e.g. "2026-06") to the number of rows
    written for that bucket. Empty dict if source_dir has no matching files.
    """
    source = Path(source_dir)
    dest = Path(dest_dir)

    if not source.is_dir():
        raise FileNotFoundError(f"source_dir does not exist: {source_dir}")
    dest.mkdir(parents=True, exist_ok=True)
    if source.resolve() == dest.resolve():
        # however it is spelled (relative, absolute, a link): its output would be read back
        # as input, and with delete_source=True deleted
        raise ValueError(f"source_dir and dest_dir must be different folders: {source_dir}")

    files = sorted(source.glob("*.parquet"))
    if not files:
        return {}

    if granularity not in _FINEST_NEEDED:
        _bucket_key(datetime(2000, 1, 1), granularity)      # raises the usual ValueError
    buckets: Dict[str, List[Path]] = {}
    for f in files:
        m = _FILENAME_TS_RE.match(f.stem)
        if not m:
            logger.warning(f"compact: skipped {f}, its name has no date")
            continue
        year, month, day, hour = m.groups()
        detail = sum(x is not None for x in (month, day, hour))
        if detail < _FINEST_NEEDED[granularity]:
            logger.warning(f"compact: skipped {f}, it covers more than one {granularity}")
            continue
        dt = datetime(int(year), int(month), int(day or 1), int(hour or 0), tzinfo=timezone.utc)
        buckets.setdefault(_bucket_key(dt, granularity), []).append(f)

    summary: Dict[str, int] = {}
    for key, bucket_files in sorted(buckets.items()):
        out_path = dest / f"{key}.parquet"
        # Running again adds to what is there instead of replacing it: with
        # delete_source=True, replacing lost every earlier run's rows. The output
        # records which source files it holds, so a file already in it is never
        # added twice (a check run first, then a run with delete_source=True; or a
        # run stopped part way through deleting).
        merged = _sources(out_path) if out_path.exists() else set()
        new = [f for f in bucket_files if _identity(f) not in merged]
        if new:
            summary[key] = _merge(([out_path] if out_path.exists() else []) + new, out_path,
                                  merged | {_identity(f) for f in new})
        if delete_source:
            for f in bucket_files:
                f.unlink()

    return summary


_SOURCES_KEY = b"crypto_lob_stream.sources"


def _identity(path: Path) -> str:
    """A source file as recorded in the output: its name, size and modification time, so a
    file rewritten under the same name, or another folder's file of the same name, counts
    as new."""
    st = path.stat()
    return f"{path.name}|{st.st_size}|{st.st_mtime_ns}"


def _sources(path: Path) -> set:
    """Names of the source files a compacted file holds (empty for files from 0.14.0 or before)."""
    meta = pq.read_schema(str(path)).metadata or {}
    return set(json.loads(meta[_SOURCES_KEY])) if _SOURCES_KEY in meta else set()


def _merge(inputs: List[Path], out_path: Path, sources: set) -> int:
    """Write inputs, in order, into out_path one row group at a time (never a whole month
    in memory), then give it its name, so an interrupted run leaves the old file whole.

    Files whose columns differ only by columns added later (exchange_ts in 0.9.0, for one)
    are merged, the missing columns filled with nulls; a real type conflict on a column both
    have still raises, as it should."""
    schema = pa.unify_schemas([pq.read_schema(str(f)) for f in inputs], promote_options="default")
    # every column may be empty: a file without it gets nulls there
    schema = pa.schema([f.with_nullable(True) for f in schema]).with_metadata(
        {_SOURCES_KEY: json.dumps(sorted(sources)).encode()})
    tmp = out_path.with_name(f".{out_path.name}.{uuid.uuid4().hex}.tmp")
    rows = 0
    try:
        with pq.ParquetWriter(str(tmp), schema, compression="snappy") as writer:
            for f in inputs:
                pf = pq.ParquetFile(str(f))
                for g in range(pf.num_row_groups):
                    t = pf.read_row_group(g)
                    for field in schema:
                        if field.name not in t.column_names:
                            t = t.append_column(field.name, pa.nulls(t.num_rows, field.type))
                    t = t.select(schema.names).cast(schema)
                    writer.write_table(t)
                    rows += t.num_rows
        os.replace(tmp, out_path)
    finally:
        tmp.unlink(missing_ok=True)
    return rows


def compact_tree(
    source_root: str,
    dest_root: str,
    granularity: Granularity = "month",
    delete_source: bool = False,
) -> Dict[str, Dict[str, int]]:
    """
    Convenience wrapper that walks every {prefix}/{exchange}/{asset} leaf
    directory under source_root (the same layout LOBStreamer writes,
    e.g. an entire output_dir) and compacts each one independently into
    the matching path under dest_root.

    Returns a dict mapping each leaf's relative path (as a string, e.g.
    "depth/binance/BTCUSDT") to that leaf's compact() summary.
    """
    source_root_path = Path(source_root)
    results: Dict[str, Dict[str, int]] = {}

    if not source_root_path.is_dir():
        raise FileNotFoundError(f"source_root does not exist: {source_root}")

    # {table}/{exchange}/{asset}: Kraken's assets are two folders (BTC/USD), so look for every
    # folder holding Parquet files at least three levels down, not exactly three.
    leaves = {f.parent for f in source_root_path.rglob("*.parquet")
              if len(f.parent.relative_to(source_root_path).parts) >= 3}
    for leaf in sorted(leaves):
        rel = leaf.relative_to(source_root_path)
        dest_leaf = Path(dest_root) / rel
        results[rel.as_posix()] = compact(
            str(leaf), str(dest_leaf), granularity=granularity, delete_source=delete_source
        )

    return results