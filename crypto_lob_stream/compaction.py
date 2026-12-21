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

import hashlib
import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Literal, NamedTuple, Optional, Set

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

Granularity = Literal["day", "week", "month", "year"]

# Matches the start of every name this package writes: flush files ("2026-06-01-000500",
# hour and more), and files compact() wrote ("2026-06-01" for a day, "2026-06" for a month,
# "2026" for a year), so compacted files can be compacted again into longer periods.
_FILENAME_TS_RE = re.compile(r"^(\d{4})(?:-(\d{2})(?:-(\d{2})(?:-(\d{2}))?)?)?(?!\d)")
_WEEK_RE = re.compile(r"^(\d{4})-W(\d{2})(?!\d)")                # a week file compact() wrote
_DUP_RE = re.compile(r"_dup(\d+)$")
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
        been folded into its merged output file (and only if it hasn't
        changed since it was read). Off by default --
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
        key = _bucket_of(f, granularity)
        if key is not None:
            buckets.setdefault(key, []).append(f)

    summary: Dict[str, int] = {}
    for key, bucket_files in sorted(buckets.items()):
        out_path = dest / f"{key}.parquet"
        inputs = sorted((_source(f) for f in bucket_files), key=lambda s: s.order)
        once, seen = [], set()
        for s in inputs:                  # the same rows twice (a copied file): take them once
            if not s.ids <= seen:
                once.append(s)
                seen |= s.ids
        held = _sources(out_path) if out_path.exists() else set()
        if held is None:
            logger.warning(f"compact: skipped {key}: {out_path} was written by 0.14.0 or earlier and doesn't "
                           f"record its sources, so adding to it could repeat rows. Move it away and compact "
                           f"again from all its source files. Nothing was deleted.")
            continue
        given = set().union(*(s.ids for s in inputs))
        if held <= given:
            # Everything the output holds is in the files here: write it again from them, in
            # time order. (A daily file that grew since the month was made is taken whole,
            # not added a second time; a file that came late goes where it belongs.)
            if given != held:
                summary[key] = _merge([(s.path, None) for s in once], out_path, given)
            done = given
        else:
            # The output holds rows whose files are gone (deleted after an earlier run):
            # keep it, and put each new file in among its row groups by time.
            new = [s for s in once if not s.ids <= held]
            part = [s for s in new if s.ids & held]
            if part:
                logger.warning(f"compact: skipped {key}: {', '.join(str(s.path) for s in part)} hold rows "
                               f"{out_path} already has, mixed with new ones, and the rest of its sources are "
                               f"gone, so they can't be added without repeating rows. Nothing was deleted.")
                continue
            if new:
                summary[key] = _merge(_interleave(out_path, new), out_path, held | given)
            done = held | given
        if delete_source:
            for s in inputs:
                if s.ids <= done and _unchanged(s):
                    s.path.unlink()
                elif s.ids <= done:
                    logger.warning(f"compact: kept {s.path}: it changed while being compacted")

    return summary


def _bucket_of(f: Path, granularity: Granularity) -> Optional[str]:
    week = _WEEK_RE.match(f.stem)
    if week:
        if granularity == "week":
            return f"{week.group(1)}-W{week.group(2)}"
        logger.warning(f"compact: skipped {f}, a week file only goes into weeks")
        return None
    m = _FILENAME_TS_RE.match(f.stem)
    if not m:
        logger.warning(f"compact: skipped {f}, its name has no date")
        return None
    year, month, day, hour = m.groups()
    detail = sum(x is not None for x in (month, day, hour))
    if detail < _FINEST_NEEDED[granularity]:
        logger.warning(f"compact: skipped {f}, it covers more than one {granularity}")
        return None
    try:
        dt = datetime(int(year), int(month or 1), int(day or 1), int(hour or 0), tzinfo=timezone.utc)
    except ValueError:
        logger.warning(f"compact: skipped {f}, its name is not a real date")
        return None
    return _bucket_key(dt, granularity)


_SOURCES_KEY = b"crypto_lob_stream.sources"


class _Source(NamedTuple):
    path: Path
    ids: Set[str]        # the flush files it holds, by content: itself, or a compacted file's list
    order: tuple         # (first timestamp_ms, time in its name, _dupN, name)
    stat: tuple


def _source(path: Path) -> _Source:
    st = path.stat()
    held = _sources(path)
    ids = held if held else {f"{path.name}|{_digest(path)}"}
    first = _first_ms(pq.ParquetFile(str(path)), None)
    named = _name_ms(path)
    dup = _DUP_RE.search(path.stem)
    order = (first if first is not None else named, named, int(dup.group(1)) if dup else 0, str(path))
    return _Source(path, ids, order, (st.st_size, st.st_mtime_ns))


def _digest(path: Path) -> str:
    """With its name, how a flush file is known: two folders' files that share a name, size
    and time are still two files, and a copied file (new time, same bytes) is still one."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()[:32]


def _unchanged(s: _Source) -> bool:
    try:
        st = s.path.stat()
    except FileNotFoundError:
        return False
    return (st.st_size, st.st_mtime_ns) == s.stat


def _name_ms(path: Path) -> int:
    m = _FILENAME_TS_RE.match(path.stem)
    if not m:
        return 0
    year, month, day, rest = m.groups()
    t = re.match(r"^\d{4}(?:-\d{2}){0,2}-(\d{2})(\d{2})?(\d{2})?", path.stem) if rest else None
    h, mi, se = (int(x or 0) for x in t.groups()) if t else (0, 0, 0)
    try:
        dt = datetime(int(year), int(month or 1), int(day or 1), h, mi, se, tzinfo=timezone.utc)
    except ValueError:
        return 0
    return int(dt.timestamp() * 1000)


def _first_ms(pf: "pq.ParquetFile", group: Optional[int]) -> Optional[int]:
    """Earliest timestamp_ms in a file (or one row group), from its stored statistics."""
    names = pf.schema_arrow.names
    if "timestamp_ms" not in names:
        return None
    col = names.index("timestamp_ms")
    lows = []
    for g in ([group] if group is not None else range(pf.num_row_groups)):
        st = pf.metadata.row_group(g).column(col).statistics
        if st is None or not st.has_min_max:
            return None
        lows.append(st.min)
    return min(lows) if lows else None


def _interleave(out_path: Path, new: List[_Source]) -> list:
    """The output's row groups in their order, with each new file put in before the first
    row group that starts after it."""
    pf = pq.ParquetFile(str(out_path))
    plan, i = [], 0
    for g in range(pf.num_row_groups):
        start = _first_ms(pf, g)
        while i < len(new) and start is not None and new[i].order[0] < start:
            plan.append((new[i].path, None))
            i += 1
        plan.append((out_path, g))
    plan += [(s.path, None) for s in new[i:]]
    return plan


def _sources(path: Path) -> Optional[set]:
    """The flush files a compacted file holds, or None if it has no list: a flush file, or
    an output written by 0.14.0 or earlier."""
    meta = pq.read_schema(str(path)).metadata or {}
    if _SOURCES_KEY in meta:
        return set(json.loads(meta[_SOURCES_KEY]))
    return None


def _merge(inputs: list, out_path: Path, sources: set) -> int:
    """Write inputs ((file, row group or None for all), in order) into out_path one row group
    at a time (never a whole month in memory), then give it its name, so an interrupted
    run leaves the old file whole.

    Files whose columns differ only by columns added later (exchange_ts in 0.9.0, for one)
    are merged, the missing columns filled with nulls; a real type conflict on a column both
    have still raises, as it should."""
    schema = pa.unify_schemas([pq.read_schema(str(f)) for f in dict.fromkeys(f for f, _ in inputs)],
                              promote_options="default")
    # every column may be empty: a file without it gets nulls there
    schema = pa.schema([f.with_nullable(True) for f in schema]).with_metadata(
        {_SOURCES_KEY: json.dumps(sorted(sources)).encode()})
    tmp = out_path.with_name(f".{out_path.name}.{uuid.uuid4().hex}.tmp")
    rows = 0
    try:
        with pq.ParquetWriter(str(tmp), schema, compression="snappy") as writer:
            for f, only in inputs:
                pf = pq.ParquetFile(str(f))
                for g in (range(pf.num_row_groups) if only is None else [only]):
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
    # Never the output itself, when it is inside the source tree: it would be compacted into
    # a folder below it, and with delete_source=True deleted.
    out = Path(dest_root).resolve()
    leaves = {f.parent for f in source_root_path.rglob("*.parquet")
              if len(f.parent.relative_to(source_root_path).parts) >= 3
              and not (f.parent.resolve() == out or out in f.parent.resolve().parents)}
    for leaf in sorted(leaves):
        rel = leaf.relative_to(source_root_path)
        dest_leaf = Path(dest_root) / rel
        results[rel.as_posix()] = compact(
            str(leaf), str(dest_leaf), granularity=granularity, delete_source=delete_source
        )

    return results