import json
import logging
import os
import shutil
import tempfile
import time
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

MAX_RETRY_ATTEMPTS = 3


# ── Local writer ──────────────────────────────────────────────────────────────

GCS_RETIRING = (
    "Google Cloud output will be removed in crypto-lob-stream 1.0. Save locally and copy the files up instead: "
    "https://github.com/Goodie-Goody/crypto_lob_stream_pypi/blob/main/docs/FILES.md#copying-files-to-the-cloud. "
    "If you need it, please say so: https://github.com/Goodie-Goody/crypto_lob_stream_pypi/issues/35"
)


def write_local(records, schema, output_dir, prefix, exchange, asset, ts_str):
    """Write records to a local Parquet file.

    Path: {output_dir}/{prefix}/{exchange}/{asset}/{ts_str}.parquet
    Creates directories as needed.

    The file appears under its name only once complete, so a copy job or a
    reader never sees half of one. Never overwrites: if the name is taken
    (two recorders, or a clock problem), it logs loudly and adds _dup1, _dup2...
    An hour-only file name once silently destroyed over a hundred million rows.
    """
    return not write_local_rows(records, schema, output_dir, prefix, exchange, asset, ts_str)


def write_local_rows(records, schema, output_dir, prefix, exchange, asset, ts_str):
    """write_local, returning the rows NOT saved (to retry): none on success; all of them
    if the file could not be written; only the rows that don't fit the schema if those
    could not be set aside, so the rows already saved are never saved twice."""
    if not records:
        return []

    out_path = Path(output_dir) / prefix / exchange / asset / f"{ts_str}.parquet"
    tmp = out_path.with_name(f".{ts_str}.{uuid.uuid4().hex}.tmp")
    try:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        table, bad = _to_table(records, schema)
        if table is not None:
            pq.write_table(table, str(tmp), compression="snappy")
            out_path = _publish(tmp, out_path)
            logger.info(f"Wrote {table.num_rows:,} records -> {out_path}")
    except Exception as e:
        logger.error(f"Local write failed for {out_path}: {e}")
        return records
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
    if bad:     # only once the good rows are saved
        try:
            _set_aside(bad, Path(output_dir), prefix, exchange, asset, ts_str)
        except Exception as e:
            logger.error(f"{len(bad):,} {prefix} rows for {exchange}/{asset} did not fit the schema and could "
                         f"not be set aside either ({e}); they will be tried again")
            return bad
    return []


def _to_table(records, schema):
    """(table of the rows that fit the schema or None, rows that don't). Rows that don't
    fit (a value too big, the wrong type) are found by halving, so one bad row in a
    batch of 200,000 costs about 18 conversions, not 200,000. If no single row is to
    blame, the original error is raised."""
    try:
        return pa.Table.from_pylist(records, schema=schema), []
    except (pa.ArrowException, TypeError, ValueError, OverflowError) as e:
        first = e

    def split(rows):
        try:
            return [pa.Table.from_pylist(rows, schema=schema)], []
        except (pa.ArrowException, TypeError, ValueError, OverflowError):
            if len(rows) == 1:
                return [], rows
            mid = len(rows) // 2
            (g1, b1), (g2, b2) = split(rows[:mid]), split(rows[mid:])
            return g1 + g2, b1 + b2

    good, bad = split(records)
    if not bad:
        raise first
    table = pa.concat_tables(good) if good else None
    return table, bad


def _set_aside(bad, output_dir, prefix, exchange, asset, ts_str):
    """Rows that don't fit the schema, kept as JSON lines in {output_dir}/_unwritable/...,
    with an error logged, so they can't block the rest of their table from being saved."""
    side = Path(output_dir) / "_unwritable" / prefix / exchange / asset / f"{ts_str}.jsonl"
    side.parent.mkdir(parents=True, exist_ok=True)
    tmp = side.with_name(f".{side.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text("".join(json.dumps(r, default=str) + "\n" for r in bad))
        side = _publish(tmp, side)
    finally:
        tmp.unlink(missing_ok=True)
    logger.error(f"{len(bad):,} {prefix} rows for {exchange}/{asset} did not fit the schema and were "
                 f"set aside in {side}")


def _take_lock(lock, tries=200):
    """Create the lock file, or raise FileExistsError if another writer holds it. Windows
    says 'permission denied' while another writer's lock is still being deleted: that
    one is waited for (up to about a second), not taken for a failed write."""
    for _ in range(tries):
        try:
            os.close(os.open(lock, os.O_CREAT | os.O_EXCL))
            return
        except PermissionError:
            time.sleep(0.005)
    os.close(os.open(lock, os.O_CREAT | os.O_EXCL))           # still refused: let its error through


def _publish(tmp, path):
    """Give the finished file its name, or the next free one. Returns the name used."""
    wanted, n = path, 0
    while True:
        try:
            try:
                os.link(tmp, path)          # fails if the name is taken, even by another process just now
            except FileExistsError:
                raise
            except OSError:                 # no hard links on this disk: one writer at a time per name
                lock = path.with_name(f".{path.name}.lock")
                _take_lock(lock)                                  # FileExistsError if taken
                try:
                    if path.exists():
                        raise FileExistsError(path)
                    os.rename(tmp, path)
                finally:
                    os.unlink(lock)
            return path
        except FileExistsError:
            if n == 0:
                logger.error(
                    f"COLLISION: {wanted} already exists. Writing next to it instead, so nothing "
                    f"is lost, but this should not happen and is worth investigating."
                )
            n += 1
            path = wanted.with_name(f"{wanted.stem}_dup{n}{wanted.suffix}")


# ── GCS writer ────────────────────────────────────────────────────────────────

def write_gcs(records, schema, bucket_name, prefix, exchange, asset, ts_str, fallback_dir=None):
    """Upload records to GCS with retry and optional local fallback.

    Blob path: {prefix}/{exchange}/{asset}/{ts_str}.parquet
    Records are never silently dropped: if every retry fails and a fallback_dir is given,
    the file is saved there under the same path, and retry_gcs_fallbacks() uploads it on the
    next start. Returns True once the rows are safe (uploaded, or saved in fallback_dir), so
    the caller doesn't keep them as well and upload them twice.

    Uploads with if_generation_match=0, so an upload only succeeds if nothing is already at
    that path. If something is (HTTP 412), it logs loudly and uses the next free _dupN name
    instead of overwriting.
    """
    if not records:
        return True

    # Lazy import -- users who use local output only don't need google-cloud-storage
    try:
        from google.cloud import storage as gcs
    except ImportError as e:
        raise ImportError(
            "google-cloud-storage is required for GCS output. "
            "Install it with: pip install crypto-lob-stream[gcs]"
        ) from e

    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".parquet")
    tmp_path = tmp.name
    tmp.close()
    try:
        try:
            table = pa.Table.from_pylist(records, schema=schema)
            pq.write_table(table, tmp_path, compression="snappy")
        except Exception as e:
            logger.error(f"Serialisation failed for {prefix}/{exchange}/{asset}: {e}")
            return _emergency_json_fallback(records, fallback_dir, prefix, exchange, asset, ts_str)

        rel = f"{prefix}/{exchange}/{asset}/{ts_str}.parquet"
        if _upload(gcs, bucket_name, tmp_path, rel, len(records)):
            return True

        logger.error(f"All GCS retries failed for {rel}.")
        if fallback_dir:
            fallback_path = Path(fallback_dir) / rel
            try:
                fallback_path.parent.mkdir(parents=True, exist_ok=True)
                part = fallback_path.with_name(f".{fallback_path.name}.{uuid.uuid4().hex}.tmp")
                try:
                    shutil.copy(tmp_path, part)
                    fallback_path = _publish(part, fallback_path)      # never over an earlier one
                finally:
                    part.unlink(missing_ok=True)
                logger.info(f"Fallback saved: {fallback_path} (uploaded on the next start)")
                return True
            except Exception as fe:
                logger.error(f"Local fallback also failed: {fe}")
        return False
    finally:
        try:
            os.remove(tmp_path)
        except OSError:
            pass


def _is_precondition_failure(exc) -> bool:
    # google-cloud-storage raises google.api_core.exceptions.PreconditionFailed (HTTP 412)
    # when if_generation_match's condition isn't met. Checked by status code and message
    # rather than the class, which has moved between versions.
    code = getattr(exc, "code", None) or getattr(exc, "status_code", None)
    return code == 412 or "conditionNotMet" in str(exc)        # never by "412" anywhere in the text


MAX_DUPS = 20


def _upload(gcs, bucket_name, local_path, rel, n_rows=None, attempts=MAX_RETRY_ATTEMPTS) -> bool:
    """Upload one file to rel, never over an existing object. True when uploaded."""
    stem, dup, attempt = rel[: -len(".parquet")], 0, 0
    blob_path = rel
    while attempt < attempts:
        try:
            gcs.Client().bucket(bucket_name).blob(blob_path).upload_from_filename(
                str(local_path), if_generation_match=0)
            rows = f"{n_rows:,} records " if n_rows is not None else ""
            logger.info(f"Uploaded {rows}-> gs://{bucket_name}/{blob_path}")
            return True
        except Exception as e:
            if _is_precondition_failure(e) and dup < MAX_DUPS:
                dup += 1                        # a taken name is not a failed attempt
                logger.error(f"COLLISION: gs://{bucket_name}/{blob_path} already exists. Uploading to "
                             f"{stem}_dup{dup}.parquet instead, so nothing is overwritten; this is worth "
                             f"investigating.")
                blob_path = f"{stem}_dup{dup}.parquet"
                continue
            attempt += 1
            logger.warning(f"GCS attempt {attempt}/{attempts} failed for {blob_path}: {e}")
            if attempt < attempts:
                time.sleep(2 ** attempt)
    return False


def _emergency_json_fallback(records, fallback_dir, prefix, exchange, asset, ts_str) -> bool:
    if not fallback_dir:
        return False
    try:
        path = Path(fallback_dir) / "_json" / prefix / exchange / asset / f"{ts_str}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        part = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            part.write_text(json.dumps(records, default=str))
            path = _publish(part, path)
        finally:
            part.unlink(missing_ok=True)
        logger.error(f"Rows that could not be made into Parquet were saved as JSON: {path}")
        return True
    except Exception as e:
        logger.error(f"Emergency JSON fallback failed: {e}")
        return False


def retry_gcs_fallbacks(fallback_dir, bucket_name):
    """On startup, upload every Parquet file left in fallback_dir, to the path it mirrors.

    Files are kept under {prefix}/{exchange}/{asset}/{ts_str}.parquet (Kraken's BTC/USD is two
    folders), so any name works. Files saved flat by 0.14.0 and earlier
    ("{prefix}_{exchange}_{asset}_{ts_str}.parquet") are still read, using the known table
    and exchange names, which may themselves contain "_".
    """
    fallback_dir = Path(fallback_dir)
    if not fallback_dir.is_dir():
        return
    files = sorted(f for f in fallback_dir.rglob("*.parquet") if "_json" not in f.relative_to(fallback_dir).parts)
    if not files:
        return
    logger.info(f"Found {len(files)} fallback file(s). Attempting re-upload...")
    try:
        from google.cloud import storage as gcs
    except ImportError:
        logger.warning("google-cloud-storage not installed; skipping fallback re-upload.")
        return
    for f in files:
        rel = _fallback_blob_path(f.relative_to(fallback_dir))
        if rel is None:
            logger.error(f"Can't tell where fallback file {f} belongs; left in place.")
            continue
        try:
            # one try each, no waiting: this runs before any feed connects, and a file
            # that fails now is simply tried again next start
            if _upload(gcs, bucket_name, f, rel, attempts=1):
                f.unlink()
        except Exception as e:
            logger.error(f"Re-upload of {f} failed: {e}")


def _fallback_blob_path(rel: Path):
    """The bucket path a fallback file belongs at, or None if its name can't be read."""
    if len(rel.parts) >= 4:
        return rel.as_posix()
    if len(rel.parts) > 2:
        return None
    # 0.14.0 and earlier: one flat name, except Kraken's, where BTC/USD made one folder
    from .exchanges import _EXCHANGES as EXCHANGES
    stem = rel.as_posix()[: -len(".parquet")]
    for prefix in sorted(_TABLES, key=len, reverse=True):
        if not stem.startswith(prefix + "_"):
            continue
        rest = stem[len(prefix) + 1:]
        for exchange in sorted(EXCHANGES, key=len, reverse=True):
            if rest.startswith(exchange + "_"):
                asset, _, ts_str = rest[len(exchange) + 1:].rpartition("_")
                if asset and ts_str:
                    return f"{prefix}/{exchange}/{asset}/{ts_str}.parquet"
    return None


_TABLES = ("trades", "depth", "snapshots", "gaps", "checksums", "funding", "liquidations", "open_interest",
           "book_ticker", "funding_settlements", "connections", "raw", "checkpoints", "maintenance")
