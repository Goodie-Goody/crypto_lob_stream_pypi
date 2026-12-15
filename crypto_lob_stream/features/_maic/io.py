"""Parquet I/O for local folders or Google Cloud Storage.

Paths beginning with ``gs://`` go to GCS (``google-cloud-storage`` is
imported only when needed, so tests and local runs do not require it).
Layout of the store:

    {root}/{kind}/{asset}/{YYYY-MM}.parquet       kind = features | labels | ...
"""

from __future__ import annotations

import os
import tempfile
import threading
from pathlib import Path

import polars as pl


def _tmp_dir():
    """Scratch space for files passing to/from the bucket: RAM (/dev/shm) if
    available. The VM's standard disk is slow (tens of MB/s), and with many
    workers the temporary files alone made the whole run wait on the disk."""
    d = os.environ.get("MAIC_TMPDIR") or "/dev/shm"
    return d if os.path.isdir(d) and os.access(d, os.W_OK) else None


TMP_DIR = _tmp_dir()

_GCS_CLIENT = None
_GCS_LOCK = threading.Lock()


def _gcs():
    """One shared GCS client (making a new one costs a credentials lookup, ~1 s)."""
    global _GCS_CLIENT
    if _GCS_CLIENT is None:
        with _GCS_LOCK:
            if _GCS_CLIENT is None:
                # Newer google-auth tries an HTTPS route to the VM metadata server
                # that fails certificate checks on some images; use the plain route.
                os.environ.setdefault("GCE_METADATA_MTLS_MODE", "none")
                import warnings  # Google's "Python 3.11 support ends 2027" notice: noise for now
                warnings.filterwarnings("ignore", category=FutureWarning, module=r"google\..*")
                from google.cloud import storage  # noqa: WPS433
                client = storage.Client()
                try:  # room for many parallel workers (default pool is 10)
                    from requests.adapters import HTTPAdapter
                    client._http.mount("https://", HTTPAdapter(pool_connections=64, pool_maxsize=64))
                except Exception:
                    pass
                _GCS_CLIENT = client
    return _GCS_CLIENT


def _is_gcs(path: str) -> bool:
    return str(path).startswith("gs://")


def _split_gcs(path: str) -> tuple[str, str]:
    bucket, _, blob = str(path)[5:].partition("/")
    return bucket, blob


def join(*parts: str) -> str:
    head, *rest = [str(p) for p in parts]
    if _is_gcs(head):
        return "/".join([head.rstrip("/")] + [p.strip("/") for p in rest])
    return str(Path(head, *rest))


def exists(path: str) -> bool:
    if _is_gcs(path):
        bucket, blob = _split_gcs(path)
        return _gcs().bucket(bucket).blob(blob).exists()
    return Path(path).exists()


def write_bytes(data: bytes, path: str) -> None:
    """Store a file exactly as given (no decoding)."""
    if _is_gcs(path):
        bucket, blob = _split_gcs(path)
        _gcs().bucket(bucket).blob(blob).upload_from_string(data, content_type="application/octet-stream")
        return
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(str(path) + ".part")
    tmp.write_bytes(data)
    tmp.replace(path)  # appears only when complete


def upload_file(local: str, path: str) -> None:
    """Copy a local file to ``path`` (GCS or local) without loading it into memory."""
    if _is_gcs(path):
        bucket, blob = _split_gcs(path)
        _gcs().bucket(bucket).blob(blob).upload_from_filename(str(local))
        return
    import shutil
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(str(path) + ".part")
    shutil.copyfile(local, tmp)
    tmp.replace(path)


def read_bytes(path: str) -> bytes:
    if _is_gcs(path):
        bucket, blob = _split_gcs(path)
        return _gcs().bucket(bucket).blob(blob).download_as_bytes()
    return Path(path).read_bytes()


def _read_local(path: str, columns, only_existing: bool) -> pl.DataFrame:
    if columns is not None and only_existing:
        have = pl.read_parquet_schema(path)
        columns = [c for c in columns if c in have]
    return pl.read_parquet(path, columns=columns)


def with_local_copy(path: str, fn):
    """Call fn(local_path) on a local copy of the file (downloaded if gs://)."""
    if _is_gcs(path):
        bucket, blob = _split_gcs(path)
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False, dir=TMP_DIR) as tmp:
            _gcs().bucket(bucket).blob(blob).download_to_filename(tmp.name)
        try:
            return fn(tmp.name)
        finally:
            os.remove(tmp.name)
    return fn(path)


def read_parquet(path: str, columns: list[str] | None = None, only_existing: bool = False) -> pl.DataFrame:
    """Read a parquet file (local or gs://). With only_existing, columns the
    file lacks are silently left out (venues differ slightly)."""
    if _is_gcs(path):
        bucket, blob = _split_gcs(path)
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False, dir=TMP_DIR) as tmp:
            _gcs().bucket(bucket).blob(blob).download_to_filename(tmp.name)
        try:
            return _read_local(tmp.name, columns, only_existing)
        finally:
            os.remove(tmp.name)
    return _read_local(path, columns, only_existing)


def write_parquet(df: pl.DataFrame, path: str) -> None:
    if _is_gcs(path):
        bucket, blob = _split_gcs(path)
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False, dir=TMP_DIR) as tmp:
            df.write_parquet(tmp.name, compression="snappy")
        try:
            _gcs().bucket(bucket).blob(blob).upload_from_filename(tmp.name)
        finally:
            os.remove(tmp.name)
        return
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path, compression="snappy")


def list_all(prefix: str) -> set[str]:
    """Every file path under a prefix, in one listing (fast resume checks)."""
    if _is_gcs(prefix):
        bucket, blob = _split_gcs(prefix)
        return {f"gs://{bucket}/{b.name}" for b in _gcs().list_blobs(bucket, prefix=blob.rstrip("/") + "/")}
    p = Path(prefix)
    return {str(x) for x in p.rglob("*") if x.is_file()} if p.exists() else set()


def list_parquet(prefix: str) -> list[str]:
    if _is_gcs(prefix):
        bucket, blob = _split_gcs(prefix)
        return sorted(
            f"gs://{bucket}/{b.name}"
            for b in _gcs().list_blobs(bucket, prefix=blob.rstrip("/") + "/")
            if b.name.endswith(".parquet")
        )
    p = Path(prefix)
    return sorted(str(f) for f in p.glob("*.parquet")) if p.exists() else []


def read_asset_table(root: str, kind: str, asset: str) -> pl.DataFrame:
    """All monthly files for one asset, concatenated, sorted by time, with an ``asset`` column."""
    files = list_parquet(join(root, kind, asset))
    if not files:
        raise FileNotFoundError(f"no {kind} files for {asset} under {root}")
    df = pl.concat([read_parquet(f) for f in files], how="vertical_relaxed").sort("time")
    if "asset" not in df.columns:
        df = df.with_columns(pl.lit(asset).alias("asset"))
    return df


def write_asset_table(df: pl.DataFrame, root: str, kind: str, asset: str) -> list[str]:
    """Write one parquet per calendar month for one asset."""
    paths = []
    d = df.with_columns(pl.col("time").dt.strftime("%Y-%m").alias("_ym"))
    for (ym,), part in d.group_by("_ym", maintain_order=True):
        path = join(root, kind, asset, f"{ym}.parquet")
        write_parquet(part.drop("_ym").sort("time"), path)
        paths.append(path)
    return paths
