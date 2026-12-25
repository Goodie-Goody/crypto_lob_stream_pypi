import argparse
import os
import sys
from pathlib import Path

from .config import (
    apply_credentials,
    check_gcs_connection,
    get_saved_bucket,
    load_config,
    save_config,
)
from .streamer import LOBStreamer
from .writers import GCS_RETIRING


def _check_path_warning():
    """Warn Windows users if the Scripts directory is not on PATH."""
    if sys.platform != "win32":
        return
    scripts_dir = Path(sys.executable).parent / "Scripts"
    path_dirs = [Path(p) for p in os.environ.get("PATH", "").split(os.pathsep)]
    if scripts_dir not in path_dirs:
        print(
            f"\nNote: {scripts_dir} is not on your PATH.\n"
            f"To use 'crypto-lob-stream' directly in future, add it:\n\n"
            f"  [System Settings > Environment Variables > Path > New]\n"
            f"  Add: {scripts_dir}\n\n"
            f"For now, run with: python -m crypto_lob_stream.cli\n",
            file=sys.stderr,
        )


# ── Setup wizard ──────────────────────────────────────────────────────────────

def run_setup():
    """Interactive GCS setup wizard. Saves config to ~/.crypto_lob_stream/config.json."""
    print("\ncrypto-lob-stream -- GCS Setup\n" + "-" * 34)
    print(f"Note: {GCS_RETIRING}\n")

    # Bucket name
    existing_bucket = get_saved_bucket()
    prompt = f"GCS bucket name [{existing_bucket}]: " if existing_bucket else "GCS bucket name: "
    bucket = input(prompt).strip() or existing_bucket
    if not bucket:
        print("Error: bucket name is required.", file=sys.stderr)
        sys.exit(1)

    # Credentials path
    existing_creds = load_config().get("gcs_credentials_path", "")
    prompt = (
        f"Path to service account JSON key [{existing_creds}]: "
        if existing_creds
        else "Path to service account JSON key: "
    )
    raw_path = input(prompt).strip() or existing_creds
    if not raw_path:
        print("Error: credentials path is required.", file=sys.stderr)
        sys.exit(1)

    resolved = Path(raw_path).expanduser().resolve()
    if not resolved.exists():
        print(f"Error: file not found: {resolved}", file=sys.stderr)
        sys.exit(1)

    # Save before testing so apply_credentials can find it
    save_config({
        "gcs_bucket":             bucket,
        "gcs_credentials_path":   str(resolved),
    })
    print("\nSaved config to ~/.crypto_lob_stream/config.json")

    # Test the connection
    print(f"Testing connection to gs://{bucket} ...", end=" ", flush=True)
    apply_credentials()
    ok, msg = check_gcs_connection(bucket)
    if ok:
        print(f"OK\n\n{msg}")
        print(
            "\nSetup complete. You can now run:\n\n"
            "  crypto-lob-stream --assets BTCUSDT,ETHUSDT --output gcs\n"
        )
    else:
        print(f"FAILED\n\nConnection error: {msg}")
        print(
            "\nCredentials saved but connection test failed. "
            "Check that the service account has Storage Object Admin on the bucket.",
            file=sys.stderr,
        )
        sys.exit(1)


# ── Show current config ───────────────────────────────────────────────────────

def run_config():
    """Print current saved configuration."""
    cfg = load_config()
    if not cfg:
        print("No configuration saved yet. Run: crypto-lob-stream setup")
        return
    print("\nSaved configuration (~/.crypto_lob_stream/config.json):")
    for k, v in cfg.items():
        print(f"  {k}: {v}")
    print()


def run_manifest(root: str, out: str = None):
    from pathlib import Path
    from .manifest import DAY_FIELDS, build_manifest, summarize_by_day, write_manifest

    rows = build_manifest(root)
    out_path = Path(out) if out else Path(root) / "MANIFEST.csv"
    by_day = out_path.with_name(out_path.stem + "_by_day" + out_path.suffix)
    write_manifest(rows, str(out_path))
    write_manifest(summarize_by_day(rows), str(by_day), fields=DAY_FIELDS)
    total = sum(r["bytes"] for r in rows)
    print(f"{len(rows):,} files, {total / 1e6:,.1f} MB -> {out_path} and {by_day}")


# ── Main entry point ──────────────────────────────────────────────────────────

def _positive(text):
    import argparse
    n = int(text)
    if n < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return n


def _ms(text, end=False):
    """A day (YYYY-MM-DD, its start; with end=True, its last millisecond) or a time in ms."""
    if text is None:
        return None
    if text.isdigit():
        return int(text)
    from datetime import date as _date, datetime as _dt, timezone as _tz
    d = _date.fromisoformat(text)
    start = int(_dt(d.year, d.month, d.day, tzinfo=_tz.utc).timestamp() * 1000)
    return start + 86_400_000 - 1 if end else start


def run_check_books(args):
    import csv

    from .check_books import FIELDS, check_books, summarize
    rows = check_books(args.src, args.exchange, args.asset, _ms(args.start), _ms(args.end, end=True), args.levels)
    if args.out:
        with open(args.out, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=FIELDS)
            w.writeheader()
            w.writerows(rows)
    s = summarize(rows)
    print(f"{args.exchange} {args.asset}: {s['checkpoints']} checkpoints, {s['match']} match, "
          f"{s['differs']} differ, {s['no_book']} without a book to compare"
          + (f"; {s['from_checkpoint']} started from the checkpoint before (no snapshot first)"
             if s["from_checkpoint"] else ""))
    print(f"  best prices agree in {s['best_prices_agree']}, crossed books {s['crossed']}, "
          f"mean share of top-{args.levels} levels matching {s['mean_share_matching']}")
    for r in rows:
        if r["status"] != "match":
            print(f"  {r['checkpoint_ms']}: {r['status']}"
                  + (f", {r['levels_matching']}/{r['levels_compared']} levels" if r["status"] == "differs" else "")
                  + (f" ({r['detail']})" if r["detail"] else ""))


def main():
    _check_path_warning()
    parser = argparse.ArgumentParser(
        # Before Python 3.12 a shortened option here ("--out" for "--output") is
        # looked for even after a subcommand, so "features --out X" was refused.
        allow_abbrev=False,
        prog="crypto-lob-stream",
        description="Stream Level 2 order book and trade data from major crypto exchanges to local disk or GCS.",
    )

    subparsers = parser.add_subparsers(dest="command")

    # -- setup subcommand
    subparsers.add_parser(
        "setup",
        help="Interactive GCS setup wizard -- run this once before streaming to GCS.",
    )

    # -- config subcommand
    subparsers.add_parser(
        "config",
        help="Show current saved configuration.",
    )

    # -- manifest subcommand
    manifest_parser = subparsers.add_parser(
        "manifest",
        help="Write a per-file manifest (rows, bytes, SHA-256, time span) and a per-day summary.",
    )
    manifest_parser.add_argument("dir", help="Root of captured data, e.g. ./lob_data")
    manifest_parser.add_argument(
        "--out", default=None,
        help="Output file (.csv or .json). Default: {dir}/MANIFEST.csv; the "
             "per-day summary goes next to it as MANIFEST_by_day.csv/.json.",
    )

    # -- download subcommand
    dl_parser = subparsers.add_parser(
        "download",
        help="Download days of the published dataset (Hugging Face), checked against its checksums.",
    )
    dl_parser.add_argument("--exchange", required=True, help="e.g. binance, okx_swap, kraken")
    dl_parser.add_argument("--asset", required=True,
                           help="e.g. BTCUSDT; written the exchange's way for you (BTC-USDT on OKX, BTC/USD on Kraken)")
    dl_parser.add_argument("--start", required=True, help="first day, YYYY-MM-DD (UTC)")
    dl_parser.add_argument("--end", help="last day (default: the first)")
    dl_parser.add_argument("--tables", default="depth,snapshots,trades",
                           help="comma-separated (default: depth,snapshots,trades)")
    dl_parser.add_argument("--overwrite", action="store_true",
                           help="replace a file already there that differs from the published one")
    dl_parser.add_argument("--out", default=None,
                           help="folder (default: ~/.cache/crypto-lob-stream, or $CRYPTO_LOB_STREAM_DATA)")

    # -- check-books subcommand
    cb_parser = subparsers.add_parser(
        "check-books",
        help="Rebuild the book at each checkpoint and compare it with the checkpoint.",
    )
    cb_parser.add_argument("--src", required=True, help="capture folder (holds snapshots/, depth/, checkpoints/)")
    cb_parser.add_argument("--exchange", required=True)
    cb_parser.add_argument("--asset", required=True, help="as in the folder names: BTCUSDT, BTC/USD, BTC-USD ...")
    cb_parser.add_argument("--start", help="first day YYYY-MM-DD, or a time in ms (UTC)")
    cb_parser.add_argument("--end", help="last day YYYY-MM-DD (included), or a time in ms (UTC)")
    cb_parser.add_argument("--levels", type=_positive, default=10, help="levels per side to compare (default 10)")
    cb_parser.add_argument("--out", help="also write every checkpoint's result to this CSV file")

    # -- export subcommand
    export_parser = subparsers.add_parser(
        "export",
        help="Rewrite captures into the hourly raw layout MAIC reads (needs polars).",
    )
    export_parser.add_argument("--src", required=True, help="capture folder (holds depth/, snapshots/, trades/)")
    export_parser.add_argument("--dest", required=True, help="output folder; files go under DEST/raw/")
    export_parser.add_argument("--series", nargs="+", required=True,
                               help="e.g. binance.BTCUSDT okx_swap.ETHUSDT kraken.BTCUSD; or an exchange name, "
                                  "or 'all', for every series found in --src")
    export_parser.add_argument("--contract-size", action="append", default=[], metavar="okx_swap.SYMBOL=SIZE",
                               help="coins per OKX contract, for coins the package does not know")
    export_parser.add_argument("--start", required=True, help="first day, YYYY-MM-DD (UTC)")
    export_parser.add_argument("--end", required=True, help="last day, YYYY-MM-DD (UTC)")
    export_parser.add_argument("--workers", type=int, default=4)

    # -- features subcommand
    feat_parser = subparsers.add_parser(
        "features",
        help="Build MAIC's per-minute features (and stress events) from captures.",
    )
    feat_parser.add_argument("--src", help="capture folder; exported first into OUT/raw (skip with --raw-root)")
    feat_parser.add_argument("--raw-root", help="already-exported folder (holds raw/)")
    feat_parser.add_argument("--out", required=True, help="output folder: OUT/features, OUT/events, OUT/labels")
    feat_parser.add_argument("--series", nargs="+", required=True,
                             help="e.g. binance.BTCUSDT okx_swap.ETHUSDT kraken.BTCUSD; or an exchange name, "
                                  "or 'all', for every series found in --src")
    feat_parser.add_argument("--contract-size", action="append", default=[], metavar="okx_swap.SYMBOL=SIZE",
                               help="coins per OKX contract, for coins the package does not know")
    feat_parser.add_argument("--start", required=True, help="first day, YYYY-MM-DD (UTC)")
    feat_parser.add_argument("--end", required=True, help="last day, YYYY-MM-DD (UTC)")
    feat_parser.add_argument("--workers", type=int, default=1, help="series built in parallel")
    feat_parser.add_argument("--events", action="store_true",
                             help="also find stress events (needs 3+ days; 7+ to match the paper)")
    feat_parser.add_argument("--no-extra", action="store_true",
                             help="only the MAIC study's columns (and funding etc. for perpetuals)")
    feat_parser.add_argument("--overwrite", action="store_true", help="rebuild months already built")

    # -- stream subcommand (default behaviour)
    stream_parser = subparsers.add_parser(
        "stream",
        help="Start streaming (default command).",
    )
    # The subcommand's defaults are suppressed: flags typed before `stream` (on the root
    # parser) would otherwise be silently replaced by the subcommand's own defaults.
    _add_stream_args(stream_parser, suppress_defaults=True)

    # Also attach stream args directly to the root parser so users can run
    # `crypto-lob-stream --assets BTCUSDT` without typing `stream` explicitly.
    _add_stream_args(parser)

    args = parser.parse_args()

    if args.command == "setup":
        run_setup()
        return

    if args.command == "config":
        run_config()
        return

    if args.command == "manifest":
        run_manifest(args.dir, args.out)
        return

    if args.command == "check-books":
        run_check_books(args)
        return

    if args.command == "download":
        from .download import _download
        try:
            root, files, kept = _download(args.exchange, args.asset, args.start, args.end,
                                          [t.strip() for t in args.tables.split(",") if t.strip()], args.out,
                                          "Goooddy/crypto-lob-stream", "main", args.overwrite)
        except (ValueError, OSError, ImportError) as e:   # OSError: drive and network errors too
            raise SystemExit(f"download: {e}") from None
        if not files:
            raise SystemExit(f"download: nothing published for {args.exchange} {args.asset} on those days")
        print(f"{len(files)} files checked under {root}: {len(files) - len(kept)} downloaded, "
              f"{len(kept)} already there")
        return

    if args.command == "export":
        from datetime import date
        from .export import run_export
        run_export(args.src, args.dest, args.series, date.fromisoformat(args.start),
                   date.fromisoformat(args.end), args.workers, _contract_sizes(args.contract_size))
        return

    if args.command == "features":
        run_features(args)
        return

    # Default: stream
    _run_stream(args)


def _contract_sizes(items):
    from .venues import canonical_series
    out = {}
    for item in items:
        name, _, size = item.partition("=")
        try:
            out[canonical_series(name)] = float(size)
        except ValueError:
            sys.exit(f"--contract-size {item!r}: expected okx_swap.SYMBOL=SIZE, e.g. okx_swap.BTCUSDT=0.01")
    return out


def run_features(args):
    from datetime import date
    if not args.src and not args.raw_root:
        sys.exit("give --src (a capture folder) or --raw-root (an exported folder)")
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    raw_root = args.raw_root or args.out
    from .venues import expand_series
    try:
        args.series = expand_series(args.series, args.src)
    except ValueError as e:
        sys.exit(str(e))
    if args.src:
        from .export import run_export
        from datetime import timedelta
        # one extra day in front: rolling windows and the book warm up on it
        run_export(args.src, args.out, args.series, start - timedelta(days=1), end, max(args.workers, 1),
                   _contract_sizes(args.contract_size))
    from .features import build_features, read_features, stress_events
    res = build_features(raw_root, args.out, args.series, start, end, workers=args.workers,
                         overwrite=args.overwrite, extra=not args.no_extra)
    if any(r["status"] == "error" for r in res):
        sys.exit("some months failed; see the lines above")
    if args.events:
        for s in args.series:
            try:
                feats = read_features(args.out, s)
            except FileNotFoundError:           # nothing recorded for it yet: carry on with the others
                print(f"{s}: no features built, so no events", flush=True)
                continue
            labels, events = stress_events(feats, asset=s)
            Path(args.out, "events").mkdir(parents=True, exist_ok=True)
            Path(args.out, "labels").mkdir(parents=True, exist_ok=True)
            events.write_parquet(Path(args.out, "events", f"{s}.parquet"))
            labels.write_parquet(Path(args.out, "labels", f"{s}.parquet"))
            print(f"{s}: {events.height} stress events", flush=True)


def _add_stream_args(p: argparse.ArgumentParser, suppress_defaults: bool = False):
    p.add_argument(
        "--assets",
        default=None,
        help="Comma-separated symbols, e.g. BTCUSDT,ETHUSDT (Binance) or BTC-USD (Coinbase)",
    )
    p.add_argument(
        "--exchange",
        default="binance",
        help=(
            "Exchange to stream from: binance (default), binance_futures, "
            "coinbase, okx, okx_swap, kraken, bybit, or bybit_linear"
        ),
    )
    p.add_argument(
        "--exchanges",
        default=None,
        metavar="SPEC",
        help=(
            "Stream multiple exchanges in one process/event loop. Format: "
            "'exchange:assets;exchange:assets', e.g. "
            "'binance:BTCUSDT,ETHUSDT;kraken:BTC/USD;okx:BTC-USDT'. "
            "Overrides --exchange/--assets when given."
        ),
    )
    p.add_argument(
        "--verify-checksums",
        action="store_true",
        help=(
            "Maintain a live order-book mirror and verify it against the "
            "exchange-supplied checksum where supported (currently Kraken "
            "only). Mismatches are logged and written to a checksums table. "
            "Off by default."
        ),
    )
    p.add_argument(
        "--no-gap-detection",
        action="store_true",
        help=(
            "Disable sequence-gap detection (on by default). Only "
            "meaningful for exchanges with real sequence numbers "
            "(currently binance, binance_futures, bybit, bybit_linear, okx, okx_swap)."
        ),
    )
    p.add_argument(
        "--no-gap-resync",
        action="store_true",
        help=(
            "When a gap is detected, don't automatically re-fetch a fresh "
            "snapshot (resync is on by default, and only applies to "
            "exchanges with a REST snapshot endpoint)."
        ),
    )
    p.add_argument(
        "--checkpoint-interval",
        type=int,
        default=0,
        metavar="SECONDS",
        help=(
            "Also save each full order book every this many seconds (3600 = "
            "every hour) to a checkpoints table. Off by default."
        ),
    )
    p.add_argument(
        "--maintenance-interval",
        type=int,
        default=0,
        metavar="SECONDS",
        help=(
            "Every this many seconds, read the maintenance announced by Kraken "
            "and OKX and save it to a maintenance table. Off by default."
        ),
    )
    p.add_argument(
        "--book-ticker",
        action="store_true",
        help=(
            "Also capture the native best bid/offer stream (bookTicker) into a "
            "book_ticker table. Binance and Binance Futures only. High volume. "
            "Off by default."
        ),
    )
    p.add_argument(
        "--keep-raw",
        action="store_true",
        help=(
            "Also store every WebSocket message exactly as received, with "
            "receive time and order, in a raw table. Storage-heavy. Off by default."
        ),
    )
    p.add_argument(
        "--output",
        choices=["local", "gcs"],
        default="local",
        help="Output target (default: local)",
    )
    p.add_argument(
        "--output-dir",
        default="./lob_data",
        help="Base directory for local output (default: ./lob_data)",
    )
    p.add_argument(
        "--bucket",
        default=None,
        help=(
            "GCS bucket name. If omitted, uses bucket saved by `setup`. "
            "Required when --output=gcs and no saved config exists."
        ),
    )
    p.add_argument(
        "--credentials",
        default=None,
        metavar="PATH",
        help=(
            "Path to GCS service account JSON key. "
            "If omitted, uses path saved by `setup` or GOOGLE_APPLICATION_CREDENTIALS."
        ),
    )
    p.add_argument(
        "--fallback-dir",
        default="./lob_fallback",
        help="Local fallback directory for failed GCS uploads (default: ./lob_fallback)",
    )
    p.add_argument(
        "--flush-interval",
        type=int,
        default=300,
        help="Seconds between buffer flushes (default: 300)",
    )
    p.add_argument(
        "--log-dir",
        default="./logs",
        help="Directory for rotating log files (default: ./logs)",
    )
    if suppress_defaults:
        for action in p._actions:
            if action.dest != "help":
                action.default = argparse.SUPPRESS


def _parse_exchanges_spec(spec: str) -> list:
    """
    Parse '--exchanges' syntax: 'exchange:asset1,asset2;exchange2:asset1'.
    Returns [{"exchange": str, "assets": [str, ...]}, ...].
    """
    entries = []
    for block in spec.split(";"):
        block = block.strip()
        if not block:
            continue
        if ":" not in block:
            print(
                f"Error: invalid --exchanges entry '{block}'. "
                f"Expected 'exchange:asset1,asset2'.",
                file=sys.stderr,
            )
            sys.exit(1)
        exch_name, assets_str = block.split(":", 1)
        exch_name = exch_name.strip()
        assets = [a.strip() for a in assets_str.split(",") if a.strip()]
        if not exch_name or not assets:
            print(
                f"Error: invalid --exchanges entry '{block}'. "
                f"Both exchange and at least one asset are required.",
                file=sys.stderr,
            )
            sys.exit(1)
        entries.append({"exchange": exch_name, "assets": assets})
    if not entries:
        print("Error: --exchanges must contain at least one entry.", file=sys.stderr)
        sys.exit(1)
    return entries


def _run_stream(args):
    exchanges_spec = getattr(args, "exchanges", None)

    if exchanges_spec:
        exchanges = _parse_exchanges_spec(exchanges_spec)
        assets = None
    else:
        if not getattr(args, "assets", None):
            print(
                "Error: --assets is required (or use --exchanges for multiple exchanges).\n"
                "Example: crypto-lob-stream --assets BTCUSDT,ETHUSDT",
                file=sys.stderr,
            )
            sys.exit(1)
        assets = [a.strip() for a in args.assets.split(",") if a.strip()]
        if not assets:
            print("Error: --assets must contain at least one symbol.", file=sys.stderr)
            sys.exit(1)
        exchanges = None

    # Resolve GCS settings
    bucket = getattr(args, "bucket", None) or get_saved_bucket()
    credentials = getattr(args, "credentials", None)

    if args.output == "gcs":
        if not bucket:
            print(
                "Error: no GCS bucket specified.\n"
                "Either run `crypto-lob-stream setup` first, "
                "or pass --bucket YOUR_BUCKET_NAME.",
                file=sys.stderr,
            )
            sys.exit(1)
        # Apply credentials (explicit flag > env var > saved config)
        try:
            apply_credentials(credentials)
        except FileNotFoundError as e:
            print(f"Error: {e}", file=sys.stderr)
            sys.exit(1)

    try:
        streamer = LOBStreamer(
            assets=assets,
            exchange=getattr(args, "exchange", "binance"),
            exchanges=exchanges,
            output=args.output,
            output_dir=args.output_dir,
            bucket=bucket,
            fallback_dir=args.fallback_dir,
            flush_interval=args.flush_interval,
            log_dir=args.log_dir,
            detect_gaps=not getattr(args, "no_gap_detection", False),
            resync_on_gap=not getattr(args, "no_gap_resync", False),
            verify_checksums=getattr(args, "verify_checksums", False),
            book_ticker=getattr(args, "book_ticker", False),
            keep_raw=getattr(args, "keep_raw", False),
            checkpoint_interval=getattr(args, "checkpoint_interval", 0),
            maintenance_interval=getattr(args, "maintenance_interval", 0),
        )
    except ValueError as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
    streamer.run()


if __name__ == "__main__":
    main()