"""Record Bybit perpetuals and Kraken for a few minutes into a separate folder and check the result.

    python tools/check_recorder.py --out /tmp/rec --minutes 6

Opens its own connections; a recorder already running is not touched. Checks the
0.12.0 changes against the real exchanges: funding rows keep coming, the books
have the new depth, update ids chain without gaps, and Kraken's checksums match."""
import argparse
import subprocess
import sys
import time
from pathlib import Path

import pyarrow.parquet as pq

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--out", required=True)
ap.add_argument("--minutes", type=float, default=6)
a = ap.parse_args()
out = Path(a.out)
if out.exists() and any(out.iterdir()):
    sys.exit(f"{out} is not empty; give a new folder")
p = subprocess.Popen([sys.executable, "-m", "crypto_lob_stream.cli", "--exchanges", "bybit_linear:BTCUSDT,SOLUSDT;kraken:BTC/USD,DOGE/USD",
                      "--verify-checksums", "--flush-interval", "30", "--output-dir", str(out)])
time.sleep(a.minutes * 60)
p.send_signal(2)                                   # Ctrl+C: write what is left and stop
try:
    p.wait(60)
except subprocess.TimeoutExpired:
    p.kill()


def rows(table, venue, asset):
    files = sorted((out / table / venue / asset).glob("*.parquet"))
    return [r for f in files for r in pq.read_table(str(f)).to_pylist()]


bad = []
print()
for venue, asset, want in (("bybit_linear", "BTCUSDT", 200), ("bybit_linear", "SOLUSDT", 200),
                           ("kraken", "BTC/USD", 100), ("kraken", "DOGE/USD", 100)):
    snap, depth = rows("snapshots", venue, asset), rows("depth", venue, asset)
    last = [r for r in snap if r["timestamp_ms"] == snap[-1]["timestamp_ms"]] if snap else []
    bid = [r["price"] for r in last if r["side"] == "bid"]
    ask = [r["price"] for r in last if r["side"] == "ask"]
    reach = min(max(bid) - min(bid), max(ask) - min(ask)) / max(bid) * 1e4 if bid and ask else 0
    gaps, sums = len(rows("gaps", venue, asset)), len(rows("checksums", venue, asset))
    line = f"{venue} {asset}: snapshot {len(bid)}/{len(ask)} levels reaching {reach:.1f} bps, {len(depth):,} depth rows, {gaps} gaps"
    if len(bid) != want or len(ask) != want:
        bad.append(f"{venue} {asset}: expected {want} levels a side")
    if not depth:
        bad.append(f"{venue} {asset}: no depth updates")
    if gaps:
        bad.append(f"{venue} {asset}: {gaps} sequence gaps")
    if venue == "kraken":
        line += f", {sums} checksum mismatches"
        if sums:
            bad.append(f"{venue} {asset}: checksum mismatches")
    else:
        n = len(rows("funding", venue, asset))
        line += f", {n} funding rows ({n / a.minutes:.0f} a minute)"
        if n < 5 * a.minutes:
            bad.append(f"{venue} {asset}: too few funding rows")
    print(line)
print("\nALL GOOD" if not bad else "\nPROBLEMS\n  " + "\n  ".join(bad))
sys.exit(bool(bad))
