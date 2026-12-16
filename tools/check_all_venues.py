"""Build features from a real capture for every exchange and judge the result.

    python tools/check_all_venues.py --src CAPTURE --out WORK --start 2026-12-13 --end 2026-12-13

CAPTURE holds depth/, snapshots/, trades/ ... (for the Hugging Face dataset, its v2/
folder). One day before --start is used to warm up. Series run one at a time. Prints
one line per series and writes WORK/check.csv. PROBLEM lines say what failed:

  book valid < 90% of seconds; crossed > 1%; mid more than 5 bps from the last trade
  (median); minute returns that do not move with the same coin on Binance spot
  (correlation < 0.8); order-book OFI that does not rise and fall with the price in the
  same minute (correlation < 0.2); for perpetuals, no open interest or funding.

It also reports how often depth within 2 bps could be measured at all: Kraken
records 25 levels, which may not reach 2 bps from the mid."""
import argparse
import sys
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from crypto_lob_stream.export import run_export
from crypto_lob_stream.features import build_features, read_features
from crypto_lob_stream.venues import PERPS, expand_series

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--src", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--start", required=True, type=date.fromisoformat)
ap.add_argument("--end", required=True, type=date.fromisoformat)
ap.add_argument("--series", nargs="+", default=["all"])
a = ap.parse_args()


def coin(s):
    sym = s.partition(".")[2].replace("-", "")
    return sym[:-4] if sym.endswith(("USDT", "USDC")) else sym[:-3]


def mean(f, c):
    return f[c].cast(pl.Float64).mean() if c in f.columns else None


series = expand_series(a.series, a.src)
rows, feats = [], {}
for s in series:
    row = {"series": s, "problems": ""}
    rows.append(row)
    try:
        st = run_export(a.src, a.out, [s], a.start - timedelta(days=1), a.end, 1)[0]
        res = build_features(a.out, a.out, [s], a.start, a.end, overwrite=True, log=None)
    except Exception as e:  # noqa: BLE001 - judge the other series too
        row["problems"] = f"{type(e).__name__}: {e}"
        continue
    bad = [r for r in res if r["status"] != "ok"]
    if bad:
        row["problems"] = f"{bad[0]['status']}: {bad[0].get('detail', '')[:200]}"
        continue
    f = feats[s] = read_features(a.out, s)
    gap = f["qc_mid_trade_gap_bps"].median() if "qc_mid_trade_gap_bps" in f.columns else None
    row.update(minutes=f.height, valid=mean(f, "qc_book_valid_frac"), crossed=mean(f, "qc_book_crossed_frac"),
               mid_gap_bps=gap, spread_bps=f["book_spread_bps_mean"].median() if "book_spread_bps_mean" in f.columns else None,
               depth2_usd=f["book_depth_2bps_mean"].median() if "book_depth_2bps_mean" in f.columns else None,
               depth2_measured=mean(f, "qc_book_depth_2bps_coverage"),
               ofi_vs_return=f.select(pl.corr("ofi_book_l5_60s", "mid_ret_60s")).item(),
               slip100k_bps=f["slip_buy_100k_bps_mean"].median(), slip100k_known=mean(f, "qc_slip_100k_coverage"),
               slip500k_known=mean(f, "qc_slip_500k_coverage"), eff_spread=f["eff_spread_bps"].median(),
               outage_s=f["qc_book_outage_s"].sum() if "qc_book_outage_s" in f.columns else None,
               contract=st.get("contract_size"), not_trades=st.get("not_trades_dropped"),
               repeats=st.get("repeated_trades_dropped"), peak_mb=res[-1].get("pid_rss_mb"),
               build_s=sum(r["seconds"] for r in res))
    p = []
    if not row["valid"] or row["valid"] < 0.9:
        p.append("book valid < 90%")
    if row["crossed"] and row["crossed"] > 0.01:
        p.append("book crossed > 1%")
    if gap is None or gap > 5:
        p.append("mid far from trades")
    if row["ofi_vs_return"] is None or not row["ofi_vs_return"] >= 0.2:
        p.append("order-book OFI does not move with price")
    if s.partition(".")[0] in PERPS:
        row.update(oi_usd=f["oi_quote"].median(), funding_known=1 - f["funding_rate"].null_count() / f.height,
                   liq_known=mean(f, "qc_liq_known"), liq_usd=f["liq_long_quote"].sum() + f["liq_short_quote"].sum())
        if row["oi_usd"] is None:
            p.append("no open interest")
        if row["funding_known"] < 0.5:
            p.append(f"funding known only {row['funding_known']:.0%} of minutes")
    row["problems"] = "; ".join(p)

for row in rows:
    f, ref = feats.get(row["series"]), feats.get(f"binance.{coin(row['series'])}USDT")
    if f is not None and ref is not None and f is not ref:
        j = f.select("time", "ret_bar").join(ref.select("time", pl.col("ret_bar").alias("r")), on="time")
        row["corr_binance"] = j.select(pl.corr("ret_bar", "r")).item()
        if row["corr_binance"] is None or not row["corr_binance"] >= 0.8:
            row["problems"] = "; ".join(x for x in (row["problems"], "returns do not follow Binance spot") if x)

t = pl.DataFrame(rows, infer_schema_length=None)
Path(a.out).mkdir(parents=True, exist_ok=True)
t.write_csv(Path(a.out) / "check.csv")


def show(v):
    return "-" if v is None else f"{v:,.0f}" if isinstance(v, (int, float)) and abs(v) >= 1000 else \
        f"{v:.3g}" if isinstance(v, float) else str(v)


print()
for r in rows:
    print(f"{'PROBLEM' if r['problems'] else 'ok':8s}{r['series']:26s}" +
          "  ".join(f"{k}={show(v)}" for k, v in r.items() if k not in ("series", "problems") and v is not None))
    if r["problems"]:
        print(f"{'':8s}  -> {r['problems']}")
print(f"\n{sum(not r['problems'] for r in rows)} of {len(rows)} series ok. Table: {a.out}/check.csv")
sys.exit(any(r["problems"] for r in rows))
