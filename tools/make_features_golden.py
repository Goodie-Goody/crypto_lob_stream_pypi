"""Make the golden fixture for crypto_lob_stream's feature test, using MAIC itself.

Run from a MAIC checkout (branch v2):  python make_golden.py MAIC_REPO OUT_DIR
Writes OUT_DIR/capture/... (a crypto-lob-stream capture, 6 hours of fake Binance data)
and OUT_DIR/expected_features.parquet (MAIC's features for it: converted with
pipeline/17_lobstream_to_raw.py, built with maic.data.feature_jobs.run_job, the
same calls pipeline/02_build_features.py makes)."""
import importlib.util
import json
import shutil
import subprocess
import sys
from argparse import Namespace
from dataclasses import asdict
from datetime import date
from pathlib import Path

repo, out = Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()
sys.path[:0] = [str(repo / "src"), str(repo)]
from maic.config import FeatureConfig
from maic.data.feature_jobs import feature_path, run_job, state_path
from tests.test_book import write_fake_store
from tests.test_lobstream_convert import write_as_lobstream

spec = importlib.util.spec_from_file_location("conv", repo / "pipeline" / "17_lobstream_to_raw.py")
conv = importlib.util.module_from_spec(spec); spec.loader.exec_module(conv)

HOURS = 6
shutil.rmtree(out, ignore_errors=True)
work = out.parent / (out.name + "_work"); shutil.rmtree(work, ignore_errors=True)
chft, cap, raw, data = (str(work / x) for x in ("chft", "cap", "raw", "data"))
write_fake_store(chft, hours=HOURS)
write_as_lobstream(chft, cap, HOURS)
conv.convert_series(Namespace(src=cap, dest=raw, start=date(2025, 6, 30), end=date(2025, 7, 1)), "binance.BTCUSDT")
cfg = FeatureConfig(bar_seconds=60, windows_s=(60, 300, 900))
sid, ym = "binance.BTCUSDT", "2025-07"
r = run_job({"sid": sid, "ym": ym, "first": "2025-07-01", "last": "2025-07-01", "raw_root": raw,
             "data_root": data, "out": feature_path(data, "features", sid, ym), "with_book": True,
             "features": {**asdict(cfg), "windows_s": list(cfg.windows_s)},
             "state_in": state_path(data, sid, "2025-06"), "state_out": state_path(data, sid, ym)})
assert r["status"] == "ok", r
out.mkdir(parents=True)
shutil.copytree(cap, out / "capture")
shutil.copy(feature_path(data, "features", sid, ym), out / "expected_features.parquet")
commit = subprocess.run(["git", "-C", str(repo), "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
(out / "SOURCE.json").write_text(json.dumps({"maic_commit": commit, "series": sid, "day": "2025-07-01",
                                             "hours": HOURS, "bars": r["quality"]["bars"]}, indent=1))
shutil.rmtree(work)
print("ok", r["quality"]["bars"], "bars")
