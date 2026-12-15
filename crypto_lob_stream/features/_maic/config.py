"""Experiment configuration.

Every number that used to be hard-coded in a script (bar size, embargo,
horizon, warning threshold...) lives here, so changing it in one YAML file
changes it everywhere. Time quantities are stored in SECONDS or MINUTES,
never in rows -- converting to rows happens in ``maic.timegrid`` using
``bar_seconds``. That rule is what fixes bug B1.
"""

from __future__ import annotations

from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Any

import yaml

ASSETS = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]

# v1 sampling windows, kept only so the v1 design can be rerun for comparison (Phase 2).
V1_WINDOWS = [
    ("2020-02", "2020-07"),
    ("2020-11", "2021-05"),
    ("2021-11", "2022-05"),
    ("2022-11", "2023-04"),
    ("2024-07", "2024-12"),
]

# Rolling feature windows, in seconds. Names in the output use these values.
DEFAULT_FEATURE_WINDOWS_S = (10, 60, 300)


@dataclass
class FeatureConfig:
    bar_seconds: int = 10
    windows_s: tuple[int, ...] = DEFAULT_FEATURE_WINDOWS_S
    log_return_clip: float = 0.5
    include_size_hhi: bool = True
    # order-book rebuild (see features/book_fast.py)
    book_heal_seconds: float = 600.0   # after a lost message, distrust the book this long, then trust it again
    book_repair: bool = True           # remove phantom levels when the book is crossed


@dataclass
class EventConfig:
    """Causal stress-event definition (v2 target). Filled in by the [DECISION] card."""
    measure: str = "book_depth_2bps_min"   # column that defines stress
    direction: str = "below"             # "below": stress = measure under its low quantile (depth)
                                         # "above": stress = measure over its high quantile (spread)
    quantile: float = 0.01               # threshold = rolling past-only quantile
    lookback_minutes: int = 7 * 24 * 60  # history used to compute the threshold
    min_duration_minutes: int = 2        # measure must stay past the threshold this long
    cooldown_minutes: int = 60           # gap needed before a new event can start
    horizon_minutes: int = 30            # target = an event STARTS within (t, t+h]


@dataclass
class SplitConfig:
    # Each fold = (train_start, train_end, test_start, test_end), ISO dates, UTC.
    folds: list[tuple[str, str, str, str]] = field(default_factory=list)
    embargo_minutes: int = 60


@dataclass
class ModelConfig:
    name: str = "xgboost"
    params: dict[str, Any] = field(default_factory=dict)
    seed: int = 42


@dataclass
class ExperimentConfig:
    name: str = "experiment"
    assets: list[str] = field(default_factory=lambda: list(ASSETS))
    data_root: str = "data"              # local folder or gs://bucket/prefix
    features_dir: str = "features"
    labels_dir: str = "labels"
    events_dir: str = "events"
    feature_line_labels_dir: str = "labels"   # whose stress line the "depth vs line" input uses
    results_dir: str = "results"
    label_column: str = "target"         # column in the labels table to predict
    feature_columns: list[str] | None = None   # None = all numeric features except banned ones
    drop_feature_prefixes: list[str] = field(default_factory=lambda: ["VWAP_"])  # B7: no price levels
    features: FeatureConfig = field(default_factory=FeatureConfig)
    events: EventConfig = field(default_factory=EventConfig)
    split: SplitConfig = field(default_factory=SplitConfig)
    model: ModelConfig = field(default_factory=ModelConfig)
    warning_threshold: float = 0.5
    validation_days: int = 30          # last training month: picks the model's warning cut
    warning_min_minutes: float = 0.0     # warning must hold this long before it counts
    # Which inputs the model sees: any of "trade", "book". Ignored if feature_columns is set.
    feature_groups: list[str] = field(default_factory=lambda: ["trade", "book"])
    # Lock box: rows from these venues are dropped unless unlock_holdout is true.
    holdout_venues: list[str] = field(default_factory=lambda: ["okx"])
    unlock_holdout: bool = False
    # Lock-box tests: train only on these venues / score only these venues (None = all loaded).
    train_venues: list[str] | None = None
    test_venues: list[str] | None = None
    # Simple rules scored next to the model: each is [column, "above"|"below"].
    baseline_rules: list[list[str]] = field(default_factory=list)
    # Score baselines to run (see maic/baselines.py); [] = only the old 0/1 rules.
    baselines: list[str] = field(default_factory=list)
    # New York clock windows where stress is scheduled (maic/calendar.py);
    # results are also reported on rows whose horizon avoids them.
    scheduled_windows: list[list[str]] | None = None
    # Robustness targets: name -> changes to `events` (+ optional source: side_bars,
    # adjust: clock). Each is written to labels_{name}/ and events_{name}/.
    label_variants: dict[str, dict] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


def _build(cls, data: dict | None):
    data = dict(data or {})
    if "windows_s" in data:
        data["windows_s"] = tuple(data["windows_s"])
    if "folds" in data:
        data["folds"] = [tuple(f) for f in data["folds"]]
    return cls(**data)


def _deep_merge(base: dict, over: dict) -> dict:
    out = dict(base)
    for k, v in over.items():
        out[k] = _deep_merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out


def read_config_dict(path: str | Path) -> dict:
    """YAML -> dict, following ``extends: other.yaml`` (path relative to this file).
    The child only lists what differs from its parent."""
    path = Path(path)
    raw = yaml.safe_load(path.read_text()) or {}
    parent = raw.pop("extends", None)
    if parent:
        raw = _deep_merge(read_config_dict(path.parent / parent), raw)
    return raw


def load_config(path: str | Path) -> ExperimentConfig:
    raw = read_config_dict(path)
    return ExperimentConfig(
        **{k: v for k, v in raw.items() if k not in {"features", "events", "split", "model"}},
        features=_build(FeatureConfig, raw.get("features")),
        events=_build(EventConfig, raw.get("events")),
        split=_build(SplitConfig, raw.get("split")),
        model=_build(ModelConfig, raw.get("model")),
    )
