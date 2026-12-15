"""Single source of truth for the microstructure formulas.

Each function takes already-aggregated inputs for ONE window and returns one
number. ``maic.features.build`` computes the same quantities vectorised with
polars; ``tests/test_features.py::test_vectorised_features_match_formulas`` checks the two agree, and the live
inference system uses these functions directly.

Definitions (these are what the paper must say -- bug B7):

    OFI        (V_buy - V_sell) / (V_buy + V_sell)                       in [-1, 1]
    TCI        Trade COUNT imbalance: (N_buy - N_sell) / (N_buy + N_sell) in [-1, 1]
               (v1's paper wrongly called this a Herfindahl index)
    size_HHI   Herfindahl of trade sizes: sum(q_i^2) / (sum q_i)^2        in (0, 1]
    intensity  trades per second: N / window_seconds
    RV         sqrt(sum r_i^2), r_i = trade-to-trade log return (clipped)
    ILLIQ      path illiquidity: sum |r_i| / V   (v1's paper wrote |r_t| / V_t)
    VWAP_dev   (close - VWAP) / VWAP
    Kyle λ     OLS slope of bar log-return on bar signed volume within the window
               (scale-free because it uses log returns, so pooled assets are comparable)

Buyer-initiated trade = ``is_buyer_maker == False`` (Binance convention).
"""

from __future__ import annotations

import numpy as np

EPSILON = 1e-8


def ofi(v_buy: float, v_sell: float) -> float:
    return float((v_buy - v_sell) / (v_buy + v_sell + EPSILON))


def tci(n_buy: float, n_sell: float) -> float:
    return float((n_buy - n_sell) / (n_buy + n_sell + EPSILON))


def size_hhi(sum_sq_qty: float, sum_qty: float) -> float:
    return float(sum_sq_qty / (sum_qty ** 2 + EPSILON))


def intensity(n_total: float, window_seconds: float) -> float:
    return float(n_total / max(window_seconds, 1))


def vwap(quote_volume: float, volume: float) -> float:
    return float(quote_volume / (volume + EPSILON))


def vwap_deviation(price: float, vwap_value: float) -> float:
    return float((price - vwap_value) / (vwap_value + EPSILON))


def illiq(abs_log_ret_sum: float, volume: float) -> float:
    return float(abs_log_ret_sum / (volume + EPSILON))


def realized_volatility(sum_sq_log_ret: float) -> float:
    return float(np.sqrt(max(sum_sq_log_ret, 0.0)))


def clip_log_return(log_ret: np.ndarray, bound: float = 0.5) -> np.ndarray:
    return np.clip(log_ret, -bound, bound)


def kyle_lambda(ret_bars: np.ndarray, sv_bars: np.ndarray) -> float:
    """OLS slope of bar log-returns on bar signed volume (population moments)."""
    r = np.asarray(ret_bars, dtype=float)
    s = np.asarray(sv_bars, dtype=float)
    if len(r) < 2:
        return 0.0
    var_s = s.var()
    if var_s <= EPSILON:
        return 0.0
    return float(((r * s).mean() - r.mean() * s.mean()) / var_s)
