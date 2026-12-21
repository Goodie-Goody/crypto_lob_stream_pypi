"""Compiled replay for the extra order-book columns (see ``extra``).

Follows the same rules as MAIC's replay (``_maic/features/book_fast.py``): message
chaining, distrusting the book for a while after a lost message, and removing
phantom levels when the book is crossed. It differs in keeping each side sorted,
which makes the best levels, order-flow imbalance and walking the book cheap.

Each side is three arrays (key, quantity, time last changed) with the best level
LAST. key = price for bids and -price for asks, so both sides sort the same way.
"""

from __future__ import annotations

import numpy as np
from numba import njit

NONE = -1
LEVELS = (1, 5, 10)
SIZES = (10_000.0, 100_000.0, 500_000.0)
BANDS = (2.0, 5.0, 10.0)
TOP = 10
# st (int64): valid, last id, has previous row, its time/type/id, skip, heal until, gaps, bids, asks, top known
(VALID, LAST, HASPREV, P_T, P_ET, P_ID, SKIP, HEAL, GAPS, NB, NA, TOPOK) = range(12)
N_ST = 12
SUMS = ["ofi_1", "ofi_5", "ofi_10", "bid_added", "bid_removed", "ask_added", "ask_removed"]
SAMPLES = (["mid", "micro_bps"] + [f"imb_{k}" for k in LEVELS] + [f"size_{k}" for k in LEVELS]
           + [f"{s}_{int(b)}" for b in BANDS for s in ("bid", "ask")]
           + [f"slip_{s}_{int(n // 1000)}k" for n in SIZES for s in ("buy", "sell")])


@njit(cache=True)
def _find(key, n, k):
    lo, hi = 0, n
    while lo < hi:
        m = (lo + hi) >> 1
        if key[m] < k:
            lo = m + 1
        else:
            hi = m
    return lo


@njit(cache=True)
def _set(key, qty, tim, n, k, q, t):
    """Set one level (q = 0 removes it). Returns (new count, change in size)."""
    i = _find(key, n, k)
    if i < n and key[i] == k:
        old = qty[i]
        if q == 0.0:
            for j in range(i, n - 1):
                key[j] = key[j + 1]
                qty[j] = qty[j + 1]
                tim[j] = tim[j + 1]
            return n - 1, -old
        qty[i] = q
        tim[i] = t
        return n, q - old
    if q == 0.0:
        return n, 0.0
    for j in range(n, i, -1):
        key[j] = key[j - 1]
        qty[j] = qty[j - 1]
        tim[j] = tim[j - 1]
    key[i] = k
    qty[i] = q
    tim[i] = t
    return n + 1, q


@njit(cache=True)
def _remember(bk, bq, nb, ak, aq, na, top):
    for m in range(TOP):
        top[0, m] = bk[nb - 1 - m] if m < nb else np.nan
        top[1, m] = bq[nb - 1 - m] if m < nb else np.nan
        top[2, m] = ak[na - 1 - m] if m < na else np.nan
        top[3, m] = aq[na - 1 - m] if m < na else np.nan


@njit(cache=True)
def _end_message(bk, bq, ak, aq, st, top, acc, mids, nm, t):
    """Order-flow imbalance between the book before and after one message
    (Cont, Kukanov & Stoikov 2014, applied to each of the best 10 levels)."""
    nb, na = st[NB], st[NA]
    if nb == 0 or na == 0:
        st[TOPOK] = 0
        if nm == 0 or not np.isnan(mids[nm - 1, 1]):  # one side empty: no mid until both are back
                                                      # (also first in a replay: ends the one carried in)
            mids[nm, 0] = t
            mids[nm, 1] = np.nan
            nm += 1
        return nm
    mid = (bk[nb - 1] - ak[na - 1]) / 2.0
    # Trades are priced against these mids, so only a book that can be trusted gives one:
    # not after a lost message (invalid, or still healing) and not crossed. Otherwise a NaN
    # is recorded, so a trade then gets no mid rather than a wrong or stale one.
    usable = st[VALID] == 1 and (st[HEAL] == NONE or t >= st[HEAL]) and bk[nb - 1] < -ak[na - 1]
    if not usable:
        mid = np.nan
    prev_nan = nm > 0 and np.isnan(mids[nm - 1, 1])
    if nm == 0 or (np.isnan(mid) and not prev_nan) or (not np.isnan(mid) and (prev_nan or mids[nm - 1, 1] != mid)):
        mids[nm, 0] = t
        mids[nm, 1] = mid
        nm += 1
    if not usable:
        mid = (bk[nb - 1] - ak[na - 1]) / 2.0          # order flow is still counted in quote
    if st[TOPOK] == 1 and st[VALID] == 1:
        e = 0.0
        for m in range(TOP):
            if m < nb and not np.isnan(top[0, m]):
                k, k0 = bk[nb - 1 - m], top[0, m]
                if k >= k0:
                    e += bq[nb - 1 - m]
                if k <= k0:
                    e -= top[1, m]
            if m < na and not np.isnan(top[2, m]):
                k, k0 = ak[na - 1 - m], top[2, m]     # a higher key is a lower, better ask
                if k >= k0:
                    e -= aq[na - 1 - m]
                if k <= k0:
                    e += top[3, m]
            if m == 0:
                acc[0] += e * mid
            if m == 4:
                acc[1] += e * mid
            if m == 9:
                acc[2] += e * mid
    _remember(bk, bq, nb, ak, aq, na, top)
    st[TOPOK] = 1 if st[VALID] == 1 else 0     # no order flow against a book that lost a message
    return nm


@njit(cache=True)
def _heal_over(bk, ak, st, mids, nm, upto):
    """Healing that ends between messages gives a trusted mid back when it ends, not at
    the next message (a trade in between would get no mid). Only after a NaN that was
    recorded while healing, and only if the book is still two-sided and not crossed."""
    h = st[HEAL]
    if h == NONE or h > upto or nm == 0 or not np.isnan(mids[nm - 1, 1]) or mids[nm - 1, 0] >= h:
        return nm
    nb, na = st[NB], st[NA]
    if st[VALID] != 1 or nb == 0 or na == 0 or bk[nb - 1] >= -ak[na - 1]:
        return nm
    mids[nm, 0] = h
    mids[nm, 1] = (bk[nb - 1] - ak[na - 1]) / 2.0
    return nm + 1


@njit(cache=True)
def _walk(key, qty, n, notional, sign):
    """Average price of a market order worth ``notional``; nan if the book is too thin."""
    left, base = notional, 0.0
    for i in range(n - 1, -1, -1):
        p = key[i] * sign
        v = p * qty[i]
        if v >= left:
            return notional / (base + left / p)
        left -= v
        base += qty[i]
    return np.nan


@njit(cache=True)
def _sample(bk, bq, bt, ak, aq, at, st, top, acc, out, ok, j, t, sizes, bands, repair):
    for c in range(7):                         # flows since the previous sample
        out[j, c] = acc[c]
        acc[c] = 0.0
    ok[j] = False
    if st[VALID] != 1 or st[NB] == 0 or st[NA] == 0:
        return
    if repair:
        fixed = False
        while st[NB] > 0 and st[NA] > 0 and bk[st[NB] - 1] >= -ak[st[NA] - 1]:
            if bt[st[NB] - 1] <= at[st[NA] - 1]:
                st[NB] -= 1
            else:
                st[NA] -= 1
            fixed = True
        if fixed:                              # a repair is not order flow
            _remember(bk, bq, st[NB], ak, aq, st[NA], top)
    nb, na = st[NB], st[NA]
    if nb == 0 or na == 0 or (st[HEAL] != NONE and t < st[HEAL]):
        return
    ok[j] = True
    bb, ba = bk[nb - 1], -ak[na - 1]
    mid = (bb + ba) / 2.0
    c = 7
    out[j, c] = mid
    b1, a1 = bq[nb - 1], aq[na - 1]
    out[j, c + 1] = ((b1 * ba + a1 * bb) / (b1 + a1) - mid) / mid * 1e4
    sb = sa = 0.0
    h = 0
    for m in range(TOP):
        if m < nb:
            sb += bq[nb - 1 - m]
        if m < na:
            sa += aq[na - 1 - m]
        if m == 0 or m == 4 or m == 9:
            if nb > m and na > m:
                out[j, c + 2 + h] = (sb - sa) / (sb + sa)
                out[j, c + 5 + h] = (sb + sa) / 2.0 * mid
            h += 1
    c += 8
    for s in range(2):
        key, qty, n = (bk, bq, nb) if s == 0 else (ak, aq, na)
        sign = 1.0 if s == 0 else -1.0
        reach = abs(mid - key[0] * sign) / mid * 1e4
        tot, i = 0.0, n - 1
        for b in range(bands.shape[0]):
            edge = mid * (1.0 - sign * bands[b] / 1e4) * sign
            while i >= 0 and key[i] >= edge:
                tot += key[i] * sign * qty[i]
                i -= 1
            if reach >= bands[b]:
                out[j, c + 2 * b + s] = tot
    c += 2 * bands.shape[0]
    for k in range(sizes.shape[0]):
        out[j, c + 2 * k] = (_walk(ak, aq, na, sizes[k], -1.0) / mid - 1.0) * 1e4
        out[j, c + 2 * k + 1] = (1.0 - _walk(bk, bq, nb, sizes[k], 1.0) / mid) * 1e4


@njit(cache=True)
def replay(t, et, side, price, qty, first, final, prevf, bk, bq, bt, ak, aq, at, st, top, acc,
           next_t, step, t_end, out, ok, mids, nm0, sizes, bands, heal_us, repair, chain_mode):
    """Apply rows in file order, sampling every ``step``. Returns (samples, mids written).
    ``nm0``: mids already in ``mids`` (the last one of the replay before, so that healing
    which ends early in this one can follow on from it)."""
    j = 0
    nm = nm0
    open_msg = False
    for i in range(t.shape[0]):
        ti = t[i]
        same = st[HASPREV] == 1 and st[P_T] == ti and st[P_ET] == et[i] and st[P_ID] == final[i]
        if not same and open_msg:
            nm = _end_message(bk, bq, ak, aq, st, top, acc, mids, nm, st[P_T])
            open_msg = False
        if not same:
            nm = _heal_over(bk, ak, st, mids, nm, ti)
        while next_t <= ti and next_t < t_end:
            _sample(bk, bq, bt, ak, aq, at, st, top, acc, out, ok, j, next_t, sizes, bands, repair)
            j += 1
            next_t += step
        if not same:
            st[SKIP] = 0
            if et[i] == 1:
                st[NB] = st[NA] = 0
                st[VALID] = 1
                st[HEAL] = NONE
                st[TOPOK] = 0
            else:
                last = st[LAST]
                if final[i] != NONE and last != NONE and final[i] <= last:
                    st[SKIP] = 1
                elif st[VALID] == 1 and last != NONE:
                    if chain_mode == 1:
                        gap = final[i] != NONE and final[i] != last + 1
                    else:
                        gap = (prevf[i] != NONE and prevf[i] != last) or \
                              (prevf[i] == NONE and first[i] != NONE and first[i] > last + 1)
                    if gap:
                        st[GAPS] += 1
                        if heal_us > 0:
                            st[HEAL] = ti + heal_us
                        else:
                            st[VALID] = 0
            if final[i] != NONE and st[SKIP] == 0:
                st[LAST] = final[i]
            st[HASPREV] = 1
            st[P_T] = ti
            st[P_ET] = et[i]
            st[P_ID] = final[i]
        if st[SKIP] == 1:
            continue
        open_msg = True
        if side[i] == 1:
            st[NB], d = _set(bk, bq, bt, st[NB], price[i], qty[i], ti)
            edge, k, c = top[0, TOP - 1], price[i], 3
        else:
            st[NA], d = _set(ak, aq, at, st[NA], -price[i], qty[i], ti)
            edge, k, c = top[2, TOP - 1], -price[i], 5
        # among the best 10 levels as they stood before this message (of a book that can be trusted)
        if st[TOPOK] == 1 and st[VALID] == 1 and (np.isnan(edge) or k >= edge):
            if d > 0:
                acc[c] += d * price[i]
            else:
                acc[c + 1] -= d * price[i]
    if open_msg:
        nm = _end_message(bk, bq, ak, aq, st, top, acc, mids, nm, st[P_T])
    nm = _heal_over(bk, ak, st, mids, nm, t_end)
    while next_t < t_end:
        _sample(bk, bq, bt, ak, aq, at, st, top, acc, out, ok, j, next_t, sizes, bands, repair)
        j += 1
        next_t += step
    return j, nm
