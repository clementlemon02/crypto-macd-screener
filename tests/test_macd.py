"""Correctness tests for the MACD kernel.

These run with no infrastructure — pure Python — and guard the one piece of math
the entire pipeline depends on. The most important test is
``test_batch_matches_incremental``: it proves the Polars-batch path and the
Spark-streaming path (which share :mod:`macd_screener.core`) compute identical
results, i.e. no batch/stream skew.
"""

from __future__ import annotations

import math
import random

import pytest

from macd_screener.core import (
    BEARISH,
    BULLISH,
    IncrementalMACD,
    detect_signals,
    ema,
    macd,
)


def _approx(a, b, tol=1e-9):
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=0, abs_tol=tol)


# --------------------------------------------------------------------------- #
# EMA                                                                          #
# --------------------------------------------------------------------------- #
def test_ema_warmup_is_none():
    out = ema([1, 2, 3, 4, 5], period=3)
    assert out[0] is None and out[1] is None
    assert out[2] is not None  # seed lands at index period-1


def test_ema_seed_is_simple_average():
    out = ema([2, 4, 6, 8], period=3)
    # seed = mean(2,4,6) = 4.0 at index 2
    assert _approx(out[2], 4.0)


def test_ema_constant_series_is_constant():
    out = ema([7.0] * 50, period=12)
    for v in out[11:]:
        assert _approx(v, 7.0)


def test_ema_known_recursive_value():
    # period=3 -> alpha = 0.5; seed at idx2 = mean(1,2,3)=2.0
    # idx3 = 4*0.5 + 2.0*0.5 = 3.0
    out = ema([1, 2, 3, 4], period=3)
    assert _approx(out[3], 3.0)


# --------------------------------------------------------------------------- #
# MACD                                                                         #
# --------------------------------------------------------------------------- #
def test_macd_warmup_windows():
    closes = list(range(1, 60))
    macd_line, signal_line, hist = macd(closes)
    # macd_line defined from slow-1 = 25
    assert all(m is None for m in macd_line[:25])
    assert macd_line[25] is not None
    # signal defined from slow-1 + signal-1 = 25 + 8 = 33
    assert all(s is None for s in signal_line[:33])
    assert signal_line[33] is not None
    assert hist[33] is not None


def test_macd_rejects_bad_periods():
    with pytest.raises(ValueError):
        macd([1, 2, 3], fast=26, slow=12)


# --------------------------------------------------------------------------- #
# Batch <-> streaming consistency (the headline invariant)                     #
# --------------------------------------------------------------------------- #
def test_batch_matches_incremental():
    random.seed(1234)
    closes = [100.0]
    for _ in range(500):
        closes.append(closes[-1] * (1 + random.uniform(-0.02, 0.02)))

    macd_line, signal_line, hist = macd(closes)

    inc = IncrementalMACD()
    for i, c in enumerate(closes):
        m, s, h = inc.update(c)
        assert _approx(m, macd_line[i]), f"macd mismatch at {i}"
        assert _approx(s, signal_line[i]), f"signal mismatch at {i}"
        assert _approx(h, hist[i]), f"hist mismatch at {i}"


def test_incremental_state_roundtrip_resumes_identically():
    random.seed(99)
    closes = [50.0 + random.uniform(-1, 1) for _ in range(200)]

    full = IncrementalMACD()
    full_out = [full.update(c) for c in closes]

    # Feed half, serialise, restore, feed the rest — must match the full run.
    part = IncrementalMACD()
    for c in closes[:120]:
        part.update(c)
    resumed = IncrementalMACD.from_state(part.to_state())
    for i, c in enumerate(closes[120:], start=120):
        assert _approx(resumed.update(c)[0], full_out[i][0])


# --------------------------------------------------------------------------- #
# Signal detection                                                            #
# --------------------------------------------------------------------------- #
def test_synthetic_bullish_then_bearish_crossover():
    # Ramp down then up then down so the fast EMA crosses the signal both ways.
    closes = (
        [100 - i for i in range(40)]  # falling
        + [60 + i * 2 for i in range(40)]  # sharp rally -> bullish crossover
        + [140 - i * 2 for i in range(40)]  # sharp drop -> bearish crossover
    )
    macd_line, signal_line, _ = macd(closes)
    events = detect_signals(macd_line, signal_line)
    kinds = [k for _, k in events]
    assert BULLISH in kinds
    assert BEARISH in kinds
    # bullish must precede bearish given the shape
    first_bull = next(i for i, k in events if k == BULLISH)
    first_bear = next(i for i, k in events if k == BEARISH)
    assert first_bull < first_bear


def test_no_signal_during_warmup():
    closes = list(range(1, 20))  # shorter than warm-up window
    macd_line, signal_line, _ = macd(closes)
    assert detect_signals(macd_line, signal_line) == []


def test_from_history_seeds_warm_state():
    """A stream seeded from backfill must emit real MACD on its FIRST live candle.

    Without seeding the first ~34 candles are NULL (warm-up). This is what makes
    live signals trustworthy immediately after a restart.
    """
    random.seed(7)
    history = [100.0]
    for _ in range(200):
        history.append(history[-1] * (1 + random.uniform(-0.01, 0.01)))
    live = [history[-1] * 1.01, history[-1] * 0.99]

    # Cold start: first live candle is still in warm-up -> NULL.
    cold = IncrementalMACD()
    assert cold.update(live[0])[0] is None

    # Seeded from history: first live candle already yields a value...
    warm = IncrementalMACD.from_history(history)
    warm_macd, warm_signal, _ = warm.update(live[0])
    assert warm_macd is not None and warm_signal is not None

    # ...and it equals what a full batch run over history+live would produce.
    batch_macd, batch_signal, _ = macd(history + [live[0]])
    assert _approx(warm_macd, batch_macd[-1])
    assert _approx(warm_signal, batch_signal[-1])


def test_seeded_state_survives_serialisation():
    """The warm state must round-trip, since it is broadcast to Spark workers."""
    closes = [50.0 + (i % 5) for i in range(120)]
    warm = IncrementalMACD.from_history(closes)
    restored = IncrementalMACD.from_state(warm.to_state())
    assert _approx(restored.update(55.0)[0], IncrementalMACD.from_history(closes).update(55.0)[0])
