"""MACD computation kernel — the single source of truth for indicator math.

This module is intentionally dependency-free (pure Python) so it can be reused
unchanged in three places:

* the **Polars EOD batch** job (applied per symbol over a full history),
* the **Spark Structured Streaming** job (fed one candle at a time via
  ``applyInPandasWithState``), and
* the **unit tests** (as the golden reference).

Because the batch and streaming paths call the *same* code, they cannot drift —
which is exactly the "no train/serve skew" property the lakehouse design relies
on. ``test_macd.py`` asserts the batch and incremental APIs agree bit-for-bit.

Convention
----------
EMA uses the classic **SMA-seeded** initialisation (the TA-Lib / Wilder-adjacent
convention used by most charting tools): the first EMA value at index
``period - 1`` is the simple average of the first ``period`` closes; every value
after that is recursive. Indices before the seed are ``None`` (undefined), never
zero — emitting a signal there would be a lookahead/warm-up bug.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional, Union

# Default MACD parameters (fast EMA, slow EMA, signal EMA).
FAST_PERIOD = 12
SLOW_PERIOD = 26
SIGNAL_PERIOD = 9

# These aliases are evaluated at import time (unlike the string annotations), so
# they must use typing.Union — the Spark worker runs Python 3.9, where the
# ``float | int`` (PEP 604) syntax raises at runtime.
Number = Union[int, float]  # noqa: UP007  (runtime-evaluated; needs 3.9 compat)
OptFloat = Optional[float]  # noqa: UP045  (runtime-evaluated; needs 3.9 compat)


def ema(values: list[Number], period: int) -> list[OptFloat]:
    """SMA-seeded exponential moving average.

    Returns a list the same length as ``values`` where the first ``period - 1``
    entries are ``None`` (insufficient history) and the entry at index
    ``period - 1`` is the simple mean of ``values[:period]``.
    """
    if period <= 0:
        raise ValueError("period must be a positive integer")

    n = len(values)
    out: list[OptFloat] = [None] * n
    if n < period:
        return out

    alpha = 2.0 / (period + 1.0)
    seed = sum(values[:period]) / period
    out[period - 1] = seed
    prev = seed
    for i in range(period, n):
        prev = values[i] * alpha + prev * (1.0 - alpha)
        out[i] = prev
    return out


def macd(
    values: list[Number],
    fast: int = FAST_PERIOD,
    slow: int = SLOW_PERIOD,
    signal: int = SIGNAL_PERIOD,
) -> tuple[list[OptFloat], list[OptFloat], list[OptFloat]]:
    """Vectorised MACD over a full series.

    Returns ``(macd_line, signal_line, histogram)``, each a list aligned to
    ``values`` with ``None`` during the warm-up window.

    * ``macd_line = ema(fast) - ema(slow)`` (defined from index ``slow - 1``)
    * ``signal_line = ema(macd_line, signal)`` seeded only over the defined
      portion of ``macd_line`` (so the signal SMA seed lands at index
      ``slow - 1 + signal - 1``)
    * ``histogram = macd_line - signal_line``
    """
    if fast >= slow:
        raise ValueError("fast period must be strictly less than slow period")

    ema_fast = ema(values, fast)
    ema_slow = ema(values, slow)

    macd_line: list[OptFloat] = [
        (f - s) if (f is not None and s is not None) else None
        for f, s in zip(ema_fast, ema_slow)  # noqa: B905 (3.9 worker: no strict=)
    ]

    # Signal EMA runs only over the defined tail of the MACD line so its SMA
    # seed is not contaminated by the leading Nones.
    first_defined = next((i for i, m in enumerate(macd_line) if m is not None), None)
    signal_line: list[OptFloat] = [None] * len(values)
    if first_defined is not None:
        defined = [m for m in macd_line[first_defined:] if m is not None]
        sig_tail = ema(defined, signal)
        for offset, sv in enumerate(sig_tail):
            signal_line[first_defined + offset] = sv

    histogram: list[OptFloat] = [
        (m - s) if (m is not None and s is not None) else None
        for m, s in zip(macd_line, signal_line)  # noqa: B905 (3.9 worker: no strict=)
    ]
    return macd_line, signal_line, histogram


class _IncEMA:
    """Incremental SMA-seeded EMA. Push one value at a time via :meth:`update`.

    Returns the current EMA, or ``None`` while still buffering the first
    ``period`` values. Mirrors :func:`ema` exactly.
    """

    __slots__ = ("period", "alpha", "_buf_sum", "_count", "value")

    def __init__(self, period: int) -> None:
        if period <= 0:
            raise ValueError("period must be a positive integer")
        self.period = period
        self.alpha = 2.0 / (period + 1.0)
        self._buf_sum = 0.0
        self._count = 0
        self.value: OptFloat = None

    def update(self, x: Number) -> OptFloat:
        if self.value is None:
            self._buf_sum += x
            self._count += 1
            if self._count == self.period:
                self.value = self._buf_sum / self.period
            return self.value
        self.value = x * self.alpha + self.value * (1.0 - self.alpha)
        return self.value


@dataclass
class IncrementalMACD:
    """Stateful MACD for the streaming path.

    Holds the three EMA states so a Spark ``applyInPandasWithState`` handler can
    checkpoint/restore them per symbol across micro-batches. Feed candles in
    chronological order via :meth:`update`; the return is ``(macd, signal,
    hist)`` with ``None`` entries during warm-up.

    The state is JSON-serialisable via :meth:`to_state` / :meth:`from_state` so
    it can be persisted in Spark keyed state or seeded from a REST backfill
    (solving the cold-EMA warm-up problem at the streaming boundary).
    """

    fast: int = FAST_PERIOD
    slow: int = SLOW_PERIOD
    signal: int = SIGNAL_PERIOD
    _fast_ema: _IncEMA = field(init=False, repr=False)
    _slow_ema: _IncEMA = field(init=False, repr=False)
    _signal_ema: _IncEMA = field(init=False, repr=False)

    def __post_init__(self) -> None:
        if self.fast >= self.slow:
            raise ValueError("fast period must be strictly less than slow period")
        self._fast_ema = _IncEMA(self.fast)
        self._slow_ema = _IncEMA(self.slow)
        self._signal_ema = _IncEMA(self.signal)

    def update(self, close: Number) -> tuple[OptFloat, OptFloat, OptFloat]:
        f = self._fast_ema.update(close)
        s = self._slow_ema.update(close)
        macd_line = (f - s) if (f is not None and s is not None) else None
        signal_line = self._signal_ema.update(macd_line) if macd_line is not None else None
        hist = (
            (macd_line - signal_line)
            if (macd_line is not None and signal_line is not None)
            else None
        )
        return macd_line, signal_line, hist

    def to_state(self) -> dict:
        """Serialise EMA state for Spark keyed-state checkpointing."""
        return {
            "fast": self.fast,
            "slow": self.slow,
            "signal": self.signal,
            "fast_ema": {
                "buf_sum": self._fast_ema._buf_sum,
                "count": self._fast_ema._count,
                "value": self._fast_ema.value,
            },
            "slow_ema": {
                "buf_sum": self._slow_ema._buf_sum,
                "count": self._slow_ema._count,
                "value": self._slow_ema.value,
            },
            "signal_ema": {
                "buf_sum": self._signal_ema._buf_sum,
                "count": self._signal_ema._count,
                "value": self._signal_ema.value,
            },
        }

    @classmethod
    def from_history(
        cls,
        closes: list[Number],
        fast: int = FAST_PERIOD,
        slow: int = SLOW_PERIOD,
        signal: int = SIGNAL_PERIOD,
    ) -> IncrementalMACD:
        """Build an already-warm state by folding historical closes through the kernel.

        This is how the streaming job avoids a cold start: seed from the REST
        backfill so the first live candle emits a real MACD instead of NULLs for
        the first ~34 candles. Because it uses the same :meth:`update` path, a
        seeded stream produces exactly what a batch run would.
        """
        inc = cls(fast=fast, slow=slow, signal=signal)
        for close in closes:
            inc.update(close)
        return inc

    @classmethod
    def from_state(cls, state: dict) -> IncrementalMACD:
        obj = cls(fast=state["fast"], slow=state["slow"], signal=state["signal"])
        for name, ema_obj in (
            ("fast_ema", obj._fast_ema),
            ("slow_ema", obj._slow_ema),
            ("signal_ema", obj._signal_ema),
        ):
            snap = state[name]
            ema_obj._buf_sum = snap["buf_sum"]
            ema_obj._count = snap["count"]
            ema_obj.value = snap["value"]
        return obj


# Signal event types emitted downstream and stored in GOLD.
BULLISH = "bullish_crossover"
BEARISH = "bearish_crossover"
ZERO_UP = "zero_cross_up"
ZERO_DOWN = "zero_cross_down"


def detect_signals(
    macd_line: list[OptFloat],
    signal_line: list[OptFloat],
) -> list[tuple[int, str]]:
    """Detect MACD signal events. Returns ``(index, signal_type)`` tuples.

    This is the Python reference for the crossover logic that the dbt models
    implement in SQL with ``LAG()``. Keeping both in sync is checked by the
    synthetic-crossover test.

    * bullish/bearish crossover: sign change of ``macd - signal``
    * zero-cross up/down: sign change of ``macd`` itself
    """
    events: list[tuple[int, str]] = []
    prev_diff: OptFloat = None
    prev_macd: OptFloat = None

    for i, (m, s) in enumerate(zip(macd_line, signal_line)):  # noqa: B905
        if m is not None and s is not None:
            diff = m - s
            if prev_diff is not None:
                if prev_diff <= 0.0 < diff:
                    events.append((i, BULLISH))
                elif prev_diff >= 0.0 > diff:
                    events.append((i, BEARISH))
            prev_diff = diff
        if m is not None:
            if prev_macd is not None:
                if prev_macd <= 0.0 < m:
                    events.append((i, ZERO_UP))
                elif prev_macd >= 0.0 > m:
                    events.append((i, ZERO_DOWN))
            prev_macd = m

    return events
