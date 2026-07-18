"""Load the trading universe and MACD parameters from ``config/universe.yml``.

Centralising this keeps the symbol list, timeframes and indicator parameters in
one declarative file that every entrypoint (backfill, EOD, streaming, dbt vars)
reads, so there is a single source of truth for "what do we screen and how".
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import cache
from pathlib import Path

import yaml


@dataclass(frozen=True)
class Pair:
    symbol: str  # canonical / WebSocket spelling, e.g. "BTC/USD"
    rest_pair: str  # Kraken REST altname, e.g. "XBTUSD"


@dataclass(frozen=True)
class Timeframe:
    name: str  # e.g. "1h"
    minutes: int  # Kraken OHLC interval, e.g. 60


@dataclass(frozen=True)
class MacdParams:
    fast: int = 12
    slow: int = 26
    signal: int = 9


@dataclass(frozen=True)
class Universe:
    pairs: list[Pair]
    intraday: list[Timeframe]
    eod: list[Timeframe]
    macd: MacdParams

    @property
    def all_timeframes(self) -> list[Timeframe]:
        return [*self.intraday, *self.eod]

    def timeframe(self, name: str) -> Timeframe:
        for tf in self.all_timeframes:
            if tf.name == name:
                return tf
        raise KeyError(f"unknown timeframe {name!r}")


def _default_path() -> Path:
    # Allow override via env so containers can mount config elsewhere.
    env = os.environ.get("UNIVERSE_CONFIG")
    if env:
        return Path(env)
    # repo_root/config/universe.yml (this file lives at src/macd_screener/config.py)
    return Path(__file__).resolve().parents[2] / "config" / "universe.yml"


@cache
def load_universe(path: str | os.PathLike | None = None) -> Universe:
    cfg_path = Path(path) if path else _default_path()
    with open(cfg_path) as fh:
        raw = yaml.safe_load(fh)

    pairs = [Pair(**p) for p in raw["pairs"]]
    intraday = [Timeframe(**t) for t in raw["timeframes"]["intraday"]]
    eod = [Timeframe(**t) for t in raw["timeframes"]["eod"]]
    macd = MacdParams(**raw.get("macd", {}))
    return Universe(pairs=pairs, intraday=intraday, eod=eod, macd=macd)
