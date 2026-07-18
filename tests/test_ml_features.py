"""ML data-quality tests: no lookahead, correct labels, honest splits.

These run with no infrastructure. The feature/label SQL lives in dbt, so these
tests re-implement the *same window semantics* in DuckDB over a synthetic series
and assert the properties that make the dataset trustworthy. A model can only be
evaluated honestly if the data underneath it is provably leak-free.
"""

from __future__ import annotations

import duckdb
import pytest

# The feature expressions under test, mirroring dbt/models/gold/gold_ml_features.sql.
# Every frame is backward-only; every lookup is LAG.
# Two stages, exactly like the dbt model: window functions cannot be nested, so
# the trailing returns are materialised first and then aggregated over.
FEATURE_SQL = """
with enriched as (
    select
        open_time,
        close,
        close / nullif(lag(close, 1) over (order by open_time), 0) - 1 as return_1,
        close / nullif(lag(close, 5) over (order by open_time), 0) - 1 as return_5
    from candles
)
select
    open_time,
    return_1,
    return_5,
    stddev_samp(return_1) over (
        order by open_time rows between 9 preceding and current row) as volatility_10,
    close / nullif(max(close) over (
        order by open_time rows between 19 preceding and current row), 0) - 1 as dist_from_high_20
from enriched
order by open_time
"""

# The label expression, mirroring gold_ml_labels.sql. LEAD is allowed ONLY here.
LABEL_SQL = """
select open_time, close as entry_close,
       lead(close, {h}) over (order by open_time) as exit_close,
       lead(close, {h}) over (order by open_time) / nullif(close, 0) - 1 as forward_return
from candles order by open_time
"""


def _series(n: int) -> list[tuple[int, float]]:
    """Deterministic pseudo-random walk: (open_time, close)."""
    closes, price = [], 100.0
    for i in range(n):
        price *= 1 + ((i * 7919 % 41) - 20) / 1000.0
        closes.append((1_700_000_000 + i * 86400, round(price, 6)))
    return closes


def _con(rows):
    con = duckdb.connect()
    con.execute("create table candles(open_time bigint, close double)")
    con.executemany("insert into candles values (?, ?)", rows)
    return con


def test_features_have_no_lookahead():
    """THE key test: features must not change when future candles are appended.

    Compute features over the first 120 candles, then over all 200. Rows 1..120
    must be byte-identical. Any feature that peeked forward (a LEAD, or a window
    frame including FOLLOWING rows) would produce different values once the future
    exists, so this catches leakage structurally rather than by inspection.
    """
    rows = _series(200)
    truncated = _con(rows[:120]).execute(FEATURE_SQL).fetchall()
    full = _con(rows).execute(FEATURE_SQL).fetchall()

    assert len(full) == 200
    for prefix_row, full_row in zip(truncated, full[:120], strict=True):
        assert prefix_row == full_row, (
            f"feature changed when future was added: {prefix_row} vs {full_row}"
        )


def test_a_leaky_feature_is_caught_by_the_same_check():
    """Guard the guard: a deliberately leaky feature must FAIL prefix-invariance.

    Without this, the test above could silently pass for the wrong reason.
    """
    leaky = "select open_time, lead(close, 1) over (order by open_time) as peek from candles order by open_time"
    rows = _series(200)
    truncated = _con(rows[:120]).execute(leaky).fetchall()
    full = _con(rows).execute(leaky).fetchall()

    # The last prefix row sees NULL (no future yet) but the full run sees a value.
    assert truncated[:119] == full[:119]
    assert truncated[119] != full[119], "leaky feature should differ once the future exists"


@pytest.mark.parametrize("horizon", [1, 5, 20])
def test_labels_match_manual_forward_return(horizon):
    """forward_return must equal (close[t+h] - close[t]) / close[t]."""
    rows = _series(120)
    got = _con(rows).execute(LABEL_SQL.format(h=horizon)).fetchall()
    closes = [c for _, c in rows]

    for i, (_, entry, exit_close, fwd) in enumerate(got):
        if i + horizon >= len(closes):
            assert exit_close is None and fwd is None
            continue
        expected = (closes[i + horizon] - closes[i]) / closes[i]
        assert entry == pytest.approx(closes[i])
        assert fwd == pytest.approx(expected, abs=1e-12)


def test_time_split_has_no_overlap():
    """Train must be strictly older than test — the split ml.dataset performs."""
    rows = _series(200)
    con = _con(rows)
    cutoff = con.execute("select quantile_cont(open_time, 0.8) from candles").fetchone()[0]
    train_max = con.execute(
        f"select max(open_time) from candles where open_time <= {cutoff}"
    ).fetchone()[0]
    test_min = con.execute(
        f"select min(open_time) from candles where open_time > {cutoff}"
    ).fetchone()[0]

    assert train_max < test_min
    assert con.execute(f"select count(*) from candles where open_time > {cutoff}").fetchone()[0] > 0


def test_normalised_features_are_scale_free():
    """A 1000x price difference must not change normalised feature magnitudes.

    This is what stops the model learning "this row is BTC" from raw magnitudes.
    """
    base = _series(120)
    scaled = [(t, c * 1000) for t, c in base]

    def feats(rows):
        return [
            (r1, dh)
            for _, r1, _, _, dh in _con(rows).execute(FEATURE_SQL).fetchall()
            if r1 is not None
        ]

    a, b = feats(base), feats(scaled)

    for (r1a, d1a), (r1b, d1b) in zip(a, b, strict=True):
        assert r1a == pytest.approx(r1b, abs=1e-9)
        assert d1a == pytest.approx(d1b, abs=1e-9)
