-- Timescale/Postgres serving schema.
-- Run once at stack startup (docker-compose mounts this into the timescale init).

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Hot candles-with-indicators: the recent window the dashboard charts.
-- Timescale requires the hypertable's unique index to include the partitioning
-- column (ts), so the PK is (symbol, interval, ts). ts is 1:1 with open_time
-- (ts = to_timestamp(open_time)), so this is still one row per candle.
CREATE TABLE IF NOT EXISTS candles_macd (
    symbol      TEXT        NOT NULL,
    interval    INT         NOT NULL,
    open_time   BIGINT      NOT NULL,
    ts          TIMESTAMPTZ NOT NULL,   -- open_time as a real timestamp for Timescale
    close       DOUBLE PRECISION,
    macd        DOUBLE PRECISION,
    signal      DOUBLE PRECISION,
    hist        DOUBLE PRECISION,
    PRIMARY KEY (symbol, interval, ts)
);
SELECT create_hypertable('candles_macd', 'ts', if_not_exists => TRUE);

-- Signal events (published from GOLD). signal_id is deterministic -> idempotent.
CREATE TABLE IF NOT EXISTS signals (
    signal_id    TEXT        PRIMARY KEY,
    symbol       TEXT        NOT NULL,
    interval     INT         NOT NULL,
    open_time    BIGINT      NOT NULL,
    ts           TIMESTAMPTZ NOT NULL,
    signal_type  TEXT        NOT NULL,
    close        DOUBLE PRECISION,
    macd         DOUBLE PRECISION,
    signal       DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS signals_symbol_ts ON signals (symbol, ts DESC);

-- Screener mart: latest state per (symbol, interval) — one row, upserted.
CREATE TABLE IF NOT EXISTS screener_latest (
    symbol            TEXT NOT NULL,
    interval          INT  NOT NULL,
    as_of_time        BIGINT,
    close             DOUBLE PRECISION,
    macd              DOUBLE PRECISION,
    signal            DOUBLE PRECISION,
    hist              DOUBLE PRECISION,
    momentum          TEXT,
    last_signal_type  TEXT,
    last_signal_time  BIGINT,
    PRIMARY KEY (symbol, interval)
);
