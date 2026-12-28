-- Safe to run again: vn30 init-db applies every file here except 000.
CREATE SCHEMA IF NOT EXISTS staging;

-- Grain: one row per source, symbol and trading session. Prices are in VND.
-- The key includes source so both feeds coexist and can be reconciled.
-- There are no price checks here on purpose: bad rows must land so that
-- the quality step can report them with a reason.
CREATE TABLE IF NOT EXISTS staging.daily_price (
    source       text        NOT NULL,
    symbol       text        NOT NULL,
    trading_date date        NOT NULL,
    open         numeric(18, 4),
    high         numeric(18, 4),
    low          numeric(18, 4),
    close        numeric(18, 4),
    volume       bigint,
    loaded_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, symbol, trading_date)
);

-- The warehouse build looks up what changed since its last run.
CREATE INDEX IF NOT EXISTS daily_price_loaded_at ON staging.daily_price (loaded_at);
