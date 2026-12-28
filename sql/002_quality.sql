CREATE SCHEMA IF NOT EXISTS quality;

-- One row per broken rule. 'error' rows are kept out of the warehouse;
-- 'warning' rows stay in and need a person to look at them.
CREATE TABLE IF NOT EXISTS quality.issue (
    source       text        NOT NULL,
    symbol       text        NOT NULL,
    trading_date date        NOT NULL,
    rule         text        NOT NULL,
    severity     text        NOT NULL CHECK (severity IN ('error', 'warning')),
    detail       text        NOT NULL,
    detected_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, symbol, trading_date, rule)
);

-- Control totals per load: every row read must be accounted for.
CREATE TABLE IF NOT EXISTS quality.load_audit (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source      text        NOT NULL,
    batch       text        NOT NULL,
    rows_read   integer     NOT NULL,
    rejected    integer     NOT NULL,
    duplicates  integer     NOT NULL,
    inserted    integer     NOT NULL,
    updated     integer     NOT NULL,
    unchanged   integer     NOT NULL,
    loaded_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT rows_accounted_for
        CHECK (rows_read = rejected + duplicates + inserted + updated + unchanged)
);

-- The rows held back from the warehouse, next to the reason.
CREATE OR REPLACE VIEW quality.quarantine AS
SELECT p.*, i.rule, i.detail
FROM quality.issue AS i
JOIN staging.daily_price AS p USING (source, symbol, trading_date)
WHERE i.severity = 'error';
