CREATE SCHEMA IF NOT EXISTS ops;

-- One row per pipeline step: when it ran, how long it took and what it did.
-- A row left at 'running' means the process was killed.
CREATE TABLE IF NOT EXISTS ops.step_run (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      text        NOT NULL,
    step        text        NOT NULL,
    source      text,
    status      text        NOT NULL DEFAULT 'running'
        CHECK (status IN ('running', 'success', 'failed')),
    started_at  timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    seconds     numeric(10, 1)
        GENERATED ALWAYS AS (extract(epoch FROM finished_at - started_at)) STORED,
    row_count   integer,
    error       text
);

-- Is the newest data recent enough, and is there as much of it as usual?
CREATE TABLE IF NOT EXISTS ops.check_result (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id     text        NOT NULL,
    check_name text        NOT NULL,
    source     text        NOT NULL,
    as_of      date        NOT NULL,
    passed     boolean     NOT NULL,
    detail     text        NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT now()
);

-- One row per successful warehouse build. The next build only reworks prices
-- that changed after data_as_of, unless the fingerprint is different.
CREATE TABLE IF NOT EXISTS ops.warehouse_build (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    data_as_of  timestamptz NOT NULL,
    fingerprint text        NOT NULL,
    mode        text        NOT NULL CHECK (mode IN ('full', 'incremental')),
    built_at    timestamptz NOT NULL DEFAULT now()
);
