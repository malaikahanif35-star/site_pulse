-- Runs once, the first time the PostgreSQL container starts.

-- One row per ingestor run (batch)
CREATE TABLE batches (
    batch_id      TEXT PRIMARY KEY,
    source        TEXT,
    ingested_at   TIMESTAMPTZ DEFAULT now(),
    message_count INT,
    status        TEXT
);

-- Every cleaned website check. UNIQUE(website, checked_at) = no duplicates.
CREATE TABLE checks (
    id          SERIAL PRIMARY KEY,
    batch_id    TEXT REFERENCES batches(batch_id),
    website     TEXT NOT NULL,
    url         TEXT NOT NULL,
    checked_at  TIMESTAMPTZ NOT NULL,
    response_ms INT,
    status      TEXT NOT NULL,        -- UP / SLOW / DOWN
    is_slow     BOOLEAN NOT NULL,
    source      TEXT,
    UNIQUE (website, checked_at)
);

-- Running totals + latest state per website (the dashboard reads this)
CREATE TABLE website_stats (
    website          TEXT PRIMARY KEY,
    total_checks     INT,
    up_count         INT,
    down_count       INT,
    avg_response_ms  INT,
    uptime_1h        NUMERIC(5,2),    -- % of checks in the last hour that were not DOWN
    last_status      TEXT,
    last_response_ms INT,
    last_checked_at  TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ
);
