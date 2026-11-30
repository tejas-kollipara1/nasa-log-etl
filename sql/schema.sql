-- Reporting database for the multi-pipeline ETL tool (PostgreSQL 16).
-- Create once:   createdb nasa_logs && psql -d nasa_logs -f sql/schema.sql
-- Re-running this file drops and recreates every table.

DROP VIEW  IF EXISTS v_run_summary;
DROP TABLE IF EXISTS q3_hourly_errors, q2_top_resources, q1_daily_traffic, batches, runs CASCADE;

-- One row per tool execution.
CREATE TABLE runs (
    run_id            VARCHAR(40)  PRIMARY KEY,           -- e.g. mongo_20261117_143005
    pipeline          VARCHAR(20)  NOT NULL
                      CHECK (pipeline IN ('mongodb', 'pig', 'hive', 'mapreduce', 'reference')),
    input_files       TEXT         NOT NULL,              -- comma-separated file names
    batch_size        INTEGER      NOT NULL CHECK (batch_size > 0),
    total_records     BIGINT       NOT NULL,              -- all input lines, malformed included
    valid_records     BIGINT       NOT NULL,
    malformed_records BIGINT       NOT NULL,
    num_batches       INTEGER      NOT NULL,              -- non-empty batches
    avg_batch_size    NUMERIC(14,2) NOT NULL,             -- total_records / num_batches
    runtime_sec       NUMERIC(12,3),                      -- read start -> DB commit; set at end of load
    started_at        TIMESTAMP    NOT NULL,
    executed_at       TIMESTAMP    NOT NULL DEFAULT now(), -- time the results were written
    status            VARCHAR(12)  NOT NULL DEFAULT 'running'
                      CHECK (status IN ('running', 'success', 'failed'))
);

-- One row per batch of input records (batch IDs start at 1 per run).
CREATE TABLE batches (
    run_id          VARCHAR(40) NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    batch_id        INTEGER     NOT NULL CHECK (batch_id >= 1),
    record_count    INTEGER     NOT NULL CHECK (record_count > 0),
    malformed_count INTEGER     NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, batch_id)
);

-- Every result row carries pipeline, run_id, batch_id and executed_at as required.
-- batch_id = the last batch included in the aggregate (results cover batches 1..batch_id).

CREATE TABLE q1_daily_traffic (
    pipeline      VARCHAR(20) NOT NULL,
    run_id        VARCHAR(40) NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    batch_id      INTEGER     NOT NULL,
    executed_at   TIMESTAMP   NOT NULL,
    log_date      DATE        NOT NULL,
    status_code   SMALLINT    NOT NULL,
    request_count BIGINT      NOT NULL,
    total_bytes   BIGINT      NOT NULL,
    PRIMARY KEY (run_id, log_date, status_code)
);

CREATE TABLE q2_top_resources (
    pipeline            VARCHAR(20) NOT NULL,
    run_id              VARCHAR(40) NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    batch_id            INTEGER     NOT NULL,
    executed_at         TIMESTAMP   NOT NULL,
    rank_no             SMALLINT    NOT NULL CHECK (rank_no BETWEEN 1 AND 20),
    resource_path       TEXT        NOT NULL,
    request_count       BIGINT      NOT NULL,
    total_bytes         BIGINT      NOT NULL,
    distinct_host_count BIGINT      NOT NULL,
    PRIMARY KEY (run_id, rank_no)
);

CREATE TABLE q3_hourly_errors (
    pipeline            VARCHAR(20)      NOT NULL,
    run_id              VARCHAR(40)      NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    batch_id            INTEGER          NOT NULL,
    executed_at         TIMESTAMP        NOT NULL,
    log_date            DATE             NOT NULL,
    log_hour            SMALLINT         NOT NULL CHECK (log_hour BETWEEN 0 AND 23),
    error_request_count BIGINT           NOT NULL,
    total_request_count BIGINT           NOT NULL,
    error_rate          DOUBLE PRECISION NOT NULL,   -- unrounded; report formats to 4 dp
    distinct_error_hosts BIGINT          NOT NULL,
    PRIMARY KEY (run_id, log_date, log_hour)
);

CREATE INDEX idx_runs_pipeline ON runs (pipeline, executed_at DESC);

-- Convenience view for the report: one line per (run, query).
CREATE VIEW v_run_summary AS
SELECT r.run_id, r.pipeline, q.query_name, r.runtime_sec, r.batch_size,
       r.num_batches, r.avg_batch_size, r.total_records, r.malformed_records,
       q.row_count, r.executed_at, r.status
FROM runs r
JOIN (
    SELECT run_id, 'Q1 Daily Traffic Summary' AS query_name, COUNT(*) AS row_count FROM q1_daily_traffic GROUP BY run_id
    UNION ALL
    SELECT run_id, 'Q2 Top Requested Resources', COUNT(*) FROM q2_top_resources GROUP BY run_id
    UNION ALL
    SELECT run_id, 'Q3 Hourly Error Analysis', COUNT(*) FROM q3_hourly_errors GROUP BY run_id
) q USING (run_id);
