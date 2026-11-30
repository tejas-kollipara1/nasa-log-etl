-- =====================================================================================
-- Hive pipeline: batched ETL + Q1-Q3 for the NASA HTTP logs                 (Phase 2)
--
-- Run through the wrapper (it sets local mode and renames output files to part-*):
--   bash hive/run_hive.sh <batches_dir> <out_dir>
-- which calls:
--   hive --hivevar batches=<abs dir> --hivevar out=<abs dir> -f hive/etl.hql
--
-- Rules:    spec/parsing_rules.md        (same regexes as Pig, same doubled backslashes)
-- Outputs:  spec/output_contract.md §3   (tab-separated, no header)
-- Note: Hive's RLIKE / regexp_extract use Java Matcher.find(). With the ^...$ anchors
--       this gives exactly the same results as the whole-line match in Pig.
-- =====================================================================================

SET hive.cli.print.header=false;
SET mapreduce.job.reduces=1;
SET hive.stats.autogather=false;      -- no table statistics needed for temp tables

-- -------------------------------------------------------------------------------------
-- R0. One external table over the batch folder. Each row = one raw line.
-- '\037' (\u001f) never appears in the logs, so a line is never split into fields.
-- INPUT__FILE__NAME (virtual column) gives the batch file -> batch_id.
-- -------------------------------------------------------------------------------------
DROP TABLE IF EXISTS nasa_raw;
CREATE EXTERNAL TABLE nasa_raw (line STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\037'
STORED AS TEXTFILE
LOCATION 'file://${hivevar:batches}';

-- -------------------------------------------------------------------------------------
-- Parsing = ONE map-only pass (nested subqueries, innermost first):
--   l1  R1  line regex  -> host, ts, req, status, bytes   (NULL when the line doesn't match)
--   l2  R2  timestamp parts by regex (no from_unixtime / date functions -> no UTC shift)
--       R3  request -> method, path, protocol (protocol NULL when there is no 3rd token)
--   parsed  R4 bytes '-' -> 0, R5 malformed flag (0/1) kept on EVERY record for batch stats
-- -------------------------------------------------------------------------------------
-- STORED AS ORC: a text table would use Hive's default field separator \001 (Ctrl-A), and 2 valid
-- Aug95 requests contain a literal \001 byte -> the row would split and shift columns. ORC is binary.
DROP TABLE IF EXISTS parsed;
CREATE TEMPORARY TABLE parsed STORED AS ORC AS
SELECT
    batch_id,
    host,
    ts                                                        AS `timestamp`,
    concat(yr, '-', mm, '-', dd)                              AS log_date,
    CAST(hh AS INT)                                           AS log_hour,
    method                                                    AS http_method,
    path                                                      AS resource_path,
    protocol                                                  AS protocol_version,
    CAST(status AS INT)                                       AS status_code,
    IF(bytes = '-', CAST(0 AS BIGINT), CAST(bytes AS BIGINT)) AS bytes_transferred,
    CASE
        WHEN host IS NULL                         THEN 1      -- R1 failed
        WHEN dd IS NULL OR mm IS NULL             THEN 1      -- R2 failed / month not Jan..Dec
        WHEN NOT mr                               THEN 1      -- R3 failed (< 2 request tokens)
        WHEN bytes = '-' OR bytes RLIKE '^\\d+$'  THEN 0
        ELSE 1                                                -- R5.4 bad bytes
    END                                                       AS malformed
FROM (
    SELECT
        batch_id, host, ts, status, bytes, mr,
        IF(mt, regexp_extract(ts, '^(\\d{2})/([A-Za-z]{3})/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})$', 1), NULL) AS dd,
        CASE IF(mt, regexp_extract(ts, '^(\\d{2})/([A-Za-z]{3})/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})$', 2), NULL)
            WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
            WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
            WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
            WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12'
            ELSE NULL END                         AS mm,
        IF(mt, regexp_extract(ts, '^(\\d{2})/([A-Za-z]{3})/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})$', 3), NULL) AS yr,
        IF(mt, regexp_extract(ts, '^(\\d{2})/([A-Za-z]{3})/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})$', 4), NULL) AS hh,
        IF(mr, regexp_extract(req, '^\\s*(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?.*$', 1), NULL) AS method,
        IF(mr, regexp_extract(req, '^\\s*(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?.*$', 2), NULL) AS path,
        IF(mr, NULLIF(regexp_extract(req, '^\\s*(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?.*$', 3), ''), NULL) AS protocol
    FROM (
        SELECT
            batch_id, host, ts, req, status, bytes,
            COALESCE(ts  RLIKE '^(\\d{2})/([A-Za-z]{3})/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})$', FALSE) AS mt,
            COALESCE(req RLIKE '^\\s*(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?.*$', FALSE) AS mr
        FROM (
            SELECT
                CAST(regexp_extract(INPUT__FILE__NAME, 'batch_(\\d+)\\.log', 1) AS INT) AS batch_id,
                IF(m1, regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$', 1), NULL) AS host,
                IF(m1, regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$', 2), NULL) AS ts,
                IF(m1, regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$', 3), NULL) AS req,
                IF(m1, regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$', 4), NULL) AS status,
                IF(m1, regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$', 5), NULL) AS bytes
            FROM (SELECT INPUT__FILE__NAME, line, line RLIKE '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$' AS m1 FROM nasa_raw) l0
        ) l1
    ) l2
) l3;

-- `parsed` holds the structured fields named in spec/parsing_rules.md for every record.
-- Q1-Q3 read only the valid ones (malformed = 0); batch_stats reads all of them.

-- -------------------------------------------------------------------------------------
-- Q1 Daily Traffic Summary
-- -------------------------------------------------------------------------------------
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out}/q1'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT log_date, status_code, COUNT(*) AS request_count, SUM(bytes_transferred) AS total_bytes
FROM parsed WHERE malformed = 0
GROUP BY log_date, status_code
ORDER BY log_date, status_code;

-- -------------------------------------------------------------------------------------
-- Q2 Top 20 Requested Resources
-- -------------------------------------------------------------------------------------
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out}/q2'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT resource_path,
       COUNT(*)               AS request_count,
       SUM(bytes_transferred) AS total_bytes,
       COUNT(DISTINCT host)   AS distinct_host_count
FROM parsed WHERE malformed = 0
GROUP BY resource_path
ORDER BY request_count DESC, resource_path ASC
LIMIT 20;

-- -------------------------------------------------------------------------------------
-- Q3 Hourly Error Analysis (error = 400..599, error_rate NOT rounded)
-- -------------------------------------------------------------------------------------
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out}/q3'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT log_date,
       log_hour,
       SUM(IF(status_code BETWEEN 400 AND 599, 1, 0))                                 AS error_request_count,
       COUNT(*)                                                                       AS total_request_count,
       CAST(SUM(IF(status_code BETWEEN 400 AND 599, 1, 0)) AS DOUBLE) / COUNT(*)      AS error_rate,
       COUNT(DISTINCT IF(status_code BETWEEN 400 AND 599, host, NULL))                AS distinct_error_hosts
FROM parsed WHERE malformed = 0
GROUP BY log_date, log_hour
ORDER BY log_date, log_hour;

-- -------------------------------------------------------------------------------------
-- Batch stats over ALL records (valid + malformed)
-- -------------------------------------------------------------------------------------
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out}/batch_stats'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT batch_id, COUNT(*) AS record_count, SUM(malformed) AS malformed_count
FROM parsed
GROUP BY batch_id
ORDER BY batch_id;

DROP TABLE IF EXISTS nasa_raw;
