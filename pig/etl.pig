-- =====================================================================================
-- Pig pipeline: batched ETL + Q1-Q3 for the NASA HTTP logs          (Pair 2 - Pig)
--
-- Run by the controller as:
--   pig -x local -param batches=<work/RUN/batches> -param out=<out/RUN> pig/etl.pig
-- Test it on its own against the answer keys:  bash pig/test_pig.sh   or:
--   pig -x local -param batches=$PWD/work/edge/batches -param out=$PWD/out/edge pig/etl.pig
--
-- Rules:    spec/parsing_rules.md        (followed exactly)
-- Outputs:  spec/output_contract.md §3   (tab-separated, no header)
-- Check:    python3 -I spec/compare.py spec/expected/sample out/<run>
-- =====================================================================================

SET default_parallel 1;   -- one part file per output (simpler to inspect)

-- -------------------------------------------------------------------------------------
-- R0. Load every batch file. Each record = (file name, whole raw line).
-- \u001f never appears in the NASA logs, so PigStorage never splits a line.
-- '-tagFile' adds the file name as the first field, which gives us the batch_id.
-- -------------------------------------------------------------------------------------
raw = LOAD '$batches' USING PigStorage('\u001f', '-tagFile') AS (fname:chararray, line:chararray);

-- batch_000007.log -> 7
tagged = FOREACH raw GENERATE
    (int)REGEX_EXTRACT(fname, 'batch_(\\d+)\\.log', 1) AS batch_id,
    line;

-- -------------------------------------------------------------------------------------
-- R1. Line regex -> host, ts, req, status, bytes.
-- REGEX_EXTRACT_ALL must match the WHOLE line; otherwise it returns NULL (= malformed).
-- -------------------------------------------------------------------------------------
l1 = FOREACH tagged GENERATE
    batch_id,
    REGEX_EXTRACT_ALL(line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$') AS f;

l2 = FOREACH l1 GENERATE
    batch_id,
    (chararray)f.$0 AS host,
    (chararray)f.$1 AS ts,
    (chararray)f.$2 AS req,
    (chararray)f.$3 AS status,
    (chararray)f.$4 AS bytes;

-- -------------------------------------------------------------------------------------
-- R2. Timestamp '01/Jul/1995:00:00:01 -0400' -> day, mon, year, hour (string parts only,
--     no ToDate, so nothing is shifted to UTC).
-- R3. Request -> method, path, protocol (protocol is NULL when there is no 3rd token).
-- -------------------------------------------------------------------------------------
l3 = FOREACH l2 GENERATE
    batch_id, host, ts, status, bytes,
    REGEX_EXTRACT_ALL(ts, '^(\\d{2})/([A-Za-z]{3})/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})$') AS t,
    REGEX_EXTRACT_ALL(req, '^\\s*(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?.*$') AS r;

l4 = FOREACH l3 GENERATE
    batch_id, host, ts, status, bytes,
    (chararray)t.$0 AS day,
    (CASE (chararray)t.$1
        WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
        WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
        WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
        WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12'
        ELSE NULL END) AS mm,
    (chararray)t.$2 AS yr,
    (chararray)t.$3 AS hh,
    (chararray)r.$0 AS method,
    (chararray)r.$1 AS path,
    (chararray)r.$2 AS protocol;

-- -------------------------------------------------------------------------------------
-- R5. Malformed flag (0/1):
--   R1 failed (host NULL) | R2 failed or bad month (day/mm NULL) | R3 failed (method NULL)
--   | bytes is neither '-' nor all digits.
-- -------------------------------------------------------------------------------------
parsed = FOREACH l4 GENERATE
    batch_id, host, ts, status, bytes, day, mm, yr, hh, method, path, protocol,
    (host IS NULL ? 1 :
        (day IS NULL ? 1 :
            (mm IS NULL ? 1 :
                (method IS NULL ? 1 :
                    ((bytes == '-' OR bytes MATCHES '\\d+') ? 0 : 1))))) AS malformed;

SPLIT parsed INTO good IF malformed == 0, bad OTHERWISE;

-- -------------------------------------------------------------------------------------
-- Structured valid records (field names from spec/parsing_rules.md).
-- -------------------------------------------------------------------------------------
valid = FOREACH good GENERATE
    batch_id,
    host,
    ts                                        AS timestamp,
    CONCAT(yr, CONCAT('-', CONCAT(mm, CONCAT('-', day)))) AS log_date,
    (int)hh                                   AS log_hour,
    method                                    AS http_method,
    path                                      AS resource_path,
    protocol                                  AS protocol_version,
    (int)status                               AS status_code,
    (bytes == '-' ? 0L : (long)bytes)         AS bytes_transferred;

-- -------------------------------------------------------------------------------------
-- Q1 Daily Traffic Summary: group by (log_date, status_code).
-- -------------------------------------------------------------------------------------
q1_in = FOREACH valid GENERATE log_date, status_code, bytes_transferred;
q1_g  = GROUP q1_in BY (log_date, status_code);
q1_r  = FOREACH q1_g GENERATE
    FLATTEN(group)                   AS (log_date, status_code),
    COUNT_STAR(q1_in)                AS request_count,
    SUM(q1_in.bytes_transferred)     AS total_bytes;
q1    = ORDER q1_r BY log_date ASC, status_code ASC;
STORE q1 INTO '$out/q1' USING PigStorage('\t');

-- -------------------------------------------------------------------------------------
-- Q2 Top 20 Requested Resources: count, bytes, distinct hosts per path.
-- -------------------------------------------------------------------------------------
q2_in = FOREACH valid GENERATE resource_path, host, bytes_transferred;
q2_g  = GROUP q2_in BY resource_path;
q2_r  = FOREACH q2_g {
    h = DISTINCT q2_in.host;
    GENERATE
        group                        AS resource_path,
        COUNT_STAR(q2_in)            AS request_count,
        SUM(q2_in.bytes_transferred) AS total_bytes,
        COUNT_STAR(h)                AS distinct_host_count;
};
q2_s  = ORDER q2_r BY request_count DESC, resource_path ASC;
q2    = LIMIT q2_s 20;
STORE q2 INTO '$out/q2' USING PigStorage('\t');

-- -------------------------------------------------------------------------------------
-- Q3 Hourly Error Analysis: group by (log_date, log_hour); error = 400..599.
-- error_rate is NOT rounded.
-- -------------------------------------------------------------------------------------
q3_in = FOREACH valid GENERATE log_date, log_hour, host, status_code;
q3_g  = GROUP q3_in BY (log_date, log_hour);
q3_r  = FOREACH q3_g {
    e  = FILTER q3_in BY status_code >= 400 AND status_code <= 599;
    eh = DISTINCT e.host;
    GENERATE
        FLATTEN(group)                                         AS (log_date, log_hour),
        COUNT_STAR(e)                                          AS error_request_count,
        COUNT_STAR(q3_in)                                      AS total_request_count,
        (double)COUNT_STAR(e) / (double)COUNT_STAR(q3_in)      AS error_rate,
        COUNT_STAR(eh)                                         AS distinct_error_hosts;
};
q3    = ORDER q3_r BY log_date ASC, log_hour ASC;
STORE q3 INTO '$out/q3' USING PigStorage('\t');

-- -------------------------------------------------------------------------------------
-- Batch stats over ALL records (before the SPLIT), so malformed ones are counted.
-- -------------------------------------------------------------------------------------
bs_in = FOREACH parsed GENERATE batch_id, malformed;
bs_g  = GROUP bs_in BY batch_id;
bs_r  = FOREACH bs_g GENERATE
    group                  AS batch_id,
    COUNT_STAR(bs_in)      AS record_count,
    SUM(bs_in.malformed)   AS malformed_count;
batch_stats = ORDER bs_r BY batch_id ASC;
STORE batch_stats INTO '$out/batch_stats' USING PigStorage('\t');
