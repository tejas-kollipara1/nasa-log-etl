# Hive pipeline (Hive 3.1.3 on Hadoop 3.4.3, local mode)

Entry point (normally started by controller/run.py):
`bash hive/run_hive.sh <batches_dir> <out_dir>`, which runs
`hive --hivevar batches=… --hivevar out=… -f hive/etl.hql` with `fs.defaultFS=file:///`,
`mapreduce.framework.name=local` and an embedded Derby metastore in `.hive/`. Hive compiles each statement into
MapReduce jobs and runs them in-process. The wrapper renames Hive's `000000_0` files to `part-000000_0` (output contract §3).

## HiveQL flow (`etl.hql`)
| Step | HiveQL |
|---|---|
| Load | `CREATE EXTERNAL TABLE nasa_raw (line STRING) … FIELDS TERMINATED BY '\037' LOCATION 'file://<batches>'`: one row per raw line (`\u001f` never occurs), nothing is copied |
| batch_id | virtual column `INPUT__FILE__NAME` → `regexp_extract(…, 'batch_(\\d+)\\.log', 1)` |
| Parse (R1 to R5) | **one map-only CTAS** `CREATE TEMPORARY TABLE parsed AS SELECT …` over nested subqueries: `RLIKE` + `regexp_extract` with the shared regexes, `CASE` month → 01 to 12, `concat()` for `log_date`, bytes `-` → 0, `malformed` 0/1 flag on **every** record |
| Q1 | `GROUP BY log_date, status_code`, `COUNT(*)`, `SUM(bytes)` |
| Q2 | `GROUP BY resource_path`, `COUNT(DISTINCT host)`, `ORDER BY request_count DESC, resource_path ASC LIMIT 20` |
| Q3 | `GROUP BY log_date, log_hour`, `SUM(IF(status BETWEEN 400 AND 599,1,0))`, `COUNT(DISTINCT IF(error, host, NULL))` (NULLs aren't counted, so this is the distinct error hosts), `CAST(… AS DOUBLE)/COUNT(*)` not rounded |
| batch_stats | `GROUP BY batch_id` over **all** of `parsed` (malformed included) |
| Output | `INSERT OVERWRITE LOCAL DIRECTORY '<out>/qN' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'` |

## Design choices (viva)
- **Raw-line table + `regexp_extract` instead of `RegexSerDe`.** A RegexSerDe table turns a non-matching line into an
  all-NULL row, but we also need the R2/R3/R4 checks and a malformed flag per record. Keeping the line lets one
  CTAS apply every rule, exactly as in Pig.
- **Regex anchors.** Hive's `RLIKE`/`regexp_extract` use `Matcher.find()`. Because every pattern is anchored
  with `^…$`, this is equivalent to Pig's whole-line `matches()`.
- **No date functions** (`from_unixtime`, `to_date`): they would shift `-0400` timestamps into UTC hours.
- **`parsed` is materialised once** (temporary table). The four queries then reuse it instead of re-parsing 3.4M lines each time.
- `COUNT(DISTINCT …)` works over all batches together, so batches are never aggregated separately (that would be wrong for distinct counts).

## Setup and test
- Mac: `bash hive/setup_hive_mac.sh`. It downloads Hive 3.1.3 and fixes the jar clashes with Hadoop 3.4
  (guava, commons-lang3, commons-collections 3.2.2), then initialises Derby. WSL: `bash hive/setup_hive_wsl.sh`.
- `source demo_env.sh && bash hive/test_hive.sh` runs the edge and sample answer keys.
- Full data: `python controller/run.py --pipeline hive --batch-size 100000`, then
  `python3 -I spec/compare.py spec/expected/full out/<run_id>`.
