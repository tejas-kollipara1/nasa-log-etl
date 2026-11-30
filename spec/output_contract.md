# Interfaces between Controller, Pipelines and Loader

This lets the controller, the pipelines, the loader and the report be built in parallel.

```
            ┌──────────── runtime timer (starts before reading input) ──────────────┐
 raw logs → controller → work/<run_id>/batches/batch_000001.log … → pipeline (mongo|pig|…)
                                                                         │
                                         out/<run_id>/{q1,q2,q3,batch_stats}
                                                                         │
                                       loader → PostgreSQL (nasa_logs) → COMMIT ┘ timer stops
                                                                         │
                                                         report (run separately, not timed)
```

## 1. Batching (controller)
- Batch size N = the **number of input log records** per batch. Set with `--batch-size` and use the same value for every pipeline in an experiment.
- The controller reads the input files in order and copies each run of N raw lines **byte-for-byte, unchanged**
  into `work/<run_id>/batches/batch_000001.log`, `batch_000002.log`, … (6-digit, 1-based IDs).
  The only byte ever added is a final `\n` after Jul95's last line (it has none), so it doesn't merge with Aug95's first line.
  Batches continue across the file boundary between Jul95 and Aug95. The last batch may be smaller and still counts.
- Copying lines unchanged is not parsing or cleaning: every parsing and cleaning rule runs inside the pipeline.
- Each pipeline **tags every record with its batch_id** (from the file name) and loads or processes batches in order.
  Q1-Q3 are then computed over **all batches together**. Distinct host counts **cannot be added up across
  batches**, so per-batch partial results would give wrong Q2/Q3 answers.
- `avg_batch_size = total_records / num_batches` (non-empty batches only).
- Delete `work/<run_id>/` after the run, since each run copies about 360 MB.

## 2. Pipeline invocation
```
<pipeline> --run-id <run_id> --batches work/<run_id>/batches --out out/<run_id>
```
- MongoDB: `python mongo/pipeline.py --run-id … --batches … --out …`
- Pig: `pig -x local -param batches=… -param out=… pig/etl.pig`
  (load with `PigStorage('\u001f', '-tagFile')`: \u001f never occurs in the logs, and the file name gives the batch_id)
- Hive: `bash hive/run_hive.sh <batches> <out>` → `hive --hivevar batches=… --hivevar out=… -f hive/etl.hql` (local mode)
- MapReduce: `bash mapreduce/run_mr.sh <batches> <out>` → `hadoop jar mapreduce/nasa-mr.jar nasa.NasaLogETL <batches> <out>` (local mode)
- Exit code 0 = success. Anything else makes the controller mark the run `failed`.

## 3. Pipeline output (in `out/<run_id>/`)
**Tab-separated, no header, UTF-8.** Paths contain commas, so CSV won't work.
Each item may be a single file `q1.tsv` **or** a directory `q1/` of `part-*` files (Pig/Hive/MR default).

| Item | Columns (in this order) |
|---|---|
| `q1` | log_date (YYYY-MM-DD), status_code, request_count, total_bytes |
| `q2` | resource_path, request_count, total_bytes, distinct_host_count (20 rows, sorted count desc, path asc) |
| `q3` | log_date, log_hour, error_request_count, total_request_count, error_rate (unrounded float), distinct_error_hosts |
| `batch_stats` | batch_id, record_count, malformed_count (one row per batch) |

Check with: `python3 -I spec/compare.py spec/expected/sample out/<run_id>`

## 4. Loader → PostgreSQL (`sql/schema.sql`, database `nasa_logs`)
One transaction per run:
1. `INSERT runs` (status `running`, started_at = timer start)
2. `INSERT batches` from batch_stats
3. `INSERT q1/q2/q3` rows. Each row gets `pipeline, run_id, executed_at`, and
   `batch_id = last batch ID` (the result covers batches 1..N). Q2 also gets `rank_no` 1-20.
4. `UPDATE runs` with totals, num_batches, avg_batch_size, executed_at = now(), status `success`
5. `COMMIT` → **stop the timer** → `UPDATE runs SET runtime_sec = …`

When using Postgres `COPY`, use `FORMAT csv, DELIMITER E'\t', QUOTE E'\x01'` (or parameterised inserts),
because text-format COPY treats `\` in paths as an escape character.

## 5. Run ID
`<pipeline>_<YYYYMMDD>_<HHMMSS>`, e.g. `mongodb_20261117_143005`. Pipeline names are fixed:
`mongodb`, `pig`, `hive`, `mapreduce` (`reference` is used only for the answer key).

## 6. Report (not timed)
`python report/report.py [--run-id ID | --latest] [--pipeline P]` reads only from Postgres and prints:
- run metadata: pipeline, run_id, runtime, batch size, number of batches, batch IDs (1..N),
  avg batch size, total and malformed records, executed_at
- per query: query name, then the result table (Q3 error_rate shown to 4 dp)
- optional: compare the latest run of each pipeline side by side
