# MongoDB pipeline (done, matches the answer key on the full data)

`python mongo/pipeline.py --run-id ID --batches DIR --out DIR` (normally started by controller/run.py)

## How it works
| Step | Where | What |
|---|---|---|
| Ingest | Python → `raw_logs` | each batch's raw lines inserted **unchanged** as `{batch_id, line}` (`insert_many`). Index on `batch_id` |
| Parse (per batch) | aggregation on `raw_logs` | `$match batch_id` → `$regexFind` (R1 line, R2 timestamp, R3 request) → `$indexOfArray` month lookup → malformed flag → `$project` typed fields → **`$merge` into `parsed_logs`** |
| Q1 | aggregation on `parsed_logs` | `$match malformed:false` → `$group {date, status}` with `$sum` |
| Q2 | 〃 | `$group {path, host}` then `$group path`: the number of (path, host) groups = distinct hosts. `$sort count desc, path asc`, `$limit 20` |
| Q3 | 〃 | `$group {date, hour, host}` with totals/errors, then `$group {date, hour}`: hosts with errors > 0 = distinct error hosts. `$divide` for error_rate |
| batch_stats | 〃 | `$group batch_id` → record and malformed counts |

`raw_logs` and `parsed_logs` are dropped at the start of each run, so after a run they hold that run's data
(you can inspect them in `mongosh` / Compass during the demo).

## Design choices (viva)
- **All parsing happens inside MongoDB**: Python never splits a line. That satisfies "the core processing must
  genuinely happen in the selected technology".
- **Two-level `$group` instead of `$addToSet`** for distinct hosts: there's no large set in memory per group, and it
  scales with `allowDiskUse`. It's also the classic way to do COUNT DISTINCT in MapReduce-style systems.
- **Timestamp parts come from the regex, not `$dateFromString`**, so there's no timezone conversion. This keeps the result identical to Pig and Hive.
- **Per-batch `$merge`**: each batch is parsed as soon as it's loaded. The final queries run over all batches, because
  distinct counts can't be added up across batches.
- Lines are decoded as UTF-8 with replacement: MongoDB rejects invalid UTF-8, and about 17 lines contain binary junk.

## Measured (MacBook, batch size 100,000, both files)
Runtime 225.7 s total (run mongodb_20261118_151453): batching 2.7 s, insert 30.3 s, parse 142.9 s, queries 48.3 s, load 0.4 s.
Repeated runs on the same laptop vary between about 196 s and 226 s; the per-batch regex parse is always the largest part.
