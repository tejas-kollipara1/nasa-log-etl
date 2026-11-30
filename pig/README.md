# Pig pipeline (done, matches the answer key on sample, edge and full data)

Entry point (normally started by controller/run.py):
`pig -x local -param batches=DIR -param out=DIR pig/etl.pig`

| Step | Pig Latin |
|---|---|
| Load | `PigStorage('\u001f','-tagFile')`: whole raw line = one field; file name `batch_000007.log` → batch_id 7 |
| Parse | `REGEX_EXTRACT_ALL` for R1 (line), R2 (timestamp), R3 (request); CASE month → 01–12 |
| Clean | bytes `-` → 0; missing protocol → NULL; malformed flag; `SPLIT parsed INTO good, bad` |
| Q1 | `GROUP valid BY (log_date, status_code)`, `COUNT_STAR`, `SUM` |
| Q2 | `GROUP BY resource_path`, nested `FOREACH { DISTINCT host }`, `ORDER count DESC, path ASC`, `LIMIT 20` |
| Q3 | `GROUP BY (log_date, log_hour)`, nested `FILTER` 400–599 + `DISTINCT host`, error_rate as double (unrounded) |
| batch_stats | grouped from **all** records (before the split), so malformed ones are counted |

Test: `bash pig/test_pig.sh` (edge + sample answer keys).
Setup: Mac → Pig 0.17.0 tarball + Java 8, then `source demo_env.sh`; WSL → `bash pig/setup_wsl.sh`.
Measured on the MacBook (batch size 100,000, both files): 182.1 s end to end, identical to MongoDB in `report.py --compare`.
