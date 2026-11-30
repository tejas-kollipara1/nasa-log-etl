# Loader + Report (done)
- `loader.py`: called by the controller. Reads `out/<run_id>/{q1,q2,q3,batch_stats}` (a `.tsv` file or a
  `part-*` folder) and inserts runs, batches and results in a single transaction.
- `report.py`: `--latest [--pipeline P]`, `--run-id ID`, `--list`, `--compare` (latest run of each pipeline,
  plus an SQL check that their results are identical), `--all` to print every row.
