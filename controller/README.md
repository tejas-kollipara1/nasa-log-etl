# Controller
- `run.py`: the tool's entry point. Choose one of the four pipelines (menu or `--pipeline mongodb|pig|hive|mapreduce`)
  and a batch size. It cuts the input into batch files, runs the pipeline, loads the results into Postgres, and
  times read start → DB commit. Pig/Hive/MapReduce logs go to `out/<run_id>/<pipeline>.log`.
- `make_batches.py`: dev helper that writes batch files without running anything.
- `run_experiments.sh [sizes…]`: runs all four pipelines one after another at each batch size (default
  50000 100000 500000), then prints `report.py --runtimes` and `--compare`.

See spec/output_contract.md sections 1, 2 and 5.
