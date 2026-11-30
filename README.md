# Multi-Pipeline ETL & Reporting for NASA Web Logs (DAS 839)

**Report:** [docs/Final_Report.pdf](docs/Final_Report.pdf) · **Video:** [Google Drive](https://drive.google.com/file/d/14Ijyg3xPAA4YNgEEas9lNtoAyVJohBRx/view) ([timeline](docs/VIDEO.md))

| Team member | Roll no. | Phase 2 pipeline |
|---|---|---|
| Tejas Kollipara | BT2024147 | MongoDB |
| Hasini Yamsani | BT2024133 | MapReduce |
| Harsha Vardhan Doppalapudi | BT2024106 | Pig |
| Vinay Reddy Y | BT2024174 | Hive |

The same ETL and the same 3 queries run on **MongoDB, Pig, Hive or MapReduce** (the user picks one).
Results go into **PostgreSQL**, and a report shows them together with runtime and batch stats.

**All four pipelines work end to end** and give identical Q1/Q2/Q3 results on the full data (checked against the
answer key with `spec/compare.py` and against each other in SQL with `report.py --compare`).

## Read these first
| File | What it is |
|---|---|
| [spec/parsing_rules.md](spec/parsing_rules.md) | The parsing rules and query definitions every pipeline must follow |
| [spec/output_contract.md](spec/output_contract.md) | Batching, the pipeline's command line, output files, loader steps, report |
| [sql/schema.sql](sql/schema.sql) | PostgreSQL schema (`runs`, `batches`, `q1_*`, `q2_*`, `q3_*`, view `v_run_summary`) |
| [spec/reference.py](spec/reference.py) | Plain-Python reference implementation (the answer key, **not** a graded pipeline) |
| [spec/compare.py](spec/compare.py) | Checks a pipeline's output against the answer key |

## Layout
```
controller/   run.py: pipeline menu, batching, timer, calls pipeline + loader
              make_batches.py: dev helper that writes batch files only
              run_experiments.sh: all 4 pipelines x several batch sizes (runtime study)
mongo/        MongoDB pipeline (pipeline.py: aggregation framework)
pig/          Pig pipeline (etl.pig, test_pig.sh, setup_wsl.sh)
hive/         Hive pipeline (etl.hql, run_hive.sh, test_hive.sh, setup_hive_mac.sh / _wsl.sh)
mapreduce/    Java MapReduce pipeline (src/nasa/NasaLogETL.java, build.sh, run_mr.sh, test_mr.sh)
report/       loader.py (pipeline output → Postgres) + report.py
webui/        browser front end: run a pipeline live, results, PostgreSQL rows, compare, runtime charts (start.sh)
sql/          schema.sql
demo.sh       terminal version of the demo (the video uses webui/)
docs/         Final_Report.pdf, VIDEO.md (timeline), sample_outputs/, screenshots/, report_source/
spec/         rules, contract, reference implementation, compare, expected outputs, edge_cases.log
data/         raw logs (git-ignored)    work/  batch files (git-ignored)    out/  pipeline output (git-ignored)
```

## One-time setup (each machine)
```bash
mkdir -p data && cd data
curl -O https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
curl -O https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz
gunzip -k *.gz                           # decompression is the ONLY allowed preprocessing
head -n 20000 NASA_access_log_Jul95 > sample.log   # dev-only test slice
cd ..
createdb nasa_logs && psql -d nasa_logs -f sql/schema.sql    # first setup only: schema.sql drops and recreates the tables
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
bash hive/setup_hive_mac.sh              # Hive 3.1.3 and its jar fixes (WSL: hive/setup_hive_wsl.sh)
source demo_env.sh                       # from the repository root; edit its paths for your machine. Creates Hive's metastore on first use
```

## Running the tool
```bash
source demo_env.sh                                                    # Mac: Java 8, Hadoop, Pig, Hive on PATH, starts MongoDB
.venv/bin/python controller/run.py                                    # interactive menu
.venv/bin/python controller/run.py --pipeline mongodb --batch-size 100000 --report
.venv/bin/python controller/run.py --pipeline pig --batch-size 100000 --report
.venv/bin/python controller/run.py --pipeline hive --batch-size 100000 --report
.venv/bin/python controller/run.py --pipeline mapreduce --batch-size 100000 --report
.venv/bin/python report/report.py --latest | --list | --compare | --runtimes | --run-id ID [--all]
bash controller/run_experiments.sh 25000 100000 500000                # runtime study, all pipelines
bash demo.sh                                                          # terminal demo, step by step
bash webui/start.sh                                                   # web UI on http://127.0.0.1:8839 (see webui/README.md)
```
Engines (all local mode, Java 8): Apache Pig 0.17.0 (`PIG_MODE` to override), Hadoop 3.4.3 for MapReduce
(`MR_MODE=yarn` for a cluster), Hive 3.1.3 with an embedded Derby metastore (`bash hive/setup_hive_mac.sh`). Needs MongoDB on localhost:27017 (`MONGO_URI` to override) and Postgres database `nasa_logs` (`PG_DSN` to override).
Python deps: `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt`

## Testing your pipeline
| Input | Batch size | Answer key |
|---|---|---|
| `data/sample.log` (first 20k lines of Jul95) | 5000 | `spec/expected/sample` |
| `spec/edge_cases.log` (29 real edge-case lines, 12 malformed, incl. 2 valid requests with a Ctrl-A byte) | 10 | `spec/expected/edge` |
| both full files | 100000 | `spec/expected/full` |

```bash
python3 -I spec/compare.py spec/expected/sample out/<run_id>
```
To regenerate an answer key: `python3 -I spec/reference.py --batch-size 5000 --out spec/expected/sample data/sample.log`

## Facts about the data (both files)
- 3,461,613 records, **12 malformed** (1 truncated line, 7 binary-junk requests, 4 one-token requests). All are in `spec/edge_cases.log`.
- 33,904 records have bytes `-` (→ 0). Every timestamp is in `-0400`.
- Paths contain commas (`/cgi-bin/imagemap/countdown?99,176`), so all intermediate files are **TSV**.
- One path contains a tab, so requests are split on `\s`, not only spaces.
- Early August 1995 has a gap (server outage), so Q3 has 1369 hours, not 1488.

## Per-pipeline test scripts
`bash pig/test_pig.sh`, `bash hive/test_hive.sh`, `bash mapreduce/test_mr.sh` (edge + sample answer keys).
The controller copies the raw files into batch files of N **unchanged** lines; all parsing and cleaning happens
inside the selected pipeline.
