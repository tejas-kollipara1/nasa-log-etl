# Web front end

A browser UI over the same tool. It doesn't re-implement any part of the ETL:
- **Run** starts `controller/run.py` as a subprocess, with the same flags you'd type on the command line.
- **Results** are read back from the PostgreSQL tables that `report/report.py` reads.
- **Compare** calls `report.compare_data()`, the same SQL equivalence check as `report.py --compare`.

```bash
bash webui/start.sh            # sources demo_env.sh (engines on PATH, starts mongod), then serves the UI
open http://127.0.0.1:8839     # --port N or PORT=N to change the port
```
It uses only the standard library plus psycopg and pymongo, which are already in `requirements.txt`. There's no
build step and no CDN, so it works offline. The server binds to 127.0.0.1 only.

## Pages
| Page | What it shows |
|---|---|
| **How it works** | The architecture, explained live for the video. **Data flow:** click each step from the raw log to the report; each one has a "Show the code" link. **Preprocessing & batching:** what happens outside the engine (gunzip, byte-for-byte batch copies, the one `\n` added after Jul95's last line), the real first bytes of both files, a batch calculator, and why queries run over all batches. **Malformed records:** rules R1–R4, all 12 malformed lines in the full data with their raw bytes, rule and batch, plus a PostgreSQL check that every engine counted them in the same batches. **Engines & code:** the steps of each pipeline; clicking a step jumps to it in the real source. **Design decisions:** 10 decisions, each with its reason. Deep links: `#/arch?tab=malformed`, `#/arch?tab=engines&engine=hive` |
| **Run pipeline** | The four engines as cards. A card is disabled when its engine isn't available on this machine. Below them: input choice (full logs / sample / edge cases), batch size with presets, and a live preview of the number of batches, the final batch size and the average batch size. The exact `controller/run.py` command is shown before it runs. During a run: a phase stepper (batching → engine → PostgreSQL load → done), a timer, and the controller output plus the engine's own log (`out/<run_id>/<pipeline>.log`), both streamed live. Cancel stops the engine's whole process group. |
| **Runs & results** | Every row of `runs`, filterable by pipeline, input and status. A run's page shows: runtime, records, malformed, batch IDs, batch size, average batch size; a per-batch chart; and Q1 (daily chart + table), Q2 (top-20 bars + table) and Q3 (date × hour heatmap + table). Each table can be sorted, filtered and exported to CSV. |
| **PostgreSQL** | What is physically stored for one run, read straight from the tables: the schema (with `pipeline`, `run_id`, `batch_id`, `executed_at` highlighted on every result table), the `runs` row, every `batches` row, the stored Q1/Q2/Q3 rows and the row counts from `v_run_summary`. Each card shows the exact SQL it ran. The SQL is fixed on the server; the browser only picks the run. |
| **Compare pipelines** | The latest successful run of each pipeline on one input (optionally one batch size): an IDENTICAL/DIFFERENT matrix for Q1–Q3, runtimes, a check that record and malformed counts agree, and an **answer key** check: the rows each pipeline stored in PostgreSQL against `spec/expected/<input>` (the output of `spec/reference.py`), with the same rules as `spec/compare.py`. |
| **Runtime experiments** | The mean runtime of every full-data run by batch size × pipeline, with min–max whiskers, plus the pivot table. |

Links work directly, e.g. `#/runs/<run_id>?tab=q3`, `#/db?run=<run_id>` or `#/compare?dataset=full&batch=100000`.
Only one run can be active at a time, so experiments stay sequential. The UI accepts only the three fixed inputs,
the four pipeline names and a positive integer batch size; it never takes file paths from the browser.

## API (JSON)
`GET /api/status` · `GET /api/runs` · `GET /api/runs/<run_id>` · `GET /api/compare?dataset=full|sample|edge&batch_size=N` ·
`GET /api/runtimes` · `GET /api/db?run_id=` · `GET /api/answerkey?dataset=full|sample|edge&batch_size=N` · `GET /api/arch/raw` · `GET /api/arch/malformed?batch_size=N` · `GET /api/arch/source?key=mongodb|pig|hive|mapreduce|controller|loader|schema|rules` · `POST /api/run {pipeline, dataset, batch_size}` · `GET /api/job?since=&engine_since=` · `POST /api/job/cancel`
