# Video presentation

- **Video:** https://drive.google.com/file/d/14Ijyg3xPAA4YNgEEas9lNtoAyVJohBRx/view
- **Folder:** https://drive.google.com/drive/folders/1fOFOaBb6nAAPpXQl7k-hCLrMmmWkObCn

Length 22:57. Slides come first, then the live demo in the web UI. Waiting time during the pipeline runs is cut.
Times below are approximate.

| Time | Presenter | Content |
|---|---|---|
| 0:00 | Tejas | Team, problem and dataset, architecture, preprocessing and ETL, MongoDB pipeline |
| 2:45 | Harsha | The three queries, parsing rules, anatomy of a log line, malformed records, Pig pipeline |
| 6:45 | Vinay | Hive pipeline, PostgreSQL schema and loader, reporting, batching, runtime results |
| 10:30 | Hasini | MapReduce pipeline, correctness checks, comparison of the four pipelines, lessons |
| 12:45 | All four on camera | Live demo: see the table below |

| Requirement | Where in the video |
|---|---|
| Interface for pipeline selection, batch size | 13:00 |
| Live run: MapReduce (`mapreduce_20261129_231834`) | 14:30 started, 15:45 finished |
| Live run: MongoDB (`mongodb_20261129_232436`) | 16:45 running, 17:15 finished |
| Storage in PostgreSQL: schema, batches, result rows | 17:30 to 18:00 |
| Report with runtime and batch statistics | 18:15 |
| Results of Q1, Q2 and Q3 | 18:30 to 18:55 |
| Live run: Pig (`pig_20261129_234045`) | 20:15 running, 20:30 finished |
| Live run: Hive (`hive_20261130_000204`) | 21:45 running, 22:00 finished |
| Results identical on all four engines | 22:30 |

All four runs use the full data (3,461,613 records) with batch size 100,000. Their reports and answer-key checks are in
`sample_outputs/video_demo_runs/`.
