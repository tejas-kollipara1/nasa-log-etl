# MapReduce pipeline (Java, Hadoop 3.4.3)

Entry point (normally started by controller/run.py):
`bash mapreduce/run_mr.sh <batches_dir> <out_dir>`, which runs
`hadoop jar mapreduce/nasa-mr.jar nasa.NasaLogETL <batches_dir> <out_dir>` in local mode
(LocalJobRunner on the local file system; `MR_MODE=yarn` submits to a cluster instead).
The jar is rebuilt automatically from `src/` by `build.sh` whenever the source is newer.

Source: [src/nasa/NasaLogETL.java](src/nasa/NasaLogETL.java), a single file with the mapper, combiner, reducers and driver.

## Job chain
| Job | Phase | What it does |
|---|---|---|
| 1 parse + aggregate | **map** | Reads raw lines (`TextInputFormat`). The batch_id comes from the split's file name (`batch_000007.log` → 7). Applies R1 to R5 with `java.util.regex` (`Matcher.matches()`, so the whole line must match, same as Pig). Emits **tagged keys**: `B⇥batch` → (1, malformed) for every record; for valid records also `Q1⇥date⇥status` → (1, bytes), `Q2⇥path` → (bytes, host), `Q3⇥date⇥hh` → (is_error, host) |
| | **combine** | Sums the additive `B` / `Q1` values on the map side, which cuts the shuffle. `Q2`/`Q3` values pass through unchanged because distinct hosts can't be pre-aggregated as a number |
| | **reduce** | Per key: counts and sums. **Distinct hosts** = size of a `HashSet` of the host values for that one key (at most 81,518 hosts for the busiest path). `error_rate` = `(double) errors / total`, not rounded. Writes `batch_stats/`, `q1/`, `q3/`, `q2all/` with `MultipleOutputs` + `LazyOutputFormat` |
| 2 top-20 | **map** | Classic Top-N pattern: each mapper keeps a local `TreeSet` of its 20 best `q2all` rows (count desc, path asc) and emits them in `cleanup()` |
| | **reduce** | One reducer merges the local lists into the global top 20 → `q2/` |

The driver then moves job 1's outputs into `out/<run>/{q1,q3,batch_stats}/part-r-*` and deletes the temporary `_job1/` folder.

## Design choices (viva)
- **One pass over the data for all three queries.** Tagged composite keys let a single map phase feed every query
  and the batch stats. Separate jobs per query would read 360 MB of input four times.
- **Malformed records are never dropped silently.** Every record emits a `B` key with its malformed flag, so
  batch_stats counts all records. A Hadoop counter (`nasa:malformed`) shows the total in the job log.
- **Zero-padded keys** (`000007`, hour `07`) make the shuffle's lexicographic sort match numeric order, so
  q1/q3/batch_stats come out sorted. The padding is removed when the rows are written.
- **Top-N in a second job** instead of sorting all ~90k paths: each mapper sends at most 20 rows to the single reducer.
- **Same regexes as every other engine** (copied from `spec/parsing_rules.md`). Java regex is ASCII for `\s`/`\S` by
  default, and `Text.toString()` decodes UTF-8 with replacement (rule R0).

## Test
`bash mapreduce/test_mr.sh` runs the edge (batch 10) and sample (batch 5000) answer keys.
Full data: `python controller/run.py --pipeline mapreduce --batch-size 100000`, then
`python3 -I spec/compare.py spec/expected/full out/<run_id>`. All four outputs match.
