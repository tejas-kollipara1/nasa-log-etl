# Shared Parsing & Query Rules

**Every pipeline (MongoDB, Pig, Hive, MapReduce) must follow these rules exactly.**
If you need to change a rule, change it here first, tell everyone, and re-run `spec/reference.py`.

`spec/reference.py` implements these rules in plain Python. Its output in `spec/expected/` is the
answer key. Run `spec/compare.py` against it to check your pipeline.

---

## R0. Reading input
- Input = the raw, decompressed official files, in this order:
  `NASA_access_log_Jul95`, then `NASA_access_log_Aug95`. **No other preprocessing is allowed.**
- One line = one record. Lines end with `\n` (the files contain no `\r`).
  The last line of Jul95 has no trailing newline. It still counts as a record (and it is malformed).
- Decode as **UTF-8, replacing invalid bytes**. Hadoop/Java does this by default.
  In Python use `open(p, encoding="utf-8", errors="replace")`. About 17 lines contain binary junk,
  and MongoDB rejects strings that aren't valid UTF-8.

## R1. Line regex
```
^(\S+) \S+ \S+ \[([^\]]+)\] "(.*)" (\d{3}) (\S+)$
```
Groups: 1 = host, 2 = timestamp, 3 = request, 4 = status, 5 = bytes.
Use **ASCII semantics** for `\s`/`\S`. This is the default in Java (Pig, Hive) and in MongoDB's PCRE.
In Python, pass `re.ASCII`.

| Where | How to write it |
|---|---|
| Pig | `REGEX_EXTRACT_ALL(line, '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$')`. The regex must match the **whole** line, or the result is null. |
| MongoDB | `{$regexFind: {input: "$line", regex: '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$'}}` (as a Python string, use `r'...'` with single backslashes) |
| Hive | `line RLIKE '…'` + `regexp_extract(line, '…', n)` over a one-column raw-line table, same doubled-backslash form as Pig (anchored, so `find()` == whole-line match) |
| MapReduce (Java) | `Pattern.compile("^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] \"(.*)\" (\\d{3}) (\\S+)$").matcher(line).matches()` |

## R2. Timestamp → log_date, log_hour
The timestamp looks like `01/Jul/1995:00:00:01 -0400` (every record is in `-0400`).
- **Take the parts out of the string. Do not use date-parsing functions.** `ToDate`, `$dateFromString` and
  Hive `from_unixtime` may convert to UTC, which shifts records into other hours and days.
- `day = chars 0-1`, `mon = chars 3-5`, `year = chars 7-10`, `hour = chars 12-13`
- `log_date = 'YYYY-MM-DD'`, e.g. `1995-07-01`. Map month names Jan..Dec to 01..12.
- `log_hour` = the integer 0-23 (no leading zero in the output).
- `timestamp` is kept as the original string.

## R3. Request → http_method, resource_path, protocol_version
Apply this to group 3:
```
^\s*(\S+)\s+(\S+)(?:\s+(\S+))?.*$
```
- method = token 1, path = token 2, protocol = token 3, or **NULL** if there is no token 3.
- Tokens after the 3rd are ignored. Real examples:
  `GET /images/NASA-logosmall.gif align=left HTTP/1.0` gives protocol `align=left`, and
  `GET /welcome.html ` (trailing space) gives protocol NULL.
- Split on **any whitespace** (`\s`), not only spaces. One Jul95 line has a tab inside the path.
- Values are kept exactly as they appear: no lower-casing, URL decoding or query-string stripping.
  `/cgi-bin/imagemap/countdown?99,176` stays as it is (it contains a comma, which is why output files are TSV).

## R4. Status and bytes
- `status_code` = group 4 as an integer.
- `bytes_transferred` = group 5 as an integer. **`-` becomes 0.**

## R5. Malformed records
A record is **malformed** if any of these is true:
1. it doesn't match the line regex (R1),
2. the timestamp doesn't have the R2 shape, or the month is not Jan..Dec,
3. the request has fewer than 2 tokens (R3 doesn't match),
4. bytes is neither `-` nor all digits.

Malformed records are **counted per batch and reported, never silently dropped**.
They are left out of Q1-Q3. Expected counts: **Jul95 = 6, Aug95 = 6, total 12**
(1 truncated line `alyssa.p` (R1); 7 binary-junk requests and 4 one-token requests such as `"?"` and
`"huttle/countdown/"` (R3)). `spec/edge_cases.log` contains all 12.

## Query rules
All queries run over **all valid records from all batches together** (see `output_contract.md`, batching).

**Q1 Daily Traffic Summary**: group by (`log_date`, `status_code`).
Output `log_date, status_code, request_count, total_bytes`. Expected: 290 rows on the full data.

**Q2 Top Requested Resources**: group by `resource_path`. Compute `request_count = COUNT(*)`,
`total_bytes = SUM(bytes)`, `distinct_host_count = COUNT(DISTINCT host)`.
Sort by **request_count DESC, then resource_path ASC** (tie-break) and keep the first 20.
Expected #1: `/images/NASA-logosmall.gif 208798 131778402 81518`.

**Q3 Hourly Error Analysis**: group by (`log_date`, `log_hour`).
- error = `400 <= status_code <= 599`
- `error_request_count` = number of error records, `total_request_count` = all valid records in that hour
- `error_rate = error_request_count / total_request_count` as a **floating-point** division.
  **Do not round** in the pipeline (MongoDB and Pig round halves differently). The report shows 4 dp.
- `distinct_error_hosts` = COUNT(DISTINCT host) over error records only. It is 0 when there are no errors.
- Only hours with at least one valid record appear. Expected: 1369 rows (there is a gap in early Aug 1995
  when the server was down, so it is not 62×24).

Host values are compared exactly (case-sensitive, no DNS lookups).

## Expected numbers (batch size 100,000, both files)
| | |
|---|---|
| total records | 3,461,613 |
| malformed | 12 |
| valid | 3,461,601 |
| batches | 35 (the last one has 61,613 records) |
| avg batch size | 98,903.23 |
| Q1 / Q2 / Q3 rows | 290 / 20 / 1369 |
