# pqlint

Lint Parquet files using only their footer metadata. No row data is read.

Worked examples (in Indonesian) with real output: [docs/contoh-penggunaan.md](docs/contoh-penggunaan.md).
Demo data: `uv run python examples/make_demo_data.py demo`.

```
uv sync
uv run pqlint path/to/file.parquet          # a file, or a directory (recursive)
uv run pqlint data/ --summary-only          # dataset-level summary only
uv run pqlint data/ --details               # several files: also list every file's findings
uv run pqlint data/ --color never           # auto (default) colors only on a terminal; honors NO_COLOR
uv run pqlint data/ --json                  # machine-readable: {"summary": ..., "files": [...]}
uv run pqlint data/ --fail-under 80         # exit 1 if any file scores below 80
```

Output is plain-text tables sized to the terminal. A single file shows a header and a findings
table (`LEVEL | RULE | FINDING`, with the affected columns and the recommendation under each
finding):

```
asp-so-idr-df.parquet
  Score 90/100  ·  33,646,597 rows · 673 row groups · 245.00 MiB
  Writer parquet-cpp-arrow version 21.0.0

  LEVEL    RULE             FINDING
  ───────  ───────────────  ─────────────────────────────────────────────────────────────
  WARNING  row-group-small  672 of 673 row groups are under 32.00 MiB uncompressed and ...
                            → Raise the writer's row group size; ...
  HINT     sort-candidates  Row group min/max ranges overlap heavily in 5 column(s) ...
                            overlap: dc 100%, idr 100%, store 100%, kode_store 99%, ...
```

Several files get an overview table instead (score, rows, row groups, size, and the rules that
fired under each path); add `--details` for every file's findings table. Then comes the dataset
summary. `--json` output is unaffected by the text options.

Each file gets a score from 0 to 100 and a list of findings with recommendations.
When more than one file is scanned, a dataset summary follows: file count, total rows and
bytes, file size min/median/max, mean score, how many files each rule affects, the lowest
scoring files, and the number of distinct values per Hive-style partition key (`k=v`
directories). Unreadable files are counted and left out of the statistics.

Exit status: 0 on success, 1 if a file scores below `--fail-under`, 2 if any file could not
be read or no Parquet files were found.

| Rule | Severity | Meaning |
|---|---|---|
| `small-file` | warning | file is below 8 MiB |
| `row-group-small` / `row-group-large` | warning | row groups under 32 MiB *and* under 1M rows, or over 1 GiB (uncompressed) |
| `missing-stats` | warning | column chunks without min/max statistics |
| `uncompressed` | warning | column stored without a compression codec |
| `dictionary-ineffective` | info | dictionary page of 1 MiB or more (heuristic) |
| `all-null-column` | info | column contains only nulls |
| `sort-candidates` | hint | columns whose row group min/max ranges overlap heavily (see below); never lowers the score |

`sort-candidates` ranks columns by the fraction of row group pairs whose min/max ranges
intersect (0% = every row group holds its own range, so engines can skip them; 100% = every
pair overlaps, so a filter on that column skips nothing). A high percentage means sorting or clustering
by that column would help *if queries filter on it*; the footer cannot know that, so treat the
list as candidates. It is about filter speed, not file size: for size, use `pqlint suggest-sort`
(below). Skipped: columns without stats in every row group, constant, boolean and floating-point
columns, list columns, columns already declared sorted in the footer, and files with fewer
than 4 row groups.

Thresholds live in `pqlint.Config`.

```
uv run pytest -q
```

## Compaction

Unlike linting, `compact` reads and writes row data. It merges files (same schema) into one
output file with larger row groups, optionally sorted. Inputs are never modified.

```
uv run pqlint compact data/ -o merged.parquet                       # streaming, low memory
uv run pqlint compact data/ -o merged.parquet --sort-by dc,store    # sort (in memory or bucketed)
uv run pqlint compact big.parquet -o out.parquet --sort-by dc,store --memory-limit 2G
uv run pqlint compact in.parquet -o out.parquet --sort-by ts:desc --row-group-rows 1000000
uv run pqlint compact data/ -o merged.parquet --sort-by dc --dry-run   # plan only
uv run pqlint compact data.parquet -o out.parquet --sort-by auto       # suggest-sort picks the order
```

- Without `--sort-by` batches are streamed, so memory stays near one row group, and the row
  group size shrinks automatically if free RAM is low.
- `--sort-by auto` runs `suggest-sort` first (it reads a sample, also with `--dry-run`), shows the order it chose and its
  estimated size, then compacts with it; the order is ascending, and `auto` cannot be mixed with column names (a column
  really named `auto` is `auto:asc`). If no order pays off it compacts unsorted. On the 33.6M-row example it chose
  `category,dc,store,item_code_b2b` (estimated 12.9 MiB, real 13.55 MiB from 245 MiB). A leading key with one huge value
  (here 5.7M rows of one `category`) still needs that value to fit in memory, as with any bucketed sort.
- With `--sort-by` (nulls last, `:desc` for descending) the peak memory is estimated from
  sampled row groups. If the whole sort fits in available RAM (or `--memory-limit`), it runs in
  memory. If not, it is **bucketed**: one pass counts the values of the first sort column, rows
  are routed into temporary files by ranges of that column, then each bucket is sorted on its own
  and appended. The result is identical to the in-memory sort; memory is bounded by the largest
  bucket, and temporary disk of about the input size is used next to the output. One value of
  the first sort column cannot be split, so if a single value is too large the run is refused
  unless `--force`. The sort is declared in the footer (`sorting_columns`).

  Several buckets can be sorted at once (`--threads N`, default 1): each bucket then gets
  its share of the memory, so there are more, smaller buckets, and the number of buckets in
  flight is lowered when memory is short. The result does not depend on `--threads`.

  Example: a 33.6M-row file needing ~10.5 GiB to sort in memory was sorted by `dc,store` on a
  machine with 3.6 GiB free and shrank from 245 to 49 MiB (peak RSS 2.3 GiB). Sorting buckets
  in parallel gave **no reliable speed-up there**: three alternating runs took 64-74 s with
  `--threads 1` and 56-76 s with `--threads 4` (run-to-run noise is about 10 s). The output is
  identical row for row either way. Most of the time is in the serial first pass and in
  writing, not in sorting.
- `--compression-level N` sets the codec level of the output (zstd 9 shrank the 33.6M-row example from
  49.2 to 42.4 MiB with no visible extra time; zstd's default is 1). The codec and level are checked
  before anything runs, so an unsupported combination (e.g. snappy with a level) is a clean error.
- The output is written to a temporary file, checked for row count and schema, then renamed.
  An existing output needs `--overwrite`, and the output may not be one of the inputs.
- Other options: `--compression` (default `zstd`), `--row-group-rows`, `--memory-limit`.

## Choosing a sort order for file size

```
uv run pqlint suggest-sort data.parquet                    # measure which --sort-by makes it smallest
uv run pqlint suggest-sort data.parquet --start-with dc    # keep dc first (e.g. the main filter)
uv run pqlint suggest-sort data.parquet --threads 4        # parallel trials (default: automatic, max 8)
```

How small a sorted file gets depends on run lengths and on how columns depend on each other,
which only the data shows, so this reads a sample (it writes nothing):

- The sample keeps **every row of a random subset of one entity column** (picked automatically:
  the column with the most distinct values that is not an id, e.g. a store code). A sample of
  row groups or random rows breaks up the groups that make sorted data compress well and gave
  estimates off by 35% to 3x on a real file; the entity sample landed within about 5%.
- Floating-point columns (measures), near-unique columns (ids), constant columns and columns that
  group rows exactly like another one (item code vs item name) are not tried as keys.
- Whole orders are compared: the best of a greedy order and the cardinality-ascending and
  -descending orders is improved by moving one column at a time, then keys that barely change the
  size are dropped. Growing an order one best key at a time stopped on a worse order, because
  the good one only pulls ahead after three or four keys.
- The output lists the chosen order step by step with estimated sizes and the `pqlint compact`
  command to run.

On the 33.6M-row example it recommended `category,dc,store,item_code_b2b` (13.4 MiB after
compaction) where `dc,store` gave 50 MiB; the best order found by hand was 12.9 MiB. It takes
about 24 seconds there (86 s before the trials ran in parallel; `--threads 1` takes 53 s). The
recommendation and estimated sizes do not depend on the thread count.

## Viewing one file

```
uv run pqlint view data.parquet                  # writes data.pqlint.html in the current directory
uv run pqlint view data.parquet -o report.html --open
```

Writes one self-contained HTML page (no server, no network requests, light/dark aware) from the
footer only: score and findings, a bar per row group (uncompressed vs compressed, with the
row-group threshold when it is within range), a sortable per-column table (sizes, share,
nulls, codec, encodings, missing stats) and the min/max range of every row group for a chosen
column, so overlapping row groups are visible. A single file for now; folders are refused.

## License

MIT
