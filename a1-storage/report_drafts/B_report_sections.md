# Report sections of person B (draft)

Sections 3, 4 (queries), 5, 7 and 8 of the report structure (assignment, Section 4).
Every `⟨...⟩` is a value to copy from the file named in it **after the final run**. Do not type numbers by hand
from memory and do not keep any placeholder in the final report. Text in *italics in brackets* is a hint to delete.

---

## 3. Measurement procedure

All query timings come from `notebooks/03_queries_partitioning.ipynb`; raw values are in `results/results_queries.json`.

* **Queries** (variant 3): Q1 full scan of all rows and columns materialised with the `noop` sink; Q2 `avg(tip_amount)`;
  Q3 `count(*)` and `sum(tip_amount)` for `pickup_date` between 2024-05-13 and 2024-05-19.
* **Repetitions.** One warm-up run, excluded from the results, then 3 timed runs. We report the median and the spread
  (max - min) of the timed runs.
* **Fresh state per run.** Before every run `spark.catalog.clearCache()` is called and the DataFrame is created again.
  The timed interval starts before `spark.read...load()`, so it includes file listing and schema resolution
  (as in Listing 11). The listing part is also recorded separately (`list_median_s`).
* **Explicit schema.** CSV and JSON are always read with the schema saved by notebook 01 (`results/schema.json`),
  never with `inferSchema`.
* **What was read.** For the last timed run of every measurement the notebook reads the Spark REST API (the data the
  Spark UI shows): input bytes and number of tasks (Stages tab), number of files and partitions read and size of the
  selected files (scan node of the SQL tab).
  If a reader does not report its input bytes (the full scan Q1 reports less than half of the dataset size; in our
  local test run this was the case for ORC), the input volume of that format is shown as "not reported" instead of
  a misleading near-zero value; files and partitions read are still available from the scan node.
* **Correctness check.** Every combination must return the same Q3 row count and the same Q2/Q3 values (up to
  floating-point summation order); the check passed for ⟨number⟩ results (notebook 03, section 2.1).
* **Environment** (`results/environment.json`): host CPU ⟨host_cpu_model⟩, RAM ⟨host_ram_gb⟩ GB, disk ⟨host_disk_type⟩,
  Docker memory limit ⟨docker_memory_limit_gb⟩ GB; Spark ⟨spark_version⟩, Hadoop ⟨hadoop_version⟩,
  `local[*]` with ⟨spark_default_parallelism⟩ cores, driver memory ⟨spark_driver_memory⟩; HDFS 1 NameNode +
  ⟨datanodes⟩ DataNodes, replication 2, block size 64 MB; MinIO ⟨image / version⟩.
* **Controls.** All final measurements were made by one person on one machine with no other heavy programs running.

**Limitations.**

1. *OS page cache.* All containers share one host and one disk. After the warm-up run the files are partly in the
   operating system page cache, so repeated reads measure memory more than disk. This favours small (compressed)
   datasets less than it would on a cold cluster, and the absolute times are lower than on real hardware. The page
   cache cannot be dropped from inside the containers.
2. *One machine.* HDFS DataNodes, MinIO and Spark share CPU, memory and disk; "network" traffic goes through the
   Docker bridge. Differences between HDFS and S3 reflect protocol and client overhead (S3A over HTTP, LIST, commit by
   copy), not real network latency.
3. *Local mode.* Spark runs `local[*]` in one JVM; there is no data locality and no executor-to-executor shuffle over
   the network.
4. *Three runs.* The spread shows run-to-run noise; differences smaller than the spread are not interpreted.
5. *Write time includes reading the source.* Notebook 02 measures this constant part separately (`write_meta.json`,
   ⟨read_overhead_s⟩ s) and reports `write_net_s`.

---

## 4. Results: queries (part of section 4)

*(Table 7 itself: paste `results/table7.md`. Charts: `chart_size_hdfs.png`, `chart_write_hdfs.png` (notebook 02),
`chart_queries_hdfs.png`, `chart_hdfs_vs_s3.png`, `chart_bytes_read_hdfs.png`.)*

**Q2: projection.** For Q2 the row formats read the whole dataset: CSV none read ⟨Q2_input_mb csv/none⟩ MB, JSON none
⟨...⟩ MB, while Parquet zstd read ⟨Q2_input_mb parquet/zstd⟩ MB and ORC zstd ⟨...⟩ MB
(`chart_bytes_read_hdfs.png`, `ui_compare.csv`). A columnar file keeps each column in its own chunk, so Spark fetches
only the `tip_amount` chunks of every row group; a text row must be read and parsed up to the last needed field.
This is why Q2 takes ⟨Q2 csv/none⟩ s on CSV and ⟨Q2 parquet/zstd⟩ s on Parquet.

**Q1: smaller gap.** Q1 needs all columns, so projection saves nothing: every format reads all of its bytes and
decodes every value. The remaining difference comes from size on disk and parsing cost (text parsing of numbers and
timestamps versus binary decoding): CSV ⟨Q1⟩ s vs Parquet ⟨Q1⟩ s, a factor of ⟨x⟩ instead of ⟨x⟩ for Q2.

**Q3: pushdown.** Q3 on unpartitioned Parquet/ORC reads ⟨Q3_input_mb⟩ MB, less than the whole column: the plan shows
`PushedFilters: [IsNotNull(pickup_date), GreaterThanOrEqual(pickup_date,2024-05-13), ...]`, and row groups whose
min/max of `pickup_date` lie outside the interval are skipped. *(Explain the size of the effect with section 5:
`none` vs `none_sorted`.)*

**Codecs.** *(From Table 7: for each format compare none / snappy / zstd / gzip family on size, write time and query
time. Typical points to check in your numbers: zstd is close to gzip in size but cheaper to write; snappy is the
fastest to write; gzip CSV/JSON is not splittable, so Q1 on it runs with ⟨tasks⟩ tasks instead of ⟨tasks⟩
(`results_queries.json`, field `tasks`).)*

**Unsupported combinations.** ⟨list from notebook 02, section 7, with the exact error text⟩.

**HDFS vs S3** (`chart_hdfs_vs_s3.png`). For the reduced matrix, S3 is ⟨faster / slower⟩ by ⟨x⟩ for Q1 and ⟨x⟩ for Q3.
The listing part (`list_median_s`) is ⟨⟩ s in S3 vs ⟨⟩ s in HDFS: HDFS answers a directory listing with one NameNode
RPC, the S3A connector needs paginated LIST requests (1,000 keys each) and a HEAD/GET per file over HTTP.
Writes to S3 are slower (⟨write_s⟩ vs ⟨write_s⟩ s for Parquet zstd) because the file output committer "renames"
`_temporary/` by copy + delete.

---

## 5. Partitioning

Best columnar combination from section 4 (lowest sum of Q1-Q3 medians in HDFS): **⟨P_FMT⟩ / ⟨P_CODEC⟩**
(ranking in notebook 03, section 6). Table: `results/partitioning.csv`; plans: `results/plans/q3_*.txt`;
chart: `chart_partitioning.png`.

| Storage | Layout | Partitions | Files | Avg file, MB | Write, s | Q1, s | Q3, s | Q3 files read | Q3 partitions read | Q3 read, MB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| HDFS | none | - | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | - | ⟨⟩ |
| HDFS | none, sorted | - | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | - | ⟨⟩ |
| HDFS | by month | 12 | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |
| HDFS | by month, date filter only | 12 | ⟨⟩ | | | | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |
| HDFS | by date | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | 7 expected | ⟨⟩ |
| S3 | none / by month / by date | ... | | | | | | | | |

Plan excerpts (FileScan node of Q3):

```
by_date:  PartitionFilters: [isnotnull(pickup_date#..), (pickup_date#.. >= 2024-05-13), (pickup_date#.. <= 2024-05-19)]
          PushedFilters:    [...]
by_month: PartitionFilters: [isnotnull(pickup_month#..), pickup_month#.. IN (2024-05)]
none:     PartitionFilters: []
          PushedFilters:    [IsNotNull(pickup_date), GreaterThanOrEqual(pickup_date,2024-05-13), LessThanOrEqual(pickup_date,2024-05-19)]
```
*(Replace with the real lines printed by notebook 03.)*

Points to make:

* **Pruning is confirmed by the plan and by metrics**: `PartitionFilters` contains the date condition, and the scan
  node reports ⟨partitions_read⟩ partitions and ⟨files_read⟩ files read instead of ⟨total⟩.
* **Month layout needs a filter on `pickup_month`.** With only `pickup_date` in the WHERE clause, `PartitionFilters`
  is empty and Q3 reads ⟨files⟩ files (row `by month, date filter only`). Spark cannot infer that a day lies in a
  month: the partition column has to be in the query, or the layout must use the column the queries filter on.
* **Granularity.** By date: ⟨partitions⟩ directories and ⟨files⟩ files of ⟨avg⟩ MB on average, Q3 reads 7 of them.
  By month: 12 directories, files of ⟨avg⟩ MB, Q3 reads 1 month (≈1/12). Day partitions of ⟨avg⟩ MB are
  ⟨above / below⟩ the "tens to hundreds of MB" rule; Q1 on `by_date` is ⟨slower/similar⟩ (⟨⟩ s vs ⟨⟩ s) because of the
  number of files.
* **Sorting without partitions** (`none_sorted`, review question 16): when rows are sorted by pickup time, each row
  group covers a short time range and min/max statistics skip ⟨share⟩ of them; Q3 reads ⟨MB⟩ instead of ⟨MB⟩.
* **S3.** Pruning reduces the number of GET requests in the same way, but listing ⟨partitions⟩ prefixes costs
  ⟨list_median_s⟩ s for `by_date` in S3 (vs ⟨⟩ s in HDFS). *(Compare Q1 by_date HDFS vs S3.)*

---

## 7. Individual research question (variant 3)

**Question.** How do Parquet size and write time change with ZSTD compression levels 1, 3 and 9
(`parquet.compression.codec.zstd.level`)?

**Plan.** The clean dataset (⟨rows⟩ rows) was written to HDFS as Parquet + zstd at levels 1, 3 and 9
(`/bench/zstd_l<level>`), with the level passed as a write option. One warm-up write, then 3 timed writes per level in
interleaved order (1, 3, 9, 1, 3, 9, ...). For each level: logical size, size in HDFS with replication 2, compression
ratio against the baseline CSV, write time (median, min-max) and net write time without the constant read part.
Extra: Q1 and Q2 on every level (read side). Check: level 3 (Parquet default) has the same size as the
`parquet / zstd` row of the matrix: ⟨⟩ MB vs ⟨⟩ MB.

**Results** (`results/zstd_levels.csv`, `chart_zstd_levels.png`):

| Level | Size, MB | vs level 3 | Ratio vs CSV | Write, s (min-max) | Net write, s | Q1, s | Q2, s |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |
| 3 | ⟨⟩ | 1.000 | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |
| 9 | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |

**Answer.** *(Write it from the table. Explanations to use if the numbers agree with them:)*

* Parquet compresses **after** encoding: dictionary, RLE and bit-packing already remove most of the redundancy of
  taxi columns (few distinct vendor / location / payment codes, repeated amounts). The codec gets small, already dense
  pages, so a stronger level finds little extra to remove: the size changes by ⟨%⟩ from level 1 to 9.
* Higher ZSTD levels search for matches harder (bigger search window, more attempts), which costs CPU on every page
  written: write time grows by ⟨%⟩ from level 3 to 9. Decompression speed of ZSTD barely depends on the level, so the
  read side (Q1, Q2) does not change beyond the run-to-run spread.
* Recommendation: ⟨level⟩ for the analytical layer (hot data, written monthly, read often); a higher level only for
  an archive layer where storage cost dominates and the data is written once.

---

## 8. 5V analysis and storage layout

Numbers: `results/fivev_numbers.json`, `veracity.json`, `schema_diff.json`, Table 7, `partitioning.csv`.

**Volume.** 12 monthly files, ⟨source_rows⟩ rows (⟨kept_rows⟩ after cleaning, ≈⟨rows_per_month_avg⟩ per month).
Baseline CSV ⟨baseline_csv_gb⟩ GB (⟨×2⟩ GB in HDFS with replication 2). In the chosen format ⟨best_format⟩ it is
⟨best_format_gb⟩ GB (ratio ⟨best_ratio_vs_csv⟩×), ⟨×2⟩ GB in HDFS. At the current rate three years are
⟨projection_3y_csv_gb⟩ GB as CSV, but only ⟨projection_3y_best_hdfs_gb_with_replication⟩ GB in the chosen format with
replication: the volume fits a small cluster or one bucket; the format choice, not the cluster size, decides cost.

**Velocity.** TLC publishes one file per month (batch, low velocity). New data is ≈⟨best_format_mb_per_month⟩ MB per
month in the chosen format, which is exactly one month partition written once; no streaming, so no small-file
accumulation and no regular compaction is needed (contrast with Task 4: ⟨small files numbers from A⟩).

**Variety.** ⟨columns⟩ columns with fixed types, but ⟨n⟩ columns differ between months in type or name
(`schema_diff.json`: e.g. ⟨Airport_fee / airport_fee, int vs bigint, ...⟩). They are reconciled by reading each month
separately, casting to a canonical type and `unionByName`. A format with a stored schema (Parquet / ORC footer) keeps
the reconciled schema with the data; CSV needs the external `schema.json` on every read.

**Veracity.** ⟨outside_period⟩ rows outside 2024 and ⟨null_date⟩ NULL dates were removed (⟨discarded_fraction %⟩).
Inside the period ⟨negative_q2_in_period⟩ rows (⟨%⟩) have a negative `tip_amount` and ⟨null_q2_in_period⟩ are NULL;
they are kept and flagged *(or: filtered, state the rule)*. Quality checks belong at write time of the analytical layer.

**Value.** Scenarios: (1) monthly and weekly reports on revenue and tips: aggregates over 1-3 columns with a date
range, i.e. Q2/Q3; (2) ad-hoc analysis of a period (a week around an event) - Q3 with partition pruning;
(3) occasional full exports or model training - Q1.

**Recommended layout.**

| Decision | Choice | Evidence |
|---|---|---|
| Raw layer | original monthly Parquet files from TLC, unchanged, in object storage (S3/MinIO) | cheap, decoupled from compute; the raw files are already columnar |
| Analytical layer format | ⟨Parquet / ORC⟩ | Q2 ⟨x⟩ and Q3 ⟨x⟩ faster than CSV, reads ⟨MB⟩ instead of ⟨MB⟩ (Table 7, `chart_bytes_read_hdfs.png`) |
| Codec | zstd, level ⟨⟩ | ⟨x⟩ smaller than snappy at ⟨⟩ s extra write time (Table 7); level 9 gains only ⟨%⟩ (section 7) |
| Partition key | ⟨pickup_month / pickup_date⟩ | Q3 ⟨⟩ s vs ⟨⟩ s unpartitioned, files ⟨⟩ MB each (`partitioning.csv`) |
| Order inside partitions | sorted by `tpep_pickup_datetime` | `none_sorted` Q3 reads ⟨MB⟩ instead of ⟨MB⟩ |
| File size | 128-256 MB per file, ⟨n⟩ files per month | small-files results of Task 4 |
| Location | ⟨HDFS / S3⟩ | `chart_hdfs_vs_s3.png`, `partitioning.csv` |

**What would change the choice.**

* *Streaming input every few minutes* (review question 14): many small files per partition, so a compaction job (or
  a table format with OPTIMIZE: Delta / Iceberg) becomes mandatory; a row format (Avro) for the landing zone,
  converted to Parquet in batches; daily (or hourly) partitions only if each holds enough data.
* *Queries that need whole rows* (exports, Q1-like): the advantage of columnar formats shrinks (compare Q1 vs Q2 gaps);
  snappy instead of zstd if CPU is the bottleneck.
* *Queries by zone, not by date*: partition by date stays, but bucket or sort by `PULocationID` inside partitions.
* *Data written once and rarely read* (archive): higher zstd level or gzip family, a larger file size.
