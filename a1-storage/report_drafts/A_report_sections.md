# Report sections of person A and shared sections (draft)

Sections 1, 2, 4 (write matrix part), 6, 9 and 10 of the report structure (assignment, Section 4). Sections 3, 4 (queries),
5, 7 and 8 are in `B_report_sections.md`.
Every `⟨...⟩` is a value to copy from the file named in it **after the final run**. Do not keep any placeholder and
do not type numbers that were not measured. Text in *italics in brackets* is a hint to delete.

---

## 1. Title page

* Big Data Methods and Tools, Practical Assignment No. 1: Distributed Storage Design
* Variant 3: NYC TLC Yellow Taxi 2024, January-December; Q2 = `avg(tip_amount)`; Q3 = 13.05-19.05.2024;
  8,000 small files; compaction target 128 MB; research question: ZSTD levels 1 / 3 / 9.
* Team: ⟨name A⟩, ⟨name B⟩ (group work approved by the instructor); ⟨group⟩, ⟨date⟩.
* Machine (`results/environment.json`): CPU ⟨host_cpu_model⟩, RAM ⟨host_ram_gb⟩ GB, disk ⟨host_disk_type⟩, OS ⟨Windows
  11 + WSL2 / ...⟩, Docker Desktop ⟨version⟩ with a ⟨docker_memory_limit_gb⟩ GB memory limit.
* Software: Spark ⟨spark_version⟩ (Scala ⟨2.13⟩), Hadoop client ⟨hadoop_version⟩, HDFS image `apache/hadoop:3.4.1`,
  S3 server `cgr.dev/chainguard/minio:latest` (MinIO ⟨version from the console / `mc admin info`⟩), Python
  ⟨python_version⟩, hadoop-aws ⟨⟩, spark-avro ⟨⟩.

---

## 2. Environment and HDFS investigation

**Environment.** Docker Compose (Listing 4 with one change: `./results` is mounted into the Spark container):
1 NameNode, 3 DataNodes, MinIO, Spark + Jupyter. Hadoop settings (`config`): `dfs.replication=2`,
`dfs.blocksize=64 MB`, `dfs.heartbeat.interval=3 s`, `dfs.namenode.heartbeat.recheck-interval=30 s`. The NameNode UI
showed 3 live DataNodes (screenshot ⟨⟩). Replication 2 was chosen so that, with one of three nodes down, every block
can still get its second copy back.

**Blocks** (`results/hdfs_blocks_summary.csv`, `hdfs_blocks.csv`). Test file: one month of cleaned data as CSV,
`one_month.csv`, ⟨size_mb⟩ MB (⟨bytes⟩ bytes).

| File | Block size | Blocks (actual) | ⌈size / block⌉ | Last block, MB | Replicas | Replicas per DataNode |
|---|---:|---:|---:|---:|---:|---|
| `/raw/one_month.csv` | 64 MB | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨datanode1: n, datanode2: n, datanode3: n⟩ |
| `/raw/one_month_128m.csv` | 128 MB | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |

* The actual block count ⟨matches⟩ ⌈size / blocksize⌉. All blocks except the last are exactly 64 (128) MB.
  The last block holds the remainder (⟨⟩ MB) and occupies only that much disk: an HDFS block is a logical unit,
  not a pre-allocated extent.
* `-D dfs.blocksize=134217728` on `put` changed the block size of that file only: block size and replication are
  set by the writing client, per file (also why Spark sets `spark.hadoop.dfs.replication`).
* Replica placement: each block has 2 replicas on 2 different DataNodes (fsck `-locations`). With a single rack, the
  default policy puts the first replica on the writer's node when the writer is a DataNode, otherwise on a random
  node, and the second on another node; here the client is the NameNode container (not a DataNode), so placement
  is spread ⟨evenly / unevenly: n / n / n⟩.
* Why HDFS blocks are large (64-128 MB vs 4 KB in a local file system): the NameNode keeps every block in memory
  (fewer, larger blocks = less metadata), one seek is amortised over a long sequential read, and one block is one
  unit of parallel work for Spark (one task per block / split).

**DataNode failure** (`results/failure_timeline.csv`, `failure_milestones.json`, `chart_failure_timeline.png`).
Data in HDFS at the time: ⟨hdfs dfs -du -s -h /⟩. Checksum of `/raw/one_month.csv` before: ⟨md5⟩, during the
failure: ⟨md5⟩ (identical: reads were served by the remaining replicas).

| Moment | Time since `stop datanode2`, s |
|---|---:|
| node stopped | 0 |
| marked dead (theory: 2 × 30 + 10 × 3 = 90 s) | ⟨marked_dead_after_s⟩ |
| under-replicated blocks appear (peak ⟨under_replicated_peak⟩) | ⟨under_replicated_first_after_s⟩ |
| re-replication done (under-replicated = 0) | ⟨rereplication_done_after_s⟩ |
| node started again | ⟨node_returned_after_s⟩ |
| over-replicated blocks appear (peak ⟨⟩) | ⟨over_replicated_first_after_s⟩ |
| excess replicas removed (over-replicated = 0) | ⟨over_replicated_gone_after_s⟩ |

* The sampling step is ~10 s, so every moment is known to about ±10 s. The measured detection time ⟨agrees with⟩ the
  formula.
* Missing blocks stayed ⟨0⟩: with replication 2 every block still had one live copy.
* Re-replication took ⟨⟩ s for ⟨peak⟩ blocks (⟨GB⟩): the NameNode schedules copies from the surviving replica to the
  third node, limited by `dfs.namenode.replication.max-streams` per node.
* When the node returned, its old replicas made those blocks over-replicated (3 copies of a factor-2 file); the
  NameNode deleted the excess within ⟨⟩ s.
* `hdfs dfs -setrep -w 3` with one node down ⟨never finished⟩: only 2 live DataNodes, a third replica on the same node
  is not allowed, so the file stays under-replicated and `-w` waits forever. This is why the lab uses replication 2.

---

## 4. Results: the write matrix (part of section 4)

*(Table 7 is assembled by notebook 03 as `results/table7.md`, with size, ratio and write time from notebook 02;
charts from notebook 02: `chart_size_hdfs.png`, `chart_ratio_hdfs.png`, `chart_write_hdfs.png`.)*

* Baseline: uncompressed CSV, ⟨baseline GB⟩ GB, ⟨rows⟩ rows (`results/baseline.json`); all ratios are relative to it.
* Write time includes reading the clean Parquet (constant, ⟨read_overhead_s⟩ s, `write_meta.json`); `write_net_s` in
  `matrix_summary.csv` subtracts it.
* Sizes: the smallest is ⟨fmt/codec⟩ (⟨MB⟩, ratio ⟨⟩); JSON none is ⟨x⟩ larger than CSV because every row repeats all
  column names; columnar formats are ⟨x⟩ smaller than row formats with the same codec, because similar values stored
  together are encoded (dictionary, RLE, bit-packing) before compression.
* Write time: ⟨fastest⟩ vs ⟨slowest⟩; gzip family is the slowest codec in every format (⟨numbers⟩).
* N/A combinations (`results_write.json`, field `error`): CSV + zstd and JSON + zstd, error
  ⟨exact text, e.g. `[CODEC_NOT_AVAILABLE...] The codec zstd is not available`⟩. *(In a local test with Spark 4.0.1
  CSV + zstd was still not supported; check the real run.)*
* S3 (reduced matrix): writes take ⟨x⟩ longer than in HDFS (⟨numbers⟩): the output committer writes to `_temporary/`
  and then "renames" every file by COPY + DELETE, which object storage does not do atomically or cheaply.

---

## 6. Small files and compaction

Source: `results/small_files_summary.csv`, `small_files_hdfs.json`, `small_files_s3.json`, `chart_small_files.png`.
Month: May 2024 (it contains the Q3 interval), ⟨rows⟩ rows, written with `repartition(8000)`.

| Storage | State | Files | Avg file | Write, s | Q1, s | Q3, s | Read partitions | Q1 tasks | NameNode objects | NN memory |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| HDFS | 8,000 small files | ⟨⟩ | ⟨⟩ KB | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ MB |
| HDFS | compacted (coalesce ⟨n_out⟩) | ⟨⟩ | ⟨⟩ MB | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ MB |
| S3 | 8,000 small files | ⟨⟩ | ⟨⟩ KB | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | LIST requests ⟨⟩ | - |
| S3 | compacted | ⟨⟩ | ⟨⟩ MB | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | LIST requests ⟨⟩ | - |

**NameNode load.** Objects = directories + files + blocks (`hdfs fsck` totals): ⟨dirs⟩ + ⟨files⟩ + ⟨blocks⟩ =
⟨objects⟩ × 150 B ≈ ⟨MB⟩ MB for ⟨MB of data⟩ MB of data. One such directory every hour for a year
(8,760 directories): ⟨GB⟩ GB of NameNode heap for this metadata alone. After compaction: ⟨objects⟩ objects, ⟨KB⟩.

**Effect.** Q1 is ⟨x⟩ faster after compaction in HDFS and ⟨x⟩ in S3; Q3 ⟨x⟩ / ⟨x⟩. Spark did not create 8,000 tasks:
it packs small files into read partitions (`maxPartitionBytes` 128 MB, `openCostInBytes` 4 MB per file), so the cost
shows up as per-file open, footer read and listing time rather than as task count (⟨read_partitions⟩ partitions).
S3 suffers more: ⟨list_requests⟩ LIST pages and one GET (plus HEAD) per object, each with HTTP latency; writing 8,000
objects took ⟨⟩ s because of the copy-based commit.

**coalesce vs repartition** (HDFS, same `n_out`):

| | Time, s | Shuffle (`Exchange` in plan) | Files | File sizes |
|---|---:|---|---:|---|
| `coalesce(n_out)` | ⟨⟩ | ⟨no⟩ | ⟨⟩ | ⟨uneven: min-max⟩ |
| `repartition(n_out)` | ⟨⟩ | ⟨yes⟩ | ⟨⟩ | ⟨even⟩ |

`coalesce` merges existing partitions without a shuffle: cheaper, but files can be uneven. `repartition` shuffles
and balances file sizes at the cost of moving all data. For compaction of many tiny files into few large ones,
`coalesce` is usually enough; `repartition` when even file sizes matter or when the number of files must grow.

---

## 9. Problems and solutions, limitations

**Problems and solutions** *(copy from README "Problems and solutions": only what really happened, with the error
text and the fix)*:

| Problem | Cause | Solution |
|---|---|---|
| ⟨e.g. `docker pull` TLS handshake timeout⟩ | ⟨unstable network⟩ | ⟨pulled images one by one / `docker save` + `docker load` from the other machine⟩ |
| ⟨⟩ | ⟨⟩ | ⟨⟩ |

**Limitations** *(B's list is in `B_report_sections.md`, section 3; merge here)*: page cache of the host OS, one machine
for all containers (no real network, shared CPU and disk), Spark in local mode, 3 timed runs, write time includes the
read of the source, Docker memory limit ⟨⟩ GB, MinIO and HDFS on the same disk.

---

## 10. Conclusions and references

**Conclusions** *(one line each, every one backed by a number from the tables)*:

1. HDFS splits files into fixed blocks (⟨⟩ blocks for ⟨⟩ MB at 64 MB) and recovered from a DataNode failure in ⟨⟩ s
   without data loss (checksum identical).
2. Columnar formats with zstd were ⟨x⟩ smaller than the CSV baseline and ⟨x⟩ faster for one-column and date-filter
   queries (Table 7).
3. Partitioning by ⟨month/date⟩ reduced Q3 to ⟨⟩ s (⟨files⟩ files read instead of ⟨⟩); ⟨over-partitioning observation⟩.
4. 8,000 small files cost ⟨x⟩ in Q1 time and ⟨objects⟩ NameNode objects; compaction to 128 MB removed ⟨⟩.
5. ZSTD level ⟨⟩ is the best trade-off for this data (section 7).
6. Recommended layout: section 8.

**References**

1. Apache Hadoop 3.4 documentation: HDFS Architecture; `hdfs-default.xml`. https://hadoop.apache.org/docs/r3.4.1/
2. Apache Spark documentation: Data Sources (Parquet, ORC, Avro, CSV, JSON), Performance Tuning. https://spark.apache.org/docs/latest/
3. Apache Parquet: File Format, Configurations (`parquet.compression.codec.zstd.level`). https://parquet.apache.org/docs/
4. Apache ORC specification. https://orc.apache.org/specification/
5. Hadoop-AWS module: S3A, committers. https://hadoop.apache.org/docs/r3.4.1/hadoop-aws/tools/hadoop-aws/index.html
6. NYC TLC Trip Record Data. https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
7. Course materials: Practical Assignment No. 1 (Big Data Methods and Tools).
