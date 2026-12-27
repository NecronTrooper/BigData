# A1: Distributed storage design (HDFS + MinIO), file formats, codecs, partitioning

Course: Big Data Methods and Tools, Practical Assignment No. 1.
Variant: 3 (Yellow Taxi 2024, Jan-Dec; Q2 = `tip_amount`; Q3 = 13.05-19.05; 8,000 small files; compaction target 128 MB; research question: ZSTD levels 1/3/9). Team of two, group work approved by the instructor.

Step-by-step working instructions (in Russian): [INSTRUCTIONS.md](INSTRUCTIONS.md)
Submission checklist, current status and the order of the final run (in Russian): [RUNBOOK.md](RUNBOOK.md)

## Layout

```
docker-compose.yaml   # HDFS (1 NameNode + 3 DataNodes), MinIO, Spark + Jupyter
config                # Hadoop settings (replication=2, blocksize=64 MB, short heartbeat recheck)
data/                 # source files, not committed (mounted at /data-local and ~/data)
notebooks/            # 01..04 notebooks (mounted at ~/work)
results/              # raw measurements (JSON/CSV) and PNG charts
```

## Start the environment

```bash
docker compose up -d
docker compose ps
docker compose logs spark | grep token          # Jupyter Lab link
docker compose exec namenode hdfs dfsadmin -report
```

| Service            | URL                     |
|--------------------|-------------------------|
| NameNode UI        | http://localhost:9870   |
| MinIO API / console| http://localhost:9000 / http://localhost:9001 |
| Jupyter Lab        | http://localhost:8888   |
| Spark UI           | http://localhost:4040   |

Check in the NameNode UI (Datanodes tab) that all three DataNodes are live.

## Stop / reset

```bash
docker compose stop        # pause, HDFS and MinIO data are kept
docker compose start       # resume
docker compose down        # REMOVES the containers; the compose file has no volumes for HDFS/MinIO data, treat it as lost
docker compose down -v     # same, plus any volumes
```

## Reproduction order

1. `notebooks/01_prepare_data.ipynb`
2. Task 1 (HDFS blocks and DataNode failure): commands in [INSTRUCTIONS.md](INSTRUCTIONS.md), section 5, then
   `docker compose exec spark python work/task1_hdfs.py` (block table and failure timeline chart in `results/`)
3. `notebooks/02_write_matrix.ipynb` together with section 2 of `notebooks/03_queries_partitioning.ipynb`
   (measure each written portion before it is dropped)
4. `notebooks/03_queries_partitioning.ipynb`, sections 3-5 (Table 7, charts, Spark UI)
5. `notebooks/04_small_files.ipynb`
6. `notebooks/03_queries_partitioning.ipynb`, sections 6-8 (partitioning, ZSTD levels, 5V numbers)

## Problems and solutions

(fill in during the work)
