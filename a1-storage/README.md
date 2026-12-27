# A1: Distributed storage design (HDFS + MinIO), file formats, codecs, partitioning

Course: Big Data Methods and Tools, Practical Assignment No. 1.
Variant: 3 (Yellow Taxi 2024, Jan-Dec; Q2 = `tip_amount`; Q3 = 13.05-19.05; 8,000 small files; compaction target 128 MB; research question: ZSTD levels 1/3/9). Team of two, group work approved by the instructor.

Step-by-step working instructions (in Russian): [INSTRUCTIONS.md](INSTRUCTIONS.md)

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
docker compose down        # stop, keep volumes
docker compose down -v     # stop and delete all data
```

## Reproduction order

1. `notebooks/01_prepare_data.ipynb`
2. `notebooks/02_write_matrix.ipynb`
3. `notebooks/03_queries_partitioning.ipynb`
4. `notebooks/04_small_files.ipynb`

## Problems and solutions

(fill in during the work)
