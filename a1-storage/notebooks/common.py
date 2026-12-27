"""Shared helpers for notebooks 02-04 (imported with: from common import ...).

Notebook 01 keeps its own inline copies so that it stays self-contained.
"""
import json
import time
from pathlib import Path

HOME = Path.home()
RESULTS = HOME / 'results'            # = ./results on the host (see docker-compose.yaml)
HDFS = 'hdfs://namenode:8020'
S3 = 's3a://bench'
REPLICATION = 2                       # must match dfs.replication in ./config and the Spark conf below


def load_cfg():
    """Variant parameters written by notebook 01."""
    return json.loads((RESULTS / 'variant_config.json').read_text())


def load_schema():
    """Explicit DataFrame schema for CSV/JSON reads (assignment Step 3.2)."""
    from pyspark.sql import types as T
    return T.StructType.fromJson(json.loads((RESULTS / 'schema.json').read_text()))


def make_spark(driver_mem='4g', app='A1-storage-bench'):
    """SparkSession with HDFS, S3A (MinIO) and Avro support (Listing 8 of the assignment)."""
    import pyspark
    from pyspark.sql import SparkSession
    v = pyspark.__version__
    major = int(v.split('.')[0])
    scala = '2.13' if major >= 4 else '2.12'
    hadoop_aws = '3.4.1' if major >= 4 else '3.3.4'
    spark = (SparkSession.builder.appName(app)
        .master('local[*]')
        .config('spark.driver.memory', driver_mem)
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.jars.packages',
                f'org.apache.spark:spark-avro_{scala}:{v},'
                f'org.apache.hadoop:hadoop-aws:{hadoop_aws}')
        .config('spark.hadoop.fs.defaultFS', HDFS)
        .config('spark.hadoop.dfs.replication', str(REPLICATION))
        .config('spark.hadoop.fs.s3a.endpoint', 'http://minio:9000')
        .config('spark.hadoop.fs.s3a.access.key', 'minioadmin')
        .config('spark.hadoop.fs.s3a.secret.key', 'minioadmin123')
        .config('spark.hadoop.fs.s3a.path.style.access', 'true')
        .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
        .getOrCreate())
    hv = spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
    print('Spark', v, '| Hadoop', hv, '| hadoop-aws', hadoop_aws,
          '| cores', spark.sparkContext.defaultParallelism)
    assert hv == hadoop_aws, ('Hadoop and hadoop-aws versions must match: '
                              f'set hadoop_aws in common.make_spark to {hv}')
    return spark


def _fs(spark, path):
    jp = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jp, jp.getFileSystem(spark._jsc.hadoopConfiguration())


def path_size(spark, path):
    """(bytes, number of files) of a directory; works for hdfs:// and s3a://. Bytes are logical, not x replication."""
    jp, fs = _fs(spark, path)
    cs = fs.getContentSummary(jp)
    return cs.getLength(), cs.getFileCount()


def path_summary(spark, path):
    """Bytes, number of files and number of directories (the directory itself included)."""
    jp, fs = _fs(spark, path)
    cs = fs.getContentSummary(jp)
    return dict(bytes=cs.getLength(), files=cs.getFileCount(), dirs=cs.getDirectoryCount())


def path_exists(spark, path):
    jp, fs = _fs(spark, path)
    return bool(fs.exists(jp))


def rm(spark, path):
    """Recursively delete a path (no trash). Returns True if something was deleted."""
    jp, fs = _fs(spark, path)
    return bool(fs.delete(jp, True))


def hdfs_free_gb(spark):
    """(free GB, capacity GB) of the HDFS cluster."""
    jp, fs = _fs(spark, HDFS + '/')
    st = fs.getStatus(jp)
    return st.getRemaining() / 1e9, st.getCapacity() / 1e9


def timed_write(df, fmt, codec, path):
    """Write df and return wall-clock seconds (same options as Listing 10)."""
    w = df.write.mode('overwrite').option('compression', codec)
    if fmt == 'csv':
        w = w.option('header', True)
    t0 = time.perf_counter()
    w.format(fmt).save(path)
    return time.perf_counter() - t0


def short_error(e):
    """(first meaningful line, up to 2000 chars) of a PySpark/Py4J exception."""
    je = getattr(e, 'java_exception', None)
    txt = str(je.toString()) if je is not None else str(e)
    lines = [l.strip() for l in txt.splitlines() if l.strip()]
    return (lines[0] if lines else repr(e))[:300], txt[:2000]
