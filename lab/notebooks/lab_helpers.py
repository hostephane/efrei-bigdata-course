"""Small helpers so the notebook stays focused on the streaming logic."""
import shutil
from pathlib import Path

import psycopg2
import psycopg2.extras
from pyspark.sql import SparkSession

KAFKA = "kafka:9092"
LAKE = "/data"
PG = dict(host="postgres", dbname="shop", user="lab", password="lab")


def get_spark():
    return (
        SparkSession.builder.appName("lab1")
        .master("local[4]")
        .config("spark.driver.memory", "2g")
        .config("spark.scheduler.mode", "FAIR")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def stop_all(spark):
    for q in spark.streams.active:
        q.stop()


def reset_lab(spark):
    """Stop queries and delete lab output so you can restart from scratch."""
    stop_all(spark)
    for sub in ("silver", "chk"):
        shutil.rmtree(Path(LAKE) / sub, ignore_errors=True)
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("TRUNCATE revenue_per_minute")
    finally:
        conn.close()


def _poll(check, what, timeout):
    import time

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if check():
                return True
        except Exception:
            pass
        time.sleep(3)
    print(f"Nothing in {what} after {timeout}s: is the simulator running? Check the Spark UI (http://localhost:4040)")
    return False


def wait_for_delta(spark, path, min_rows=200, timeout=150):
    return _poll(lambda: spark.read.format("delta").load(path).count() >= min_rows, path, timeout)


def wait_for_pg(table="revenue_per_minute", timeout=150):
    return _poll(lambda: len(pg_query(f"SELECT 1 FROM {table} LIMIT 1")) > 0, table, timeout)


def wait_for_topic(spark, topic, timeout=150):
    def has_messages():
        df = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        return df.limit(1).count() > 0

    return _poll(has_messages, f"topic {topic}", timeout)


def wait_for_rows(spark, table, timeout=120):
    """Wait until a memory-sink table has rows (the first micro-batch can take a while)."""
    import time

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if spark.table(table).count() > 0:
                return True
        except Exception:
            pass
        time.sleep(3)
    print(f"No rows in {table} after {timeout}s: check the Spark UI (http://localhost:4040)")
    return False


def kafka_peek(spark, topic, n=5, contains=None):
    from pyspark.sql import functions as F

    df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value", "partition", "offset")
    )
    if contains:
        df = df.filter(F.col("value").contains(contains))
    print(f"{topic}: {df.count()} messages, showing the last {n}")
    df.orderBy(F.col("offset").desc()).limit(n).show(truncate=False)


def pg_query(sql):
    import pandas as pd

    conn = psycopg2.connect(**PG)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


def upsert_revenue(batch_df, batch_id):
    """foreachBatch sink: needs columns window, category, revenue, orders."""
    rows = [
        (r.window.start, r.window.end, r.category, float(r.revenue), int(r.orders))
        for r in batch_df.collect()
    ]
    if not rows:
        return
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO revenue_per_minute (window_start, window_end, category, revenue, orders) "
                "VALUES %s ON CONFLICT (window_start, category) DO UPDATE SET "
                "window_end = EXCLUDED.window_end, revenue = EXCLUDED.revenue, orders = EXCLUDED.orders",
                rows,
            )
    finally:
        conn.close()
