"""Spark Structured Streaming job: Kafka -> windowed aggregates -> console + SQLite."""
import sqlite3

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from config import (CHECKPOINT_DIR, DB_PATH, KAFKA_BOOTSTRAP, SLIDE_DURATION,
                    TOPIC, TRIGGER_INTERVAL, WATERMARK_DELAY, WINDOW_DURATION)

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("category", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("region", StringType(), True),
])


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("OrderMonitoring")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", "4")  # small local workload
        .getOrCreate()
    )


def read_orders(spark: SparkSession) -> DataFrame:
    """Read raw Kafka records and parse the JSON payload into typed columns."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )
    return (
        raw.select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
        .select("o.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .dropna(subset=["order_id", "event_time", "category", "amount"])  # drop malformed rows
    )


def aggregate(orders: DataFrame) -> DataFrame:
    """1-minute windows sliding every 30 s, with a watermark for late data and state cleanup."""
    return (
        orders.withWatermark("event_time", WATERMARK_DELAY)
        .dropDuplicates(["order_id", "event_time"])  # tolerate producer retries
        .groupBy(F.window("event_time", WINDOW_DURATION, SLIDE_DURATION), "category")
        .agg(
            F.count("*").alias("total_orders"),
            F.round(F.sum("amount"), 2).alias("total_revenue"),
        )
    )


def init_db() -> None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("PRAGMA journal_mode=WAL")  # lets Flask read while Spark writes
        conn.execute(
            """CREATE TABLE IF NOT EXISTS category_metrics (
                   window_start TEXT NOT NULL,
                   window_end   TEXT NOT NULL,
                   category     TEXT NOT NULL,
                   total_orders INTEGER NOT NULL,
                   total_revenue REAL NOT NULL,
                   PRIMARY KEY (window_start, category))"""
        )


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Runs once per micro-batch: print to console and upsert updated windows into SQLite."""
    if batch_df.isEmpty():
        return
    batch_df.orderBy("window", "category").show(truncate=False)  # console sink

    rows = [
        (r.window.start.isoformat(), r.window.end.isoformat(), r.category,
         r.total_orders, r.total_revenue)
        for r in batch_df.collect()  # aggregated rows only: a handful per batch
    ]
    with sqlite3.connect(DB_PATH, timeout=10) as conn:
        conn.executemany(
            "INSERT OR REPLACE INTO category_metrics VALUES (?, ?, ?, ?, ?)", rows
        )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    init_db()

    query = (
        aggregate(read_orders(spark))
        .writeStream.outputMode("update")  # emit only windows changed in this batch
        .foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
