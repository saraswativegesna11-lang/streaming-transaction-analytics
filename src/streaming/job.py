"""Streaming job wiring: source -> parse -> dedup -> windows -> sinks.

Sources: Kafka (production) or a directory of JSON files (local / tests).
Sinks:   Delta (Databricks) or Parquet, each with its own checkpoint.

    python -m streaming.job --source files --input data/events --output output
    python -m streaming.job --source kafka --bootstrap localhost:9092 --topic transactions
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.transforms import StreamConfig, account_windows, deduplicate, fraud_signals, parse_events

log = logging.getLogger("streaming")


def read_kafka(spark: SparkSession, bootstrap: str, topic: str) -> DataFrame:  # pragma: no cover
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.col("value").cast("string").alias("value"))
    )


def read_files(spark: SparkSession, path: str) -> DataFrame:
    return spark.readStream.format("text").option("maxFilesPerTrigger", 10).load(path)


def build(raw: DataFrame, cfg: StreamConfig) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Return (clean_events, dead_letter, alerts) streaming DataFrames."""
    parsed = parse_events(raw)
    dead_letter = parsed.filter(~F.col("_is_valid")).select("_raw", F.current_timestamp().alias("_received_at"))
    clean = deduplicate(parsed.filter("_is_valid").drop("_raw", "_is_valid"), cfg)
    alerts = fraud_signals(account_windows(clean, cfg), cfg)
    return clean, dead_letter, alerts


def start(raw: DataFrame, output: str, fmt: str, cfg: StreamConfig, available_now: bool = True):
    clean, dead_letter, alerts = build(raw, cfg)
    trigger = {"availableNow": True} if available_now else {"processingTime": "30 seconds"}
    queries = []
    for name, df, mode in [("events", clean, "append"), ("dead_letter", dead_letter, "append"),
                           ("account_windows", alerts, "append")]:
        q = (
            df.writeStream.format(fmt)
            .outputMode(mode)
            .option("checkpointLocation", f"{output}/_checkpoints/{name}")
            .trigger(**trigger)
            .start(f"{output}/{name}")
        )
        queries.append(q)
    return queries


def main() -> None:  # pragma: no cover
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["files", "kafka"], default="files")
    p.add_argument("--input", default="data/events")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="transactions")
    p.add_argument("--output", default="output")
    p.add_argument("--format", choices=["parquet", "delta"], default="parquet")
    p.add_argument("--continuous", action="store_true", help="run until stopped instead of availableNow")
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    spark = SparkSession.builder.appName("txn-streaming").getOrCreate()
    raw = read_kafka(spark, a.bootstrap, a.topic) if a.source == "kafka" else read_files(spark, a.input)
    for q in start(raw, a.output, a.format, StreamConfig(), available_now=not a.continuous):
        q.awaitTermination()


if __name__ == "__main__":  # pragma: no cover
    main()
