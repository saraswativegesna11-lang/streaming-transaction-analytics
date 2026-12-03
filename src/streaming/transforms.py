"""Pure streaming transformations (source/sink agnostic, unit-testable).

* ``parse_events``   - JSON payload -> typed columns; unparseable payloads flagged
* ``deduplicate``    - drop replayed events (same event_id) within the watermark
* ``account_windows``- tumbling-window aggregates per account
* ``fraud_signals``  - rule-based risk flags on the windowed aggregates
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.schema import TRANSACTION_EVENT


@dataclass(frozen=True)
class StreamConfig:
    watermark: str = "10 minutes"
    window: str = "5 minutes"
    velocity_threshold: int = 5          # txns per account per window
    amount_threshold: float = 5000.0     # single-window spend
    max_countries: int = 1               # >1 country in one window is suspicious


def parse_events(raw: DataFrame, payload_col: str = "value") -> DataFrame:
    """Parse JSON payloads. Rows that cannot be parsed or lack required fields get
    ``_is_valid = false`` so they can be routed to a dead-letter sink."""
    parsed = raw.select(
        F.col(payload_col).cast("string").alias("_raw"),
        F.from_json(F.col(payload_col).cast("string"), TRANSACTION_EVENT).alias("e"),
    ).select("_raw", "e.*")
    valid = (
        F.col("event_id").isNotNull()
        & F.col("account_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
    )
    return parsed.withColumn("_is_valid", F.coalesce(valid, F.lit(False)))


def deduplicate(events: DataFrame, cfg: StreamConfig) -> DataFrame:
    return events.withWatermark("event_time", cfg.watermark).dropDuplicatesWithinWatermark(["event_id"])


def account_windows(events: DataFrame, cfg: StreamConfig) -> DataFrame:
    """Expects ``events`` already watermarked on event_time (output of ``deduplicate``);
    Spark disallows redefining a watermark downstream. Late events beyond the
    watermark are dropped, and each window is emitted once it closes (append mode)."""
    return (
        events.groupBy(F.window("event_time", cfg.window).alias("w"), "account_id")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount").alias("total_amount"),
            F.max("amount").alias("max_amount"),
            F.approx_count_distinct("country").alias("country_count"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "account_id",
            "txn_count",
            "total_amount",
            "max_amount",
            "country_count",
        )
    )


def fraud_signals(windows: DataFrame, cfg: StreamConfig) -> DataFrame:
    flags = F.array_compact(
        F.array(
            F.when(F.col("txn_count") >= cfg.velocity_threshold, F.lit("HIGH_VELOCITY")),
            F.when(F.col("total_amount") >= cfg.amount_threshold, F.lit("HIGH_SPEND")),
            F.when(F.col("country_count") > cfg.max_countries, F.lit("MULTI_COUNTRY")),
        )
    )
    return windows.withColumn("risk_flags", flags).withColumn("is_alert", F.size("risk_flags") > 0)
