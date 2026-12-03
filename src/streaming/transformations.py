"""Pure DataFrame transformation functions for banking streaming pipelines."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from banking_core.config import StreamingConfig
from banking_core.fraud_rules import (
    ELEVATED_RISK_COUNTRIES,
    FX_RATES_TO_USD,
    STRUCTURING_LOWER_USD,
    STRUCTURING_UPPER_USD,
)
from banking_core.models import SUPPORTED_CURRENCIES
from streaming.schemas import TRANSACTION_EVENT_SCHEMA

VALID_TX_TYPES = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "CARD_PAYMENT", "WIRE"]
VALID_CHANNELS = ["MOBILE", "WEB", "ATM", "POS", "ACH"]


def parse_and_route_raw_stream(raw_kafka_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Parse incoming Kafka records into canonical schema and split into (valid_df, dlq_df).

    Invalid JSON, missing required attributes, negative amounts, unsupported currencies,
    or invalid timestamps are routed to dlq_df so streaming execution never aborts.
    """
    # Read Kafka bytes as text and try to parse each JSON message into columns.
    decoded_df = raw_kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("timestamp").alias("kafka_ingest_ts"),
    ).withColumn(
        "parsed",
        F.from_json(F.col("raw_payload"), TRANSACTION_EVENT_SCHEMA),
    )

    parsed_ts = F.to_timestamp(F.col("parsed.event_timestamp"))

    # Keep only complete, positive-amount records with valid codes and timestamps.
    is_valid = (
        F.col("parsed").isNotNull()
        & F.col("parsed.transaction_id").isNotNull()
        & (F.length(F.trim(F.col("parsed.transaction_id"))) > 0)
        & F.col("parsed.account_id").isNotNull()
        & (F.length(F.trim(F.col("parsed.account_id"))) > 0)
        & F.col("parsed.amount").isNotNull()
        & (F.col("parsed.amount") > 0)
        & F.upper(F.col("parsed.currency")).isin(sorted(SUPPORTED_CURRENCIES))
        & F.upper(F.col("parsed.transaction_type")).isin(VALID_TX_TYPES)
        & F.upper(F.col("parsed.channel")).isin(VALID_CHANNELS)
        & (F.length(F.trim(F.col("parsed.country"))) == 2)
        & parsed_ts.isNotNull()
        & (
            ~F.upper(F.col("parsed.transaction_type")).isin(["TRANSFER", "WIRE"])
            | (
                F.col("parsed.counterparty_account_id").isNotNull()
                & (F.length(F.trim(F.col("parsed.counterparty_account_id"))) > 0)
            )
        )
    )

    # Clean records move forward with uppercase codes for consistent grouping.
    valid_df = (
        decoded_df.filter(is_valid)
        .select(
            "parsed.*",
            F.col("kafka_ingest_ts"),
            parsed_ts.alias("event_ts"),
        )
        .withColumn("currency", F.upper(F.col("currency")))
        .withColumn("transaction_type", F.upper(F.col("transaction_type")))
        .withColumn("channel", F.upper(F.col("channel")))
        .withColumn("country", F.upper(F.col("country")))
    )

    # Broken records go to the Dead-Letter Queue (DLQ) instead of crashing Spark.
    dlq_df = decoded_df.filter(~is_valid).select(
        F.coalesce(F.col("kafka_key"), F.lit("MALFORMED")).alias("dlq_key"),
        F.to_json(
            F.struct(
                F.col("raw_payload"),
                F.col("source_topic"),
                F.col("source_partition"),
                F.col("source_offset"),
                F.col("kafka_ingest_ts").cast("string").alias("ingested_at"),
                F.lit("SCHEMA_OR_VALIDATION_FAILED").alias("error_code"),
            )
        ).alias("dlq_value"),
    )

    return valid_df, dlq_df


def enrich_transactions(valid_df: DataFrame, config: StreamingConfig) -> DataFrame:
    """Normalize currency to USD, compute event partitions, and score single-event risk."""
    # Build a fast Spark lookup map from our currency-to-USD table.
    fx_expr = F.create_map([F.lit(item) for pair in FX_RATES_TO_USD.items() for item in pair])
    elevated_countries = sorted(ELEVATED_RISK_COUNTRIES)

    # Convert amounts to USD, add date/hour folders for S3, and flag single-event signals.
    df = (
        valid_df.withColumn("fx_rate", fx_expr[F.col("currency")])
        .withColumn("amount_usd", F.round(F.col("amount") * F.col("fx_rate"), 2))
        .withColumn("event_date", F.to_date(F.col("event_ts")).cast("string"))
        .withColumn("event_hour", F.date_format(F.col("event_ts"), "HH"))
        .withColumn(
            "is_high_value",
            F.col("amount_usd") >= F.lit(config.high_value_threshold_usd),
        )
        .withColumn(
            "is_elevated_risk_country",
            F.col("country").isin(elevated_countries),
        )
        .withColumn(
            "is_digital_wire",
            (F.col("transaction_type") == F.lit("WIRE"))
            & (F.col("amount_usd") >= F.lit(5000.0))
            & F.col("channel").isin(["WEB", "MOBILE"]),
        )
        .withColumn(
            "is_sub_threshold_activity",
            F.col("transaction_type").isin(["DEPOSIT", "TRANSFER"])
            & F.col("amount_usd").between(STRUCTURING_LOWER_USD, STRUCTURING_UPPER_USD),
        )
    )

    # Add up risk points from a baseline of 5 and cap the score at 100.
    score_expr = (
        F.lit(5)
        + F.when(
            F.col("amount_usd") >= F.lit(50000.0),
            F.lit(65),
        )
        .when(F.col("is_high_value"), F.lit(45))
        .otherwise(F.lit(0))
        + F.when(F.col("is_elevated_risk_country"), F.lit(40)).otherwise(F.lit(0))
        + F.when(F.col("is_digital_wire"), F.lit(20)).otherwise(F.lit(0))
        + F.when(F.col("is_sub_threshold_activity"), F.lit(15)).otherwise(F.lit(0))
    )

    return df.withColumn(
        "single_tx_risk_score",
        F.least(score_expr, F.lit(100)),
    ).withColumn(
        "single_tx_severity",
        F.when(F.col("single_tx_risk_score") >= 85, F.lit("CRITICAL"))
        .when(F.col("single_tx_risk_score") >= 60, F.lit("HIGH"))
        .when(F.col("single_tx_risk_score") >= 35, F.lit("MEDIUM"))
        .otherwise(F.lit("LOW")),
    )


def build_single_tx_alerts(enriched_df: DataFrame) -> DataFrame:
    """Emit immediate alerts for high-risk individual transactions (HIGH or CRITICAL)."""
    # Only transactions scoring 60 or higher trigger an immediate alert.
    flagged = enriched_df.filter(F.col("single_tx_risk_score") >= 60)

    rule_code = (
        F.when(F.col("is_elevated_risk_country"), F.lit("ELEVATED_RISK_JURISDICTION"))
        .when(F.col("is_high_value") & F.col("is_digital_wire"), F.lit("HIGH_VALUE_DIGITAL_WIRE"))
        .otherwise(F.lit("HIGH_VALUE_TRANSACTION"))
    )

    reason = F.concat(
        F.lit("Immediate high-risk transaction "),
        F.col("transaction_id"),
        F.lit(" ("),
        F.col("transaction_type"),
        F.lit(" via "),
        F.col("channel"),
        F.lit(" in "),
        F.col("country"),
        F.lit(") amount $"),
        F.format_number(F.col("amount_usd"), 2),
        F.lit(" USD"),
    )

    # Use a SHA-256 hash as alert_id so retries overwrite the same DynamoDB record cleanly.
    return flagged.select(
        F.sha2(
            F.concat_ws(":", F.col("account_id"), F.col("transaction_id"), rule_code),
            256,
        ).alias("alert_id"),
        F.col("account_id"),
        rule_code.alias("rule_code"),
        F.col("single_tx_severity").alias("severity"),
        F.col("single_tx_risk_score").cast("int").alias("risk_score"),
        reason.alias("reason"),
        F.col("amount_usd").cast("double").alias("amount_usd"),
        F.col("event_timestamp").alias("detected_at"),
        F.col("transaction_id"),
        F.lit(None).cast("string").alias("window_start"),
        F.lit(None).cast("string").alias("window_end"),
    )


def build_windowed_fraud_alerts(enriched_df: DataFrame, config: StreamingConfig) -> DataFrame:
    """
    Detect stateful sliding-window anomalies across accounts:
      - VELOCITY_BURST: too many transactions in a short sliding window
      - STRUCTURING_SUSPICION: multiple sub-$10k transactions summing above structuring limit
      - IMPOSSIBLE_TRAVEL: transactions from >= 2 distinct countries in the short window
    """
    window_duration = f"{config.velocity_window_minutes} minutes"

    # Group events per account in overlapping 5-minute windows (moving every 1 minute).
    # The watermark lets Spark accept slightly delayed messages without holding memory forever.
    aggregated = (
        enriched_df.withWatermark("event_ts", config.watermark_delay)
        .groupBy(
            F.window(F.col("event_ts"), window_duration, "1 minute"),
            F.col("account_id"),
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("amount_usd"), 2).alias("window_total_usd"),
            F.max("amount_usd").alias("max_single_tx_usd"),
            F.approx_count_distinct("country").alias("distinct_countries"),
            F.max("transaction_id").alias("latest_transaction_id"),
            F.max("event_ts").alias("latest_event_ts"),
        )
    )

    # Check each account window against burst, smurfing, and multi-country travel rules.
    is_velocity = F.col("tx_count") >= F.lit(config.velocity_max_tx_count)
    is_structuring = (
        (F.col("tx_count") >= F.lit(config.structuring_min_tx_count))
        & (F.col("window_total_usd") >= F.lit(config.structuring_total_usd))
        & (F.col("max_single_tx_usd") < F.lit(config.high_value_threshold_usd))
    )
    is_impossible_travel = F.col("distinct_countries") >= F.lit(2)

    suspicious = aggregated.filter(is_velocity | is_structuring | is_impossible_travel)

    rule_code = (
        F.when(is_impossible_travel, F.lit("IMPOSSIBLE_TRAVEL"))
        .when(is_structuring, F.lit("STRUCTURING_SUSPICION"))
        .otherwise(F.lit("VELOCITY_BURST"))
    )

    risk_score = (
        F.when(is_impossible_travel & is_velocity, F.lit(95))
        .when(is_impossible_travel, F.lit(88))
        .when(is_structuring, F.lit(82))
        .otherwise(
            F.least(
                F.lit(65) + (F.col("tx_count") - F.lit(config.velocity_max_tx_count)) * 5,
                F.lit(95),
            )
        )
    )

    severity = (
        F.when(risk_score >= 85, F.lit("CRITICAL"))
        .when(risk_score >= 60, F.lit("HIGH"))
        .otherwise(F.lit("MEDIUM"))
    )

    reason = (
        F.when(
            is_impossible_travel,
            F.concat(
                F.lit("Transactions observed across "),
                F.col("distinct_countries").cast("string"),
                F.lit(" distinct countries within "),
                F.lit(window_duration),
            ),
        )
        .when(
            is_structuring,
            F.concat(
                F.col("tx_count").cast("string"),
                F.lit(" sub-threshold transactions totaling $"),
                F.format_number(F.col("window_total_usd"), 2),
                F.lit(" USD within "),
                F.lit(window_duration),
            ),
        )
        .otherwise(
            F.concat(
                F.lit("Velocity burst: "),
                F.col("tx_count").cast("string"),
                F.lit(" transactions totaling $"),
                F.format_number(F.col("window_total_usd"), 2),
                F.lit(" USD within "),
                F.lit(window_duration),
            )
        )
    )

    win_start = F.date_format(F.col("window.start"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    win_end = F.date_format(F.col("window.end"), "yyyy-MM-dd'T'HH:mm:ss'Z'")

    return suspicious.select(
        F.sha2(
            F.concat_ws(":", F.col("account_id"), win_start, rule_code),
            256,
        ).alias("alert_id"),
        F.col("account_id"),
        rule_code.alias("rule_code"),
        severity.alias("severity"),
        risk_score.cast("int").alias("risk_score"),
        reason.alias("reason"),
        F.col("window_total_usd").cast("double").alias("amount_usd"),
        F.date_format(F.col("latest_event_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("detected_at"),
        F.col("latest_transaction_id").alias("transaction_id"),
        win_start.alias("window_start"),
        win_end.alias("window_end"),
    )
