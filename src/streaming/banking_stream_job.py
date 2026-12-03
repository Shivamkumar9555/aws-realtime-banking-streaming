"""Main PySpark Structured Streaming job for real-time AWS/Kafka banking pipeline."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from aws_sinks.dynamodb_sink import DynamoDBFraudSink
from banking_core.config import StreamingConfig
from streaming.transformations import (
    build_single_tx_alerts,
    build_windowed_fraud_alerts,
    enrich_transactions,
    parse_and_route_raw_stream,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("banking-stream-job")


def create_spark_session(
    config: StreamingConfig,
    app_name: str = "RealtimeBankingFraud",
) -> SparkSession:
    """Create configured SparkSession for local execution or AWS EMR Serverless."""
    builder = SparkSession.builder.appName(app_name)

    # Local Docker needs the Kafka connector jar downloaded; AWS EMR provides packages via deploy.
    if config.env == "local":
        builder = builder.config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )

    # Keep shuffle partitions modest for small/medium streams and force UTC timestamps.
    builder = (
        builder.config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    return builder.getOrCreate()


def _make_alert_batch_writer(
    config: StreamingConfig,
    enable_dynamodb: bool,
    gold_subpath: str,
) -> Callable[[DataFrame, int], None]:
    """Build a foreachBatch handler persisting alerts to Kafka, Gold S3/Parquet, and DynamoDB."""
    kafka_opts = config.kafka_spark_options()
    gold_path = f"{config.s3_gold_path.rstrip('/')}/{gold_subpath}"

    def _write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        # Cache once because we write the same alerts to Kafka, S3 Gold, and DynamoDB.
        cached_df = batch_df.cache()
        try:
            # 1. Publish structured alerts to Kafka
            kafka_payload_df = cached_df.select(
                F.col("account_id").cast("string").alias("key"),
                F.to_json(F.struct(*cached_df.columns)).alias("value"),
            )
            (
                kafka_payload_df.write.format("kafka")
                .options(**kafka_opts)
                .option("topic", config.alerts_topic)
                .save()
            )

            # 2. Persist Gold Parquet archive partitioned by alert rule
            (
                cached_df.withColumn("batch_id", F.lit(batch_id))
                .write.mode("append")
                .partitionBy("rule_code")
                .parquet(gold_path)
            )

            # 3. Upsert into DynamoDB for low-latency banking risk lookups
            if enable_dynamodb:
                records = [row.asDict(recursive=True) for row in cached_df.collect()]
                sink = DynamoDBFraudSink(
                    alerts_table_name=config.dynamodb_alerts_table,
                    account_risk_table_name=config.dynamodb_account_risk_table,
                    region_name=config.aws_region,
                    endpoint_url=config.dynamodb_endpoint_url,
                )
                sink.write_alerts(records)
        finally:
            cached_df.unpersist()

    return _write_batch


def _trigger_kwargs(config: StreamingConfig, run_once: bool) -> dict[str, object]:
    # availableNow drains existing Kafka data once and stops (handy for tests/backfills).
    if run_once:
        return {"availableNow": True}
    return {"processingTime": config.trigger_interval}


def run_streaming_pipeline(
    config: StreamingConfig,
    run_once: bool = False,
    enable_dynamodb: bool = True,
) -> list[StreamingQuery]:
    """Start all Structured Streaming queries for Bronze, Silver, DLQ, and Fraud Alerts."""
    spark = create_spark_session(config)
    spark.sparkContext.setLogLevel("WARN")

    kafka_opts = config.kafka_spark_options()
    trigger = _trigger_kwargs(config, run_once)

    # Connect Spark to the raw Kafka input stream; read from oldest offsets when testing locally.
    raw_kafka_df = (
        spark.readStream.format("kafka")
        .options(**kafka_opts)
        .option("subscribe", config.raw_topic)
        .option("startingOffsets", "latest" if config.env == "aws" else "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Bronze raw audit trail
    bronze_query = (
        raw_kafka_df.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_payload"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_ingest_ts"),
            F.to_date(F.col("timestamp")).cast("string").alias("ingest_date"),
        )
        .writeStream.queryName("bronze_raw_transactions")
        .format("parquet")
        .option("path", f"{config.s3_raw_path.rstrip('/')}/transactions_raw")
        .option("checkpointLocation", config.checkpoint_path("bronze_raw"))
        .partitionBy("ingest_date")
        .outputMode("append")
        .trigger(**trigger)
        .start()
    )

    valid_df, dlq_df = parse_and_route_raw_stream(raw_kafka_df)

    # Dead-letter queue Kafka sink for malformed payloads
    dlq_query = (
        dlq_df.select(
            F.col("dlq_key").alias("key"),
            F.col("dlq_value").alias("value"),
        )
        .writeStream.queryName("dlq_invalid_transactions")
        .format("kafka")
        .options(**kafka_opts)
        .option("topic", config.dlq_topic)
        .option("checkpointLocation", config.checkpoint_path("dlq_kafka"))
        .outputMode("append")
        .trigger(**trigger)
        .start()
    )

    enriched_df = enrich_transactions(valid_df, config)

    # Silver enriched Kafka sink
    validated_kafka_query = (
        enriched_df.select(
            F.col("account_id").alias("key"),
            F.to_json(F.struct(*enriched_df.columns)).alias("value"),
        )
        .writeStream.queryName("silver_validated_kafka")
        .format("kafka")
        .options(**kafka_opts)
        .option("topic", config.validated_topic)
        .option("checkpointLocation", config.checkpoint_path("silver_kafka"))
        .outputMode("append")
        .trigger(**trigger)
        .start()
    )

    # Silver Parquet lakehouse sink
    silver_parquet_query = (
        enriched_df.writeStream.queryName("silver_transactions_parquet")
        .format("parquet")
        .option("path", f"{config.s3_silver_path.rstrip('/')}/transactions_validated")
        .option("checkpointLocation", config.checkpoint_path("silver_parquet"))
        .partitionBy("event_date", "event_hour")
        .outputMode("append")
        .trigger(**trigger)
        .start()
    )

    # Gold stream 1: immediate single-transaction alerts
    single_alerts_df = build_single_tx_alerts(enriched_df)
    single_alerts_query = (
        single_alerts_df.writeStream.queryName("gold_single_tx_alerts")
        .foreachBatch(_make_alert_batch_writer(config, enable_dynamodb, "single_tx_alerts"))
        .option("checkpointLocation", config.checkpoint_path("gold_single_alerts"))
        .outputMode("append")
        .trigger(**trigger)
        .start()
    )

    # Gold stream 2: stateful sliding-window behavioral fraud alerts
    window_alerts_df = build_windowed_fraud_alerts(enriched_df, config)
    window_alerts_query = (
        window_alerts_df.writeStream.queryName("gold_windowed_fraud_alerts")
        .foreachBatch(_make_alert_batch_writer(config, enable_dynamodb, "windowed_alerts"))
        .option("checkpointLocation", config.checkpoint_path("gold_window_alerts"))
        .outputMode("update")
        .trigger(**trigger)
        .start()
    )

    queries = [
        bronze_query,
        dlq_query,
        validated_kafka_query,
        silver_parquet_query,
        single_alerts_query,
        window_alerts_query,
    ]
    logger.info("Started %d streaming queries in env=%s", len(queries), config.env)
    return queries


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Real-time AWS PySpark + Kafka Banking Stream")
    parser.add_argument("--env", choices=["local", "aws"], default=None)
    parser.add_argument(
        "--run-once",
        action="store_true",
        default=False,
        help="Process available offsets and exit cleanly (useful for tests/backfills).",
    )
    parser.add_argument(
        "--disable-dynamodb",
        action="store_true",
        default=False,
        help="Skip writing fraud alerts to DynamoDB.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = StreamingConfig.from_env(env_override=args.env)
    queries = run_streaming_pipeline(
        config=config,
        run_once=args.run_once,
        enable_dynamodb=not args.disable_dynamodb,
    )
    # Keep the process alive until all one-shot batches finish or any stream stops.
    if args.run_once:
        for query in queries:
            query.awaitTermination()
    else:
        queries[0].sparkSession.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
