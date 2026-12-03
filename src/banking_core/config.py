"""Runtime configuration for local and AWS EMR Serverless / MSK execution."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class StreamingConfig:
    """Configuration values controlling Kafka, Spark, Storage, DynamoDB, and Fraud rules."""

    env: str
    aws_region: str
    kafka_bootstrap_servers: str
    kafka_security_protocol: str
    kafka_auth_mode: str
    raw_topic: str
    validated_topic: str
    alerts_topic: str
    dlq_topic: str
    s3_raw_path: str
    s3_silver_path: str
    s3_gold_path: str
    checkpoint_base_path: str
    dynamodb_endpoint_url: str | None
    dynamodb_alerts_table: str
    dynamodb_account_risk_table: str
    high_value_threshold_usd: float
    velocity_window_minutes: int
    velocity_max_tx_count: int
    structuring_total_usd: float
    structuring_min_tx_count: int
    watermark_delay: str
    trigger_interval: str

    @classmethod
    def from_env(cls, env_override: str | None = None) -> StreamingConfig:
        """Build configuration from environment variables with safe defaults."""
        # Pick 'local' (Docker) or 'aws' (MSK + EMR) from CLI flag or env var.
        env = (env_override or os.getenv("BANKING_ENV", "local")).strip().lower()
        if env not in {"local", "aws"}:
            raise ValueError(f"Unsupported BANKING_ENV '{env}'. Expected 'local' or 'aws'.")

        # Local Kafka uses plain text; AWS MSK requires encrypted IAM authentication.
        default_protocol = "SASL_SSL" if env == "aws" else "PLAINTEXT"
        default_auth_mode = "IAM" if env == "aws" else "NONE"

        # Empty string means real AWS DynamoDB; a URL like http://localhost:4566 uses LocalStack.
        endpoint = os.getenv("DYNAMODB_ENDPOINT_URL", "").strip() or None

        return cls(
            env=env,
            aws_region=os.getenv("AWS_REGION", "us-east-1"),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kafka_security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", default_protocol),
            kafka_auth_mode=os.getenv("KAFKA_AUTH_MODE", default_auth_mode).upper(),
            raw_topic=os.getenv("KAFKA_RAW_TOPIC", "banking.transactions.raw"),
            validated_topic=os.getenv("KAFKA_VALIDATED_TOPIC", "banking.transactions.validated"),
            alerts_topic=os.getenv("KAFKA_ALERTS_TOPIC", "banking.fraud.alerts"),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "banking.transactions.dlq"),
            s3_raw_path=os.getenv("S3_RAW_PATH", "./data/lakehouse/bronze"),
            s3_silver_path=os.getenv("S3_SILVER_PATH", "./data/lakehouse/silver"),
            s3_gold_path=os.getenv("S3_GOLD_PATH", "./data/lakehouse/gold"),
            checkpoint_base_path=os.getenv("CHECKPOINT_BASE_PATH", "./checkpoints"),
            dynamodb_endpoint_url=endpoint,
            dynamodb_alerts_table=os.getenv("DYNAMODB_ALERTS_TABLE", "banking-fraud-alerts"),
            dynamodb_account_risk_table=os.getenv(
                "DYNAMODB_ACCOUNT_RISK_TABLE", "banking-account-risk"
            ),
            high_value_threshold_usd=float(os.getenv("HIGH_VALUE_THRESHOLD_USD", "10000.0")),
            velocity_window_minutes=int(os.getenv("VELOCITY_WINDOW_MINUTES", "5")),
            velocity_max_tx_count=int(os.getenv("VELOCITY_MAX_TX_COUNT", "5")),
            structuring_total_usd=float(os.getenv("STRUCTURING_TOTAL_USD", "15000.0")),
            structuring_min_tx_count=int(os.getenv("STRUCTURING_MIN_TX_COUNT", "3")),
            watermark_delay=os.getenv("SPARK_WATERMARK_DELAY", "2 minutes"),
            trigger_interval=os.getenv("SPARK_TRIGGER_INTERVAL", "10 seconds"),
        )

    def kafka_spark_options(self) -> dict[str, str]:
        """Return Spark Kafka connector options for local PLAINTEXT or AWS MSK IAM auth."""
        options: dict[str, str] = {
            "kafka.bootstrap.servers": self.kafka_bootstrap_servers,
            "kafka.security.protocol": self.kafka_security_protocol,
        }
        # Tell Spark's Kafka client to sign requests with AWS IAM instead of a password.
        if self.kafka_security_protocol.upper() == "SASL_SSL" and self.kafka_auth_mode == "IAM":
            options.update(
                {
                    "kafka.sasl.mechanism": "AWS_MSK_IAM",
                    "kafka.sasl.jaas.config": (
                        "software.amazon.msk.auth.iam.IAMLoginModule required;"
                    ),
                    "kafka.sasl.client.callback.handler.class": (
                        "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
                    ),
                }
            )
        return options

    def checkpoint_path(self, stream_name: str) -> str:
        """Return checkpoint directory for a named streaming query."""
        base = self.checkpoint_base_path.rstrip("/")
        return f"{base}/{stream_name}"
