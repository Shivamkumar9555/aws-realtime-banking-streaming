"""PySpark StructType schemas for banking transaction streaming events."""

from __future__ import annotations

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

TRANSACTION_EVENT_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), nullable=False),
        StructField("account_id", StringType(), nullable=False),
        StructField("transaction_type", StringType(), nullable=False),
        StructField("amount", DoubleType(), nullable=False),
        StructField("currency", StringType(), nullable=False),
        StructField("channel", StringType(), nullable=False),
        StructField("country", StringType(), nullable=False),
        StructField("event_timestamp", StringType(), nullable=False),
        StructField("merchant_id", StringType(), nullable=True),
        StructField("merchant_category", StringType(), nullable=True),
        StructField("counterparty_account_id", StringType(), nullable=True),
        StructField("device_id", StringType(), nullable=True),
        StructField("ip_address", StringType(), nullable=True),
        StructField("schema_version", StringType(), nullable=True),
    ]
)
