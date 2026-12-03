"""PySpark DataFrame transformation tests (executed when PySpark + Java are installed)."""

from __future__ import annotations

import importlib.util
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

PYSPARK_AVAILABLE = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(PYSPARK_AVAILABLE, "pyspark is not installed in local environment")
class TestSparkTransformations(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("banking-unit-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_parse_routes_valid_and_dlq(self) -> None:
        from pyspark.sql import functions as F

        from banking_core.config import StreamingConfig
        from streaming.transformations import (
            build_single_tx_alerts,
            enrich_transactions,
            parse_and_route_raw_stream,
        )

        valid_payload = json.dumps(
            {
                "transaction_id": "TX-1",
                "account_id": "ACC-100",
                "transaction_type": "WIRE",
                "amount": 55000.0,
                "currency": "USD",
                "channel": "WEB",
                "country": "GB",
                "event_timestamp": "2026-12-03T12:00:00Z",
                "counterparty_account_id": "EXT-55",
            }
        )
        bad_payload = json.dumps(
            {
                "transaction_id": "TX-BAD",
                "account_id": "ACC-200",
                "transaction_type": "CARD_PAYMENT",
                "amount": -5.0,
                "currency": "USD",
                "channel": "WEB",
                "country": "US",
                "event_timestamp": "2026-12-03T12:00:00Z",
            }
        )

        raw_df = self.spark.createDataFrame(
            [
                ("ACC-100", valid_payload, "raw", 0, 1),
                ("ACC-200", bad_payload, "raw", 0, 2),
                ("MALFORMED", "{not-json", "raw", 0, 3),
            ],
            ["key", "value", "topic", "partition", "offset"],
        ).withColumn("timestamp", F.current_timestamp())

        valid_df, dlq_df = parse_and_route_raw_stream(raw_df)
        self.assertEqual(valid_df.count(), 1)
        self.assertEqual(dlq_df.count(), 2)

        cfg = StreamingConfig.from_env("local")
        enriched = enrich_transactions(valid_df, cfg)
        alerts = build_single_tx_alerts(enriched).collect()
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["severity"], "CRITICAL")
        self.assertEqual(alerts[0]["rule_code"], "HIGH_VALUE_DIGITAL_WIRE")

    def test_windowed_velocity_and_impossible_travel(self) -> None:
        from pyspark.sql import functions as F

        from banking_core.config import StreamingConfig
        from streaming.transformations import (
            build_windowed_fraud_alerts,
            enrich_transactions,
            parse_and_route_raw_stream,
        )

        rows = []
        countries = ["US", "DE", "US", "US", "US"]
        for idx, country in enumerate(countries):
            payload = json.dumps(
                {
                    "transaction_id": f"TX-W-{idx}",
                    "account_id": "ACC-WIN-1",
                    "transaction_type": "CARD_PAYMENT",
                    "amount": 200.0,
                    "currency": "USD",
                    "channel": "POS",
                    "country": country,
                    "event_timestamp": f"2026-12-03T12:00:0{idx}Z",
                }
            )
            rows.append(("ACC-WIN-1", payload, "raw", 0, idx))

        raw_df = self.spark.createDataFrame(
            rows, ["key", "value", "topic", "partition", "offset"]
        ).withColumn("timestamp", F.current_timestamp())

        valid_df, _ = parse_and_route_raw_stream(raw_df)
        cfg = StreamingConfig.from_env("local")
        enriched = enrich_transactions(valid_df, cfg)
        window_alerts = build_windowed_fraud_alerts(enriched, cfg).collect()
        self.assertGreater(len(window_alerts), 0)
        self.assertEqual(window_alerts[0]["rule_code"], "IMPOSSIBLE_TRAVEL")


if __name__ == "__main__":
    unittest.main()
