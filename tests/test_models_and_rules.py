"""Unit tests for banking transaction models, fraud scoring rules, and runtime config."""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from banking_core.config import StreamingConfig
from banking_core.fraud_rules import (
    classify_account_risk,
    evaluate_single_transaction,
    normalize_to_usd,
    severity_from_score,
)
from banking_core.models import (
    AlertSeverity,
    Channel,
    RiskStatus,
    TransactionEvent,
    TransactionType,
)


class TestTransactionModelsAndConfig(unittest.TestCase):
    def test_valid_transaction_roundtrip(self) -> None:
        event = TransactionEvent(
            transaction_id="TX-1001",
            account_id="ACC-1001",
            transaction_type=TransactionType.CARD_PAYMENT,
            amount=250.50,
            currency="USD",
            channel=Channel.POS,
            country="US",
            event_timestamp="2026-12-03T12:00:00Z",
            merchant_id="MRC-01",
        )
        restored = TransactionEvent.from_json(event.to_json())
        self.assertEqual(restored.transaction_id, "TX-1001")
        self.assertEqual(restored.currency, "USD")
        self.assertEqual(restored.amount, 250.50)

    def test_rejects_negative_amount(self) -> None:
        with self.assertRaises(ValueError):
            TransactionEvent(
                transaction_id="TX-BAD-1",
                account_id="ACC-1001",
                transaction_type=TransactionType.DEPOSIT,
                amount=-10.0,
                currency="USD",
                channel=Channel.ACH,
                country="US",
                event_timestamp="2026-12-03T12:00:00Z",
            )

    def test_requires_counterparty_for_wire(self) -> None:
        with self.assertRaises(ValueError):
            TransactionEvent(
                transaction_id="TX-WIRE-1",
                account_id="ACC-1001",
                transaction_type=TransactionType.WIRE,
                amount=1200.0,
                currency="USD",
                channel=Channel.WEB,
                country="US",
                event_timestamp="2026-12-03T12:00:00Z",
            )

    def test_rejects_invalid_currency_and_country(self) -> None:
        with self.assertRaises(ValueError):
            TransactionEvent(
                transaction_id="TX-BAD-2",
                account_id="ACC-1001",
                transaction_type=TransactionType.DEPOSIT,
                amount=100.0,
                currency="ZZZ",
                channel=Channel.ATM,
                country="US",
                event_timestamp="2026-12-03T12:00:00Z",
            )
        with self.assertRaises(ValueError):
            TransactionEvent(
                transaction_id="TX-BAD-3",
                account_id="ACC-1001",
                transaction_type=TransactionType.DEPOSIT,
                amount=100.0,
                currency="USD",
                channel=Channel.ATM,
                country="USA",
                event_timestamp="2026-12-03T12:00:00Z",
            )

    def test_normalize_to_usd(self) -> None:
        self.assertEqual(normalize_to_usd(100.0, "USD"), 100.0)
        self.assertEqual(normalize_to_usd(100.0, "EUR"), 108.0)
        with self.assertRaises(ValueError):
            normalize_to_usd(100.0, "BTC")

    def test_fraud_rules_high_value_digital_wire(self) -> None:
        wire = TransactionEvent(
            transaction_id="TX-HIGH-1",
            account_id="ACC-9004",
            transaction_type=TransactionType.WIRE,
            amount=55000.0,
            currency="USD",
            channel=Channel.WEB,
            country="GB",
            event_timestamp="2026-12-03T12:00:00Z",
            counterparty_account_id="EXT-999",
        )
        score, rules, _ = evaluate_single_transaction(wire)
        self.assertGreaterEqual(score, 85)
        self.assertIn("HIGH_VALUE_TRANSACTION", rules)
        self.assertIn("HIGH_VALUE_DIGITAL_WIRE", rules)
        self.assertEqual(severity_from_score(score), AlertSeverity.CRITICAL)

    def test_classify_account_risk(self) -> None:
        self.assertEqual(
            classify_account_risk(AlertSeverity.LOW, 0),
            RiskStatus.NORMAL,
        )
        self.assertEqual(
            classify_account_risk(AlertSeverity.HIGH, 1),
            RiskStatus.REVIEW,
        )
        self.assertEqual(
            classify_account_risk(AlertSeverity.CRITICAL, 1),
            RiskStatus.FROZEN,
        )
        self.assertEqual(
            classify_account_risk(AlertSeverity.MEDIUM, 3),
            RiskStatus.FROZEN,
        )

    def test_config_aws_msk_iam_options(self) -> None:
        old_env = os.environ.get("BANKING_ENV")
        try:
            cfg = StreamingConfig.from_env(env_override="aws")
            opts = cfg.kafka_spark_options()
            self.assertEqual(opts["kafka.security.protocol"], "SASL_SSL")
            self.assertEqual(opts["kafka.sasl.mechanism"], "AWS_MSK_IAM")
            self.assertIn(
                "IAMClientCallbackHandler",
                opts["kafka.sasl.client.callback.handler.class"],
            )
        finally:
            if old_env is not None:
                os.environ["BANKING_ENV"] = old_env


if __name__ == "__main__":
    unittest.main()
