"""Tests for DynamoDB fraud alert sink and account risk escalation."""

from __future__ import annotations

import sys
import unittest
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from aws_sinks.dynamodb_sink import DynamoDBFraudSink


class _FakeBatchWriter:
    def __init__(self, target_list: list[dict[str, Any]]) -> None:
        self.target_list = target_list

    def put_item(self, Item: dict[str, Any]) -> None:  # noqa: N803
        self.target_list.append(Item)


class _FakeTable:
    def __init__(self) -> None:
        self.items: list[dict[str, Any]] = []
        self.updates: list[dict[str, Any]] = []

    @contextmanager
    def batch_writer(self, overwrite_by_pkeys: list[str] | None = None):
        del overwrite_by_pkeys
        yield _FakeBatchWriter(self.items)

    def update_item(self, **kwargs: Any) -> None:
        self.updates.append(kwargs)


class _FakeDynamoResource:
    def __init__(self) -> None:
        self.tables: dict[str, _FakeTable] = {
            "alerts": _FakeTable(),
            "risk": _FakeTable(),
        }

    def Table(self, name: str) -> _FakeTable:  # noqa: N802
        return self.tables[name]


class TestDynamoDBFraudSink(unittest.TestCase):
    def test_write_alerts_converts_decimals_and_escalates_risk(self) -> None:
        fake_ddb = _FakeDynamoResource()
        sink = DynamoDBFraudSink(
            alerts_table_name="alerts",
            account_risk_table_name="risk",
            dynamodb_resource=fake_ddb,
        )

        alerts = [
            {
                "alert_id": "A-1",
                "account_id": "ACC-9001",
                "rule_code": "VELOCITY_BURST",
                "severity": "HIGH",
                "risk_score": 75,
                "reason": "6 tx in 5m",
                "amount_usd": 2450.75,
                "detected_at": "2026-12-03T12:00:00Z",
            },
            {
                "alert_id": "A-2",
                "account_id": "ACC-9003",
                "rule_code": "IMPOSSIBLE_TRAVEL",
                "severity": "CRITICAL",
                "risk_score": 92,
                "reason": "US -> JP within 5m",
                "amount_usd": 840.0,
                "detected_at": "2026-12-03T12:01:00Z",
            },
        ]

        written = sink.write_alerts(alerts)
        self.assertEqual(written, 2)
        self.assertEqual(len(fake_ddb.tables["alerts"].items), 2)
        self.assertIsInstance(fake_ddb.tables["alerts"].items[0]["amount_usd"], Decimal)

        risk_updates = fake_ddb.tables["risk"].updates
        self.assertEqual(len(risk_updates), 2)
        by_account = {u["Key"]["account_id"]: u["ExpressionAttributeValues"] for u in risk_updates}
        self.assertEqual(by_account["ACC-9001"][":status"], "REVIEW")
        self.assertEqual(by_account["ACC-9003"][":status"], "FROZEN")

    def test_empty_batch_noop(self) -> None:
        fake_ddb = _FakeDynamoResource()
        sink = DynamoDBFraudSink("alerts", "risk", dynamodb_resource=fake_ddb)
        self.assertEqual(sink.write_alerts([]), 0)
        self.assertEqual(len(fake_ddb.tables["alerts"].items), 0)


if __name__ == "__main__":
    unittest.main()
