"""DynamoDB sink for idempotent fraud alert persistence and account risk state updates."""

from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any

from banking_core.fraud_rules import classify_account_risk
from banking_core.models import AlertSeverity

logger = logging.getLogger(__name__)


def _to_dynamodb_value(value: Any) -> Any:
    """Convert floats into DynamoDB-safe Decimal objects recursively."""
    # DynamoDB rejects Python floats, so convert numbers to exact Decimal values.
    if isinstance(value, float):
        return Decimal(str(round(value, 4)))
    if isinstance(value, dict):
        # Skip None values because empty attributes are cleaner to omit in DynamoDB.
        return {k: _to_dynamodb_value(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_to_dynamodb_value(v) for v in value]
    return value


class DynamoDBFraudSink:
    """Persists fraud alerts and updates per-account real-time risk status in DynamoDB."""

    def __init__(
        self,
        alerts_table_name: str,
        account_risk_table_name: str,
        region_name: str = "us-east-1",
        endpoint_url: str | None = None,
        dynamodb_resource: Any | None = None,
    ) -> None:
        if dynamodb_resource is None:
            import boto3

            # Allow injecting a fake resource in tests or connecting to LocalStack locally.
            kwargs: dict[str, Any] = {"region_name": region_name}
            if endpoint_url:
                kwargs["endpoint_url"] = endpoint_url
            dynamodb_resource = boto3.resource("dynamodb", **kwargs)

        self.alerts_table = dynamodb_resource.Table(alerts_table_name)
        self.account_risk_table = dynamodb_resource.Table(account_risk_table_name)

    def write_alerts(self, alerts: list[dict[str, Any]]) -> int:
        """
        Write a batch of fraud alerts idempotently and update account risk posture.

        Returns the number of alert records persisted.
        """
        if not alerts:
            return 0

        account_summary: dict[str, dict[str, Any]] = {}
        severity_rank = {
            AlertSeverity.LOW: 1,
            AlertSeverity.MEDIUM: 2,
            AlertSeverity.HIGH: 3,
            AlertSeverity.CRITICAL: 4,
        }

        # Write alerts in batch and overwrite matching keys so retries never create duplicates.
        with self.alerts_table.batch_writer(overwrite_by_pkeys=["account_id", "alert_id"]) as batch:
            for alert in alerts:
                item = _to_dynamodb_value(alert)
                batch.put_item(Item=item)

                # Track the highest severity and alert count per account in this micro-batch.
                account_id = str(alert["account_id"])
                sev = AlertSeverity(str(alert["severity"]).upper())
                score = int(alert.get("risk_score", 0))
                detected_at = str(alert["detected_at"])

                existing = account_summary.get(account_id)
                if existing is None:
                    account_summary[account_id] = {
                        "max_severity": sev,
                        "max_score": score,
                        "alert_count": 1,
                        "last_alert_at": detected_at,
                        "last_rule_code": str(alert["rule_code"]),
                    }
                else:
                    if severity_rank[sev] > severity_rank[existing["max_severity"]]:
                        existing["max_severity"] = sev
                    existing["max_score"] = max(existing["max_score"], score)
                    existing["alert_count"] += 1
                    if detected_at > existing["last_alert_at"]:
                        existing["last_alert_at"] = detected_at
                        existing["last_rule_code"] = str(alert["rule_code"])

        # Update each affected account's overall risk status (NORMAL -> REVIEW -> FROZEN).
        for account_id, summary in account_summary.items():
            risk_status = classify_account_risk(
                max_severity=summary["max_severity"],
                alert_count_in_window=summary["alert_count"],
            )
            self.account_risk_table.update_item(
                Key={"account_id": account_id},
                UpdateExpression=(
                    "SET risk_status = :status, "
                    "max_severity = :sev, "
                    "latest_risk_score = :score, "
                    "last_rule_code = :rule, "
                    "last_alert_at = :ts "
                    "ADD total_alerts :inc"
                ),
                ExpressionAttributeValues={
                    ":status": risk_status.value,
                    ":sev": summary["max_severity"].value,
                    ":score": Decimal(summary["max_score"]),
                    ":rule": summary["last_rule_code"],
                    ":ts": summary["last_alert_at"],
                    ":inc": Decimal(summary["alert_count"]),
                },
            )

        logger.info(
            "Persisted %d fraud alerts across %d accounts to DynamoDB",
            len(alerts),
            len(account_summary),
        )
        return len(alerts)
