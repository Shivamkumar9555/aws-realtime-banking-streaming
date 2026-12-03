"""Domain models and validation logic for banking transactions and fraud alerts."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class TransactionType(StrEnum):
    """Supported real-time banking transaction types."""

    DEPOSIT = "DEPOSIT"
    WITHDRAWAL = "WITHDRAWAL"
    TRANSFER = "TRANSFER"
    CARD_PAYMENT = "CARD_PAYMENT"
    WIRE = "WIRE"


class Channel(StrEnum):
    """Customer origination channels."""

    MOBILE = "MOBILE"
    WEB = "WEB"
    ATM = "ATM"
    POS = "POS"
    ACH = "ACH"


class AlertSeverity(StrEnum):
    """Fraud alert severity tiers."""

    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class RiskStatus(StrEnum):
    """Customer account risk posture."""

    NORMAL = "NORMAL"
    REVIEW = "REVIEW"
    FROZEN = "FROZEN"


SUPPORTED_CURRENCIES = frozenset({"USD", "EUR", "GBP", "INR", "CAD", "AUD", "SGD", "JPY"})


def parse_iso_timestamp(value: str) -> datetime:
    """Parse an ISO-8601 timestamp string and enforce timezone-aware UTC."""
    normalized = value.strip()
    # Python's fromisoformat handles '+00:00' across versions; convert trailing 'Z' to UTC offset.
    if normalized.endswith("Z"):
        normalized = f"{normalized[:-1]}+00:00"
    parsed = datetime.fromisoformat(normalized)
    # Treat timestamps without a timezone as UTC so all window math uses one clock.
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


@dataclass(frozen=True)
class TransactionEvent:
    """Validated canonical banking transaction event."""

    transaction_id: str
    account_id: str
    transaction_type: TransactionType
    amount: float
    currency: str
    channel: Channel
    country: str
    event_timestamp: str
    merchant_id: str | None = None
    merchant_category: str | None = None
    counterparty_account_id: str | None = None
    device_id: str | None = None
    ip_address: str | None = None
    schema_version: str = "1.0"

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        """Validate required fields, numeric bounds, enums, and timestamp formatting."""
        # Reject blank IDs and zero/negative amounts so bad inputs go to the DLQ.
        if not self.transaction_id or not self.transaction_id.strip():
            raise ValueError("transaction_id must be non-empty")
        if not self.account_id or not self.account_id.strip():
            raise ValueError("account_id must be non-empty")
        if self.amount <= 0:
            raise ValueError(f"amount must be positive, got {self.amount}")
        if self.currency.upper() not in SUPPORTED_CURRENCIES:
            raise ValueError(f"unsupported currency '{self.currency}'")
        if len(self.country.strip()) != 2 or not self.country.strip().isalpha():
            raise ValueError(f"country must be a 2-letter ISO code, got '{self.country}'")
        # Money transfers and wires must name who receives the money.
        if self.transaction_type in {TransactionType.TRANSFER, TransactionType.WIRE}:
            if not self.counterparty_account_id or not self.counterparty_account_id.strip():
                raise ValueError(
                    f"counterparty_account_id is required for {self.transaction_type.value}"
                )
        # Ensure the event time is a valid date/time string.
        parse_iso_timestamp(self.event_timestamp)

    def to_dict(self) -> dict[str, Any]:
        """Serialize event to a JSON-compatible dictionary."""
        payload = asdict(self)
        payload["transaction_type"] = self.transaction_type.value
        payload["channel"] = self.channel.value
        payload["currency"] = self.currency.upper()
        payload["country"] = self.country.upper()
        return payload

    def to_json(self) -> str:
        """Serialize event to a JSON string."""
        return json.dumps(self.to_dict(), separators=(",", ":"))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TransactionEvent:
        """Construct and validate a TransactionEvent from a raw dictionary."""
        # Check that all mandatory fields exist before converting types.
        required = {
            "transaction_id",
            "account_id",
            "transaction_type",
            "amount",
            "currency",
            "channel",
            "country",
            "event_timestamp",
        }
        missing = sorted(field for field in required if field not in data or data[field] is None)
        if missing:
            raise ValueError(f"Missing required fields: {', '.join(missing)}")

        # Uppercase text codes so 'usd' and 'USD' behave identically.
        return cls(
            transaction_id=str(data["transaction_id"]),
            account_id=str(data["account_id"]),
            transaction_type=TransactionType(str(data["transaction_type"]).upper()),
            amount=float(data["amount"]),
            currency=str(data["currency"]).upper(),
            channel=Channel(str(data["channel"]).upper()),
            country=str(data["country"]).upper(),
            event_timestamp=str(data["event_timestamp"]),
            merchant_id=data.get("merchant_id"),
            merchant_category=data.get("merchant_category"),
            counterparty_account_id=data.get("counterparty_account_id"),
            device_id=data.get("device_id"),
            ip_address=data.get("ip_address"),
            schema_version=str(data.get("schema_version", "1.0")),
        )

    @classmethod
    def from_json(cls, raw_json: str) -> TransactionEvent:
        """Parse and validate a TransactionEvent from raw JSON text."""
        parsed = json.loads(raw_json)
        if not isinstance(parsed, dict):
            raise ValueError("Transaction payload must be a JSON object")
        return cls.from_dict(parsed)


@dataclass(frozen=True)
class FraudAlert:
    """Structured real-time fraud alert emitted to Kafka, S3, and DynamoDB."""

    alert_id: str
    account_id: str
    rule_code: str
    severity: AlertSeverity
    risk_score: int
    reason: str
    amount_usd: float
    detected_at: str
    transaction_id: str | None = None
    window_start: str | None = None
    window_end: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert alert to a JSON/DynamoDB-ready dictionary."""
        payload = asdict(self)
        payload["severity"] = self.severity.value
        return payload

    def to_json(self) -> str:
        """Serialize alert as compact JSON."""
        return json.dumps(self.to_dict(), separators=(",", ":"))
