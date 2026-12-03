"""Kafka producer generating realistic banking transactions and controlled fraud scenarios."""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from banking_core.models import Channel, TransactionEvent, TransactionType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("banking-producer")

NORMAL_ACCOUNTS = [f"ACC-{i}" for i in range(1001, 1031)]
MERCHANTS = [
    ("MRC-GROCERY-01", "GROCERY"),
    ("MRC-AIRLINE-04", "TRAVEL"),
    ("MRC-CLOUD-09", "SOFTWARE"),
    ("MRC-PHARM-02", "HEALTHCARE"),
    ("MRC-DINING-07", "RESTAURANT"),
    ("MRC-RETAIL-11", "RETAIL"),
]
CURRENCIES = ["USD", "USD", "USD", "EUR", "GBP", "CAD", "INR"]
NORMAL_COUNTRIES = ["US", "US", "US", "GB", "CA", "DE", "SG", "IN"]


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def build_normal_transaction(rng: random.Random) -> TransactionEvent:
    """Create a realistic everyday banking transaction."""
    tx_type = rng.choice(
        [
            TransactionType.CARD_PAYMENT,
            TransactionType.CARD_PAYMENT,
            TransactionType.DEPOSIT,
            TransactionType.WITHDRAWAL,
            TransactionType.TRANSFER,
        ]
    )
    account_id = rng.choice(NORMAL_ACCOUNTS)
    merchant_id, merchant_cat = rng.choice(MERCHANTS)
    # Match realistic channels to each transaction type (e.g., withdrawals happen at ATMs).
    channel = {
        TransactionType.CARD_PAYMENT: rng.choice([Channel.POS, Channel.WEB]),
        TransactionType.DEPOSIT: rng.choice([Channel.ACH, Channel.MOBILE, Channel.ATM]),
        TransactionType.WITHDRAWAL: Channel.ATM,
        TransactionType.TRANSFER: rng.choice([Channel.MOBILE, Channel.WEB]),
        TransactionType.WIRE: Channel.WEB,
    }[tx_type]

    # Transfers and wires need another account to send money to.
    counterparty = (
        rng.choice([acc for acc in NORMAL_ACCOUNTS if acc != account_id])
        if tx_type in {TransactionType.TRANSFER, TransactionType.WIRE}
        else None
    )

    return TransactionEvent(
        transaction_id=f"TX-{uuid.uuid4().hex[:12].upper()}",
        account_id=account_id,
        transaction_type=tx_type,
        amount=round(rng.uniform(12.0, 1450.0), 2),
        currency=rng.choice(CURRENCIES),
        channel=channel,
        country=rng.choice(NORMAL_COUNTRIES),
        event_timestamp=_now_iso(),
        merchant_id=merchant_id if tx_type == TransactionType.CARD_PAYMENT else None,
        merchant_category=merchant_cat if tx_type == TransactionType.CARD_PAYMENT else None,
        counterparty_account_id=counterparty,
        device_id=f"DEV-{rng.randint(100, 999)}",
        ip_address=f"198.51.100.{rng.randint(1, 254)}",
    )


def build_fraud_scenarios(rng: random.Random) -> list[str]:
    """Generate a batch of raw JSON payloads covering major banking fraud scenarios."""
    payloads: list[str] = []

    # 1. Velocity burst: 6 rapid card payments on ACC-9001
    for idx in range(6):
        event = TransactionEvent(
            transaction_id=f"TX-VEL-{uuid.uuid4().hex[:8].upper()}",
            account_id="ACC-9001",
            transaction_type=TransactionType.CARD_PAYMENT,
            amount=round(rng.uniform(180.0, 620.0), 2),
            currency="USD",
            channel=Channel.WEB,
            country="US",
            event_timestamp=_now_iso(),
            merchant_id=f"MRC-ELEC-{idx}",
            merchant_category="ELECTRONICS",
            device_id="DEV-9001",
        )
        payloads.append(event.to_json())

    # 2. Structuring / smurfing: multiple deposits just below $10k summing > $15k
    for amount in (4800.0, 5200.0, 6100.0):
        event = TransactionEvent(
            transaction_id=f"TX-STR-{uuid.uuid4().hex[:8].upper()}",
            account_id="ACC-9002",
            transaction_type=TransactionType.DEPOSIT,
            amount=amount,
            currency="USD",
            channel=Channel.ATM,
            country="US",
            event_timestamp=_now_iso(),
            device_id="ATM-441",
        )
        payloads.append(event.to_json())

    # 3. Impossible travel: rapid cross-border transactions on ACC-9003
    for country in ("US", "DE", "JP"):
        event = TransactionEvent(
            transaction_id=f"TX-GEO-{uuid.uuid4().hex[:8].upper()}",
            account_id="ACC-9003",
            transaction_type=TransactionType.CARD_PAYMENT,
            amount=840.0,
            currency="USD",
            channel=Channel.POS,
            country=country,
            event_timestamp=_now_iso(),
            merchant_id="MRC-LUX-01",
            merchant_category="LUXURY_GOODS",
            device_id=f"POS-{country}-01",
        )
        payloads.append(event.to_json())

    # 4. High-value international digital wire on ACC-9004
    high_value_wire = TransactionEvent(
        transaction_id=f"TX-WIRE-{uuid.uuid4().hex[:8].upper()}",
        account_id="ACC-9004",
        transaction_type=TransactionType.WIRE,
        amount=54000.0,
        currency="USD",
        channel=Channel.WEB,
        country="GB",
        event_timestamp=_now_iso(),
        counterparty_account_id="EXT-OFFSHORE-778",
        device_id="DEV-NEW-88",
    )
    payloads.append(high_value_wire.to_json())

    return payloads


def build_invalid_dlq_payload() -> str:
    """Create a schema-invalid payload to verify DLQ routing."""
    return json.dumps(
        {
            "transaction_id": f"TX-BAD-{uuid.uuid4().hex[:6].upper()}",
            "account_id": "ACC-BAD-1",
            "transaction_type": "CARD_PAYMENT",
            "amount": -250.0,
            "currency": "XYZ",
            "channel": "WEB",
            "country": "USA",
            "event_timestamp": "not-a-timestamp",
        }
    )


def _create_kafka_producer(bootstrap_servers: str, security_protocol: str) -> Any:
    from kafka import KafkaProducer

    # Wait for all Kafka replicas ('acks=all') and retry temporary network blips.
    kwargs: dict[str, Any] = {
        "bootstrap_servers": [s.strip() for s in bootstrap_servers.split(",") if s.strip()],
        "key_serializer": lambda k: k.encode("utf-8") if k else None,
        "value_serializer": lambda v: v.encode("utf-8"),
        "acks": "all",
        "retries": 5,
    }
    if security_protocol.upper() == "SSL":
        kwargs["security_protocol"] = "SSL"
    return KafkaProducer(**kwargs)


def _extract_partition_key(raw_payload: str) -> str:
    # Use account_id as the Kafka key so all transactions for one user stay in order.
    try:
        parsed = json.loads(raw_payload)
        return str(parsed.get("account_id", "UNKNOWN"))
    except json.JSONDecodeError:
        return "MALFORMED"


def run_producer(
    bootstrap_servers: str,
    topic: str,
    count: int,
    rate_per_sec: float,
    include_fraud: bool,
    include_dlq: bool,
    dry_run: bool,
    seed: int | None,
    security_protocol: str,
) -> int:
    """Produce banking events either to Kafka or stdout (--dry-run)."""
    rng = random.Random(seed)
    producer = None if dry_run else _create_kafka_producer(bootstrap_servers, security_protocol)
    sleep_seconds = 1.0 / rate_per_sec if rate_per_sec > 0 else 0.0
    sent = 0

    try:
        for i in range(count):
            raw_payload = build_normal_transaction(rng).to_json()
            key = _extract_partition_key(raw_payload)
            if dry_run:
                print(raw_payload)
            else:
                producer.send(topic, key=key, value=raw_payload)
            sent += 1

            # Inject a full set of fraud test scenarios every 15 normal transactions.
            if include_fraud and (i + 1) % 15 == 0:
                for fraud_payload in build_fraud_scenarios(rng):
                    fraud_key = _extract_partition_key(fraud_payload)
                    if dry_run:
                        print(fraud_payload)
                    else:
                        producer.send(topic, key=fraud_key, value=fraud_payload)
                    sent += 1

            # Inject an invalid record every 25 transactions to test DLQ routing.
            if include_dlq and (i + 1) % 25 == 0:
                dlq_payload = build_invalid_dlq_payload()
                if dry_run:
                    print(dlq_payload)
                else:
                    producer.send(topic, key="ACC-BAD-1", value=dlq_payload)
                sent += 1

            if sleep_seconds > 0 and not dry_run:
                time.sleep(sleep_seconds)

        if producer is not None:
            producer.flush()
    finally:
        if producer is not None:
            producer.close()

    destination = "stdout (dry-run)" if dry_run else topic
    logger.info("Produced %d transaction events to %s", sent, destination)
    return sent


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Real-time banking transaction Kafka producer")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_RAW_TOPIC", "banking.transactions.raw"),
    )
    parser.add_argument(
        "--security-protocol",
        default=os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    )
    parser.add_argument(
        "--count",
        type=int,
        default=50,
        help="Base normal transactions to generate",
    )
    parser.add_argument("--rate", type=float, default=5.0, help="Events per second")
    parser.add_argument("--include-fraud", action="store_true", default=True)
    parser.add_argument("--no-fraud", dest="include_fraud", action="store_false")
    parser.add_argument("--include-dlq", action="store_true", default=False)
    parser.add_argument("--dry-run", action="store_true", default=False)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_producer(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        count=args.count,
        rate_per_sec=args.rate,
        include_fraud=args.include_fraud,
        include_dlq=args.include_dlq,
        dry_run=args.dry_run,
        seed=args.seed,
        security_protocol=args.security_protocol,
    )


if __name__ == "__main__":
    main()
