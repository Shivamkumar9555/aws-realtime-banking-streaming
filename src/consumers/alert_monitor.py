"""CLI monitor consuming real-time fraud alerts from Apache Kafka."""

from __future__ import annotations

import argparse
import json
import logging
import os

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("fraud-alert-monitor")


def consume_alerts(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    from_beginning: bool,
    max_messages: int | None,
) -> int:
    """Subscribe to the Kafka alerts topic and display structured alerts."""
    from kafka import KafkaConsumer

    # Stop automatically after 15s of silence only when --max-messages is set.
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
        group_id=group_id,
        auto_offset_reset="earliest" if from_beginning else "latest",
        value_deserializer=lambda v: v.decode("utf-8"),
        consumer_timeout_ms=15000 if max_messages is not None else -1,
    )

    consumed = 0
    try:
        logger.info("Listening on Kafka topic '%s' (%s)...", topic, bootstrap_servers)
        for msg in consumer:
            # Format valid JSON alerts nicely; fall back to raw text if not JSON.
            try:
                payload = json.loads(msg.value)
                severity = payload.get("severity", "UNKNOWN")
                account = payload.get("account_id", "UNKNOWN")
                rule = payload.get("rule_code", "UNKNOWN")
                reason = payload.get("reason", "")
                amount = payload.get("amount_usd", 0.0)
                print(
                    f"[{severity}] account={account} rule={rule} "
                    f"amount_usd=${amount:,.2f} | {reason}"
                )
            except json.JSONDecodeError:
                print(f"[RAW] {msg.value}")

            consumed += 1
            if max_messages is not None and consumed >= max_messages:
                break
    finally:
        consumer.close()

    return consumed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Real-time banking fraud alert Kafka consumer")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_ALERTS_TOPIC", "banking.fraud.alerts"),
    )
    parser.add_argument("--group-id", default="banking-alert-monitor")
    parser.add_argument("--from-beginning", action="store_true", default=False)
    parser.add_argument("--max-messages", type=int, default=None)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    consume_alerts(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        from_beginning=args.from_beginning,
        max_messages=args.max_messages,
    )


if __name__ == "__main__":
    main()
