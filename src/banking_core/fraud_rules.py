"""Currency conversion and real-time fraud detection rules."""

from __future__ import annotations

from banking_core.models import (
    AlertSeverity,
    Channel,
    RiskStatus,
    TransactionEvent,
    TransactionType,
)

# Reference FX conversion rates to USD for real-time normalization.
# In production, load dynamic rates via broadcast reference table or cache.
FX_RATES_TO_USD: dict[str, float] = {
    "USD": 1.00,
    "EUR": 1.08,
    "GBP": 1.27,
    "CAD": 0.73,
    "AUD": 0.65,
    "SGD": 0.74,
    "INR": 0.012,
    "JPY": 0.0067,
}

ELEVATED_RISK_COUNTRIES: frozenset[str] = frozenset({"KP", "IR", "SY", "RU", "MM"})
STRUCTURING_LOWER_USD = 3000.0
STRUCTURING_UPPER_USD = 9999.99


def normalize_to_usd(amount: float, currency: str) -> float:
    """Convert an amount from an ISO-4217 currency into USD rounded to 2 decimals."""
    # Convert all currencies into USD so fraud limits apply fairly worldwide.
    code = currency.upper()
    if code not in FX_RATES_TO_USD:
        raise ValueError(f"No FX rate configured for currency '{currency}'")
    if amount < 0:
        raise ValueError(f"Amount cannot be negative: {amount}")
    return round(amount * FX_RATES_TO_USD[code], 2)


def evaluate_single_transaction(
    event: TransactionEvent,
    high_value_threshold_usd: float = 10000.0,
) -> tuple[int, list[str], list[str]]:
    """
    Score an individual transaction event for immediate risk signals.

    Returns (risk_score [0..100], triggered_rule_codes, human_readable_reasons).
    """
    amount_usd = normalize_to_usd(event.amount, event.currency)
    # Start every transaction with a small baseline risk score of 5.
    score = 5
    rules: list[str] = []
    reasons: list[str] = []

    # Rule 1: Flag large single transactions; $50k+ adds extra risk points.
    if amount_usd >= high_value_threshold_usd:
        rules.append("HIGH_VALUE_TRANSACTION")
        reasons.append(
            f"Transaction amount ${amount_usd:,.2f} USD meets/exceeds "
            f"${high_value_threshold_usd:,.2f} threshold"
        )
        score += 45 if amount_usd < 50000.0 else 65

    # Rule 2: Flag activity coming from high-risk countries.
    if event.country.upper() in ELEVATED_RISK_COUNTRIES:
        rules.append("ELEVATED_RISK_JURISDICTION")
        reasons.append(f"Transaction originated in elevated-risk country {event.country.upper()}")
        score += 40

    # Rule 3: Large online or mobile wires carry higher account-takeover risk.
    if (
        event.transaction_type == TransactionType.WIRE
        and amount_usd >= 5000.0
        and event.channel in {Channel.WEB, Channel.MOBILE}
    ):
        rules.append("HIGH_VALUE_DIGITAL_WIRE")
        reasons.append(
            f"Digital {event.channel.value} wire transfer of ${amount_usd:,.2f} USD"
        )
        score += 20

    # Rule 4: Watch amounts just under $10k (common pattern used to dodge bank reporting).
    if (
        event.transaction_type in {TransactionType.DEPOSIT, TransactionType.TRANSFER}
        and STRUCTURING_LOWER_USD <= amount_usd <= STRUCTURING_UPPER_USD
    ):
        rules.append("SUB_REPORTING_THRESHOLD_ACTIVITY")
        reasons.append(
            f"Amount ${amount_usd:,.2f} USD falls just below $10,000 reporting boundary"
        )
        score += 15

    # Cap total risk score at 100.
    return min(score, 100), rules, reasons


def severity_from_score(score: int) -> AlertSeverity:
    """Map numeric risk score [0..100] to AlertSeverity."""
    if score >= 85:
        return AlertSeverity.CRITICAL
    if score >= 60:
        return AlertSeverity.HIGH
    if score >= 35:
        return AlertSeverity.MEDIUM
    return AlertSeverity.LOW


def classify_account_risk(
    max_severity: AlertSeverity,
    alert_count_in_window: int,
) -> RiskStatus:
    """Determine resulting account risk posture from alert severity and alert volume."""
    # Freeze the account right away on a critical alert or 3+ alerts in one batch.
    if max_severity == AlertSeverity.CRITICAL or alert_count_in_window >= 3:
        return RiskStatus.FROZEN
    if max_severity in {AlertSeverity.HIGH, AlertSeverity.MEDIUM} or alert_count_in_window >= 1:
        return RiskStatus.REVIEW
    return RiskStatus.NORMAL
