"""
alerting.py
-----------
Step 5b: Automated alerting & orchestration hooks.

Fires dynamic, severity-aware alerts to a Slack channel via `slack_sdk`
(preferred, supports rich block formatting) with automatic fallback to a
plain incoming webhook (via `requests`) if the bot token isn't configured
or the Slack API call fails. Every alert is built from a validated
`PipelineAlert` object so we never post malformed messages.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import List

import requests
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

from src.config import settings
from src.schemas import (
    AnomalyEnrichment,
    AnomalySeverity,
    City,
    EnrichedOrder,
    HubDemandSnapshot,
    PaymentShippingReconciliation,
    PipelineAlert,
)

logger = logging.getLogger("hubops.alerting")

_SEVERITY_EMOJI = {
    AnomalySeverity.LOW: "🟡",
    AnomalySeverity.MEDIUM: "🟠",
    AnomalySeverity.HIGH: "🔴",
    AnomalySeverity.CRITICAL: "🚨",
}

_slack_client = WebClient(token=settings.slack_bot_token) if settings.slack_bot_token else None


def build_payment_shipping_alerts(
    mismatches: List[PaymentShippingReconciliation],
    enrichments: List[AnomalyEnrichment],
) -> List[PipelineAlert]:
    """Alerts for real-time Tabby-payment <-> Aramex-shipment mismatches."""
    enrichment_by_order = {e.order_id: e for e in enrichments}
    alerts: List[PipelineAlert] = []

    for result in mismatches:
        if not result.mismatch_flagged:
            continue
        e = enrichment_by_order.get(result.order_id)
        alerts.append(
            PipelineAlert(
                order_id=result.order_id,
                hub_city=City.RIYADH,  # order->city join lives on the OMS side; see README note
                alert_type=f"payment_shipping_{result.mismatch_type.value if result.mismatch_type else 'mismatch'}",
                severity=e.severity if e else AnomalySeverity.HIGH,
                message=(
                    f"Payment/shipping mismatch ({result.mismatch_type.value if result.mismatch_type else 'unknown'}): "
                    f"order {result.order_id} — Tabby status '{result.payment_status.value}', "
                    f"Aramex status '{result.shipment_status or 'no tracking'}', "
                    f"{result.payment_amount} {result.currency.value}, "
                    f"{result.hours_since_payment}h since payment."
                ),
                recommended_action=e.recommended_action if e else "Escalate to ops/finance for manual reconciliation.",
                generated_at=datetime.utcnow(),
            )
        )
    return alerts


def build_alerts(
    breached_orders: List[EnrichedOrder],
    stockout_snapshots: List[HubDemandSnapshot],
    enrichments: List[AnomalyEnrichment],
) -> List[PipelineAlert]:
    """Combine transformation-stage flags with AI enrichments into final alert payloads."""
    enrichment_by_order = {e.order_id: e for e in enrichments}
    alerts: List[PipelineAlert] = []

    for order in breached_orders:
        e = enrichment_by_order.get(order.order_id)
        alerts.append(
            PipelineAlert(
                order_id=order.order_id,
                hub_city=order.hub_city,
                alert_type="sla_breach",
                severity=e.severity if e else AnomalySeverity.MEDIUM,
                message=(
                    f"SLA breach: order {order.order_id} at hub {order.hub_id} is "
                    f"{order.sla_breach_minutes_over} min over promised delivery time."
                ),
                recommended_action=e.recommended_action if e else "Review dispatch queue for this hub.",
                generated_at=datetime.utcnow(),
            )
        )

    for snapshot in stockout_snapshots:
        if not snapshot.stockout_risk:
            continue
        synthetic_id = f"{snapshot.hub_id}-{snapshot.sku_category}-stockout"
        e = enrichment_by_order.get(synthetic_id)
        alerts.append(
            PipelineAlert(
                order_id=synthetic_id,
                hub_city=snapshot.hub_city,
                alert_type="stockout_risk",
                severity=e.severity if e else AnomalySeverity.HIGH,
                message=(
                    f"Stockout risk: hub {snapshot.hub_id} ({snapshot.sku_category}) at "
                    f"{snapshot.demand_capacity_ratio:.0%} of hourly capacity."
                ),
                recommended_action=e.recommended_action if e else "Trigger emergency replenishment run.",
                generated_at=datetime.utcnow(),
            )
        )

    return alerts


def send_alerts(alerts: List[PipelineAlert]) -> None:
    """Send each alert to Slack, falling back to a webhook, logging failures without crashing."""
    for alert in alerts:
        text = (
            f"{_SEVERITY_EMOJI.get(alert.severity, '⚪')} *{alert.alert_type.upper()}* "
            f"[{alert.hub_city.value}] — {alert.message}\n"
            f"*Recommended action:* {alert.recommended_action}\n"
            f"_Order: {alert.order_id} | Severity: {alert.severity.value}_"
        )
        sent = _send_via_slack_sdk(text)
        if not sent:
            _send_via_webhook(text)

    logger.info("Dispatched %d alerts", len(alerts))


def _send_via_slack_sdk(text: str) -> bool:
    if not (_slack_client and settings.slack_channel_id):
        return False
    try:
        _slack_client.chat_postMessage(channel=settings.slack_channel_id, text=text, mrkdwn=True)
        return True
    except SlackApiError as exc:
        logger.warning("Slack SDK post failed (%s); attempting webhook fallback", exc.response.get("error"))
        return False


def _send_via_webhook(text: str) -> None:
    if not settings.slack_webhook_url:
        logger.error("No Slack webhook configured — alert dropped: %s", text)
        return
    try:
        resp = requests.post(settings.slack_webhook_url, json={"text": text}, timeout=8)
        resp.raise_for_status()
    except requests.RequestException as exc:
        logger.error("Webhook alert delivery failed: %s | Alert text: %s", exc, text)

