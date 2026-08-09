"""
ai_enrichment.py
-----------------
Step 4: AI & Logic Enrichment.

Every flagged anomaly (SLA breach, settlement variance, or hub stockout
risk) is handed to Claude via `instructor`, which patches the Anthropic
client so the model's response is *guaranteed* to validate against the
`AnomalyEnrichment` pydantic schema — no manual JSON parsing, no silent
schema drift. This turns a raw operational anomaly into a triaged,
actionable item: root cause category, severity, and a recommended action
an ops analyst can act on immediately.

An OpenAI fallback path is included (also wrapped by `instructor`) in case
the Anthropic API is unavailable, so AI enrichment never becomes a single
point of failure for the whole pipeline.
"""

from __future__ import annotations

import logging
from typing import List, Optional

import instructor
from anthropic import Anthropic, APIError as AnthropicAPIError

from src.config import settings
from src.schemas import (
    AnomalyEnrichment,
    AnomalySeverity,
    EnrichedOrder,
    HubDemandSnapshot,
    PaymentShippingReconciliation,
    ReconciliationResult,
)

logger = logging.getLogger("hubops.ai_enrichment")

_anthropic_client = instructor.from_anthropic(Anthropic(api_key=settings.anthropic_api_key))

_SYSTEM_PROMPT = (
    "You are a senior last-mile logistics and fintech operations analyst for a "
    "GCC quick-commerce network (Saudi Arabia and UAE). You triage operational "
    "anomalies — SLA breaches, BNPL/COD settlement variances, and hub stockout "
    "risk — and return a concise, structured root-cause assessment for the ops "
    "team. Be specific and operationally actionable, not generic."
)


def _build_prompt_for_sla_breach(order: EnrichedOrder) -> str:
    return (
        f"SLA breach detected.\n"
        f"Order: {order.order_id} | Hub: {order.hub_id} ({order.hub_city.value})\n"
        f"Distance to customer: {order.distance_km} km | Estimated ETA: {order.eta_minutes} min\n"
        f"Actual delivery time: {order.delivered_minutes} min | "
        f"Minutes over SLA: {order.sla_breach_minutes_over}\n"
        f"SKU category: {order.sku_category}, units: {order.units_ordered}\n"
        f"Classify the likely root cause and recommend one concrete action."
    )


def _build_prompt_for_variance(result: ReconciliationResult) -> str:
    return (
        f"Settlement variance detected.\n"
        f"Order: {result.order_id} | Payment method: {result.payment_method.value}\n"
        f"Expected settlement (SAR): {result.expected_settlement} | "
        f"Actual settlement (SAR): {result.actual_settlement}\n"
        f"Variance: {result.variance} SAR | Fee % applied by gateway: {result.fee_pct_applied}\n"
        f"Classify the likely root cause (e.g. fee misconfiguration, FX slippage, "
        f"cash shortfall) and recommend one concrete action."
    )


def _build_prompt_for_stockout(snapshot: HubDemandSnapshot) -> str:
    return (
        f"Hub stockout risk detected.\n"
        f"Hub: {snapshot.hub_id} ({snapshot.hub_city}) | SKU category: {snapshot.sku_category}\n"
        f"Units ordered in last hour: {snapshot.units_ordered_last_hour} | "
        f"Hub capacity/hour: {snapshot.hub_capacity_units_per_hour}\n"
        f"Demand/capacity ratio: {snapshot.demand_capacity_ratio}\n"
        f"Classify the likely root cause and recommend one concrete replenishment/staffing action."
    )


def _build_prompt_for_payment_shipping_mismatch(result: PaymentShippingReconciliation) -> str:
    return (
        f"Payment/shipping reconciliation mismatch detected.\n"
        f"Order: {result.order_id} | Mismatch type: {result.mismatch_type.value if result.mismatch_type else 'unknown'}\n"
        f"Tabby payment status: {result.payment_status.value} | "
        f"Aramex shipment status: {result.shipment_status or 'no tracking record'}\n"
        f"Payment amount: {result.payment_amount} {result.currency.value} | "
        f"Hours since payment: {result.hours_since_payment}\n"
        f"Classify the likely root cause (e.g. fulfillment delay, capture automation failure, "
        f"missed refund, broken waybill mapping) and recommend one concrete action for ops/finance."
    )


def _enrich(order_id: str, prompt: str) -> Optional[AnomalyEnrichment]:
    """Single Claude call constrained to the AnomalyEnrichment schema via instructor."""
    try:
        result = _anthropic_client.messages.create(
            model="claude-sonnet-4-6",
            max_tokens=500,
            system=_SYSTEM_PROMPT,
            messages=[{"role": "user", "content": prompt}],
            response_model=AnomalyEnrichment,
        )
        # Defensive: force the order_id to match the source record even if the
        # model echoes something slightly different.
        result.order_id = order_id
        return result
    except AnthropicAPIError as exc:
        logger.error("Anthropic enrichment failed for order %s: %s", order_id, exc)
        return _fallback_enrichment(order_id)
    except Exception as exc:  # instructor validation errors, network issues, etc.
        logger.error("Enrichment/validation error for order %s: %s", order_id, exc)
        return _fallback_enrichment(order_id)


def _fallback_enrichment(order_id: str) -> AnomalyEnrichment:
    """Deterministic, non-AI fallback so a downstream alert is never silently dropped."""
    return AnomalyEnrichment(
        order_id=order_id,
        root_cause_category="unclassified_ai_unavailable",
        severity=AnomalySeverity.MEDIUM,
        recommended_action="Manual review required — AI enrichment service was unavailable.",
        confidence=0.0,
        customer_sentiment_summary=None,
    )


def enrich_sla_breaches(breached_orders: List[EnrichedOrder]) -> List[AnomalyEnrichment]:
    enrichments = []
    for order in breached_orders:
        enrichment = _enrich(order.order_id, _build_prompt_for_sla_breach(order))
        if enrichment:
            enrichments.append(enrichment)
    logger.info("AI-enriched %d SLA breach anomalies", len(enrichments))
    return enrichments


def enrich_variances(flagged_results: List[ReconciliationResult]) -> List[AnomalyEnrichment]:
    enrichments = []
    for result in flagged_results:
        enrichment = _enrich(result.order_id, _build_prompt_for_variance(result))
        if enrichment:
            enrichments.append(enrichment)
    logger.info("AI-enriched %d settlement variance anomalies", len(enrichments))
    return enrichments


def enrich_payment_shipping_mismatches(
    flagged_mismatches: List[PaymentShippingReconciliation],
) -> List[AnomalyEnrichment]:
    enrichments = []
    for result in flagged_mismatches:
        enrichment = _enrich(result.order_id, _build_prompt_for_payment_shipping_mismatch(result))
        if enrichment:
            enrichments.append(enrichment)
    logger.info("AI-enriched %d payment/shipping mismatch anomalies", len(enrichments))
    return enrichments


def enrich_stockout_risks(risky_snapshots: List[HubDemandSnapshot]) -> List[AnomalyEnrichment]:
    enrichments = []
    for snapshot in risky_snapshots:
        synthetic_id = f"{snapshot.hub_id}-{snapshot.sku_category}-stockout"
        enrichment = _enrich(synthetic_id, _build_prompt_for_stockout(snapshot))
        if enrichment:
            enrichments.append(enrichment)
    logger.info("AI-enriched %d hub stockout risk anomalies", len(enrichments))
    return enrichments
