"""
financial_reconciliation.py
----------------------------
Step 3b: Fintech validation logic.

Reconciles what the gateway (Tabby/Tamara BNPL, or a COD cash-collection
report) actually settled against what SHOULD have been settled given the
order amount and the *contracted* fee schedule. This is the core of the
"Cash-on-Delivery / BNPL settlement reconciliation gap" bottleneck: hub
riders under/over-collect COD cash, and BNPL gateways occasionally apply
the wrong merchant fee tier — both silently erode margin at scale.

Currency conversion uses a live FX API (exchangerate.host style, same
family of providers `forex-python` wraps) via `requests`, with a cached
fallback rate to keep the pipeline resilient if the FX API is down.
"""

from __future__ import annotations

import logging
from functools import lru_cache
from typing import Dict, List

import requests

from src.config import settings
from src.schemas import (
    Currency,
    EnrichedOrder,
    PaymentMethod,
    RawSettlementRecord,
    ReconciliationResult,
)

logger = logging.getLogger("hubops.financial_reconciliation")

# Contracted fee schedule (merchant agreement) — the "should be" baseline
# we reconcile actual settlements against.
_CONTRACTED_FEE_PCT: Dict[PaymentMethod, float] = {
    PaymentMethod.TABBY: 0.029,
    PaymentMethod.TAMARA: 0.032,
    PaymentMethod.CARD: 0.021,
    PaymentMethod.COD: 0.0,  # no gateway fee, but subject to cash-variance checks instead
}

_FALLBACK_FX_TO_SAR = {"SAR": 1.0, "AED": 1.0212}  # used only if the live FX API call fails


@lru_cache(maxsize=8)
def _get_fx_rate_to_sar(currency: str) -> float:
    """
    Fetch a live FX rate to SAR. Cached per process run to avoid hammering the
    FX API for every row. Falls back to a static rate on any failure so the
    pipeline never blocks on a third-party FX outage.
    """
    if currency == "SAR":
        return 1.0
    try:
        resp = requests.get(
            f"{settings.fx_api_base_url}/latest",
            params={"base": currency, "symbols": "SAR"},
            timeout=8,
        )
        resp.raise_for_status()
        rate = resp.json()["rates"]["SAR"]
        logger.info("Live FX rate %s->SAR = %.4f", currency, rate)
        return float(rate)
    except (requests.RequestException, KeyError, ValueError) as exc:
        fallback = _FALLBACK_FX_TO_SAR.get(currency, 1.0)
        logger.warning("FX API failed for %s (%s); using fallback rate %.4f", currency, exc, fallback)
        return fallback


def convert_to_sar(amount: float, currency: Currency) -> float:
    rate = _get_fx_rate_to_sar(currency.value)
    return round(amount * rate, 2)


def reconcile_settlements(
    orders: List[EnrichedOrder], settlements: List[RawSettlementRecord]
) -> List[ReconciliationResult]:
    """
    Match each order to its settlement record and flag variances beyond
    `settings.cod_variance_threshold_sar`. For BNPL orders this catches fee
    misconfiguration; for COD orders it would catch cash-collection shortfall
    once matched against the rider's end-of-shift cash report (settlement
    record with payment_method == COD represents that cash report here).
    """
    order_by_id = {o.order_id: o for o in orders}
    results: List[ReconciliationResult] = []

    for settlement in settlements:
        order = order_by_id.get(settlement.order_id)
        if order is None:
            logger.warning("Settlement for unknown order_id=%s — skipping (orphan settlement)", settlement.order_id)
            continue

        contracted_fee = _CONTRACTED_FEE_PCT.get(settlement.payment_method, 0.0)
        expected_settlement = round(order.amount_sar_equivalent * (1 - contracted_fee), 2)

        actual_in_sar = convert_to_sar(settlement.settled_amount, settlement.settlement_currency)
        variance = round(actual_in_sar - expected_settlement, 2)

        results.append(
            ReconciliationResult(
                order_id=order.order_id,
                payment_method=settlement.payment_method,
                expected_settlement=expected_settlement,
                actual_settlement=actual_in_sar,
                variance=variance,
                variance_flagged=abs(variance) > settings.cod_variance_threshold_sar,
                fee_pct_applied=settlement.gateway_fee_pct,
            )
        )

    flagged = sum(r.variance_flagged for r in results)
    logger.info("Reconciled %d settlements; %d flagged beyond SAR %.2f threshold",
                len(results), flagged, settings.cod_variance_threshold_sar)
    return results
