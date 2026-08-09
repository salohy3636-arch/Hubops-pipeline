"""
payment_shipping_reconciliation.py
------------------------------------
Step 3b (real-time): joins Tabby payment state with Aramex shipment state,
per order, and flags the three mismatch patterns that actually cost a
BNPL-driven quick-commerce operator money:

1. CAPTURED_NOT_SHIPPED
   Payment is closed (captured) but Aramex shows no pickup/movement within
   `settings.sla_breach_minutes` worth of hours — fulfillment is stuck while
   cash has already moved. Ties up working capital and risks a Tabby dispute.

2. DELIVERED_NOT_CAPTURED
   Aramex confirms delivery (SH005 / SH006) but the Tabby payment is still
   only `authorized`, never `closed`. Authorization holds expire — if this
   isn't captured before the hold lapses, the merchant loses the sale
   entirely despite having already shipped and delivered the goods.

3. RETURNED_NOT_REFUNDED
   Aramex shows Returned to Shipper (SH069) but the Tabby payment shows no
   refund. Customer was charged (or installments are still being billed)
   for goods that never reached them — a direct customer-trust and
   chargeback risk.

Every order without a matching Aramex tracking record at all is flagged
separately (NO_TRACKING_FOUND) — usually a broken waybill mapping between
the OMS and Aramex, which is its own operational bug worth surfacing.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Dict, List

from src.schemas import (
    PaymentShippingMismatchType,
    PaymentShippingReconciliation,
    ShipmentTrackingRecord,
    TabbyPayment,
    TabbyPaymentStatus,
)

logger = logging.getLogger("hubops.payment_shipping_reconciliation")

# Hours after capture within which we expect to see SOME Aramex movement
# (pickup or later) before flagging a fulfillment stall.
_CAPTURE_TO_PICKUP_GRACE_HOURS = 4.0


def reconcile_payments_with_shipments(
    payments: List[TabbyPayment],
    tracking_by_order: Dict[str, ShipmentTrackingRecord],
) -> List[PaymentShippingReconciliation]:
    """
    `tracking_by_order` must already be keyed by order_id (the caller joins
    Aramex's waybill-keyed response through the order<->waybill map before
    calling this function — see pipeline.py).
    """
    results: List[PaymentShippingReconciliation] = []
    now = datetime.now(timezone.utc)

    for payment in payments:
        order_id = payment.order_id
        tracking = tracking_by_order.get(order_id)
        hours_since_payment = round((now - payment.created_at).total_seconds() / 3600, 2)

        if tracking is None or not tracking.updates:
            results.append(
                PaymentShippingReconciliation(
                    order_id=order_id,
                    payment_status=payment.status,
                    shipment_status=None,
                    payment_amount=payment.amount_float,
                    currency=payment.currency,
                    mismatch_flagged=payment.status == TabbyPaymentStatus.CLOSED,
                    mismatch_type=PaymentShippingMismatchType.NO_TRACKING_FOUND
                    if payment.status == TabbyPaymentStatus.CLOSED
                    else None,
                    hours_since_payment=hours_since_payment,
                )
            )
            continue

        latest = tracking.latest_update
        shipment_status_label = latest.update_description if latest else None

        mismatch_type = None
        mismatch_flagged = False

        if (
            payment.is_captured
            and not tracking.is_delivered
            and not tracking.is_returned
            and len(tracking.updates) <= 1  # only "record created" / no real movement yet
            and hours_since_payment > _CAPTURE_TO_PICKUP_GRACE_HOURS
        ):
            mismatch_type = PaymentShippingMismatchType.CAPTURED_NOT_SHIPPED
            mismatch_flagged = True

        elif tracking.is_delivered and not payment.is_captured:
            mismatch_type = PaymentShippingMismatchType.DELIVERED_NOT_CAPTURED
            mismatch_flagged = True

        elif tracking.is_returned and payment.is_captured and not payment.is_refunded:
            mismatch_type = PaymentShippingMismatchType.RETURNED_NOT_REFUNDED
            mismatch_flagged = True

        results.append(
            PaymentShippingReconciliation(
                order_id=order_id,
                payment_status=payment.status,
                shipment_status=shipment_status_label,
                payment_amount=payment.amount_float,
                currency=payment.currency,
                mismatch_flagged=mismatch_flagged,
                mismatch_type=mismatch_type,
                hours_since_payment=hours_since_payment,
            )
        )

    flagged = sum(r.mismatch_flagged for r in results)
    logger.info(
        "Reconciled %d payment/shipment pairs; %d mismatches flagged (%s)",
        len(results), flagged,
        {t.value: sum(r.mismatch_type == t for r in results) for t in PaymentShippingMismatchType},
    )
    return results


def build_tracking_by_order(
    order_waybill_map: Dict[str, str],
    tracking_by_waybill: Dict[str, ShipmentTrackingRecord],
) -> Dict[str, ShipmentTrackingRecord]:
    """Re-key Aramex's waybill-indexed tracking results by our order_id."""
    result: Dict[str, ShipmentTrackingRecord] = {}
    for order_id, waybill in order_waybill_map.items():
        record = tracking_by_waybill.get(waybill)
        if record is not None:
            record.order_id = order_id
            result[order_id] = record
    return result
