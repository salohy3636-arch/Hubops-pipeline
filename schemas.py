"""
schemas.py
----------
Pydantic data contracts used across the pipeline. These enforce type safety
at every hand-off point: raw ingestion -> transformation -> AI enrichment ->
storage/alerting. The AI-facing schemas (AnomalyEnrichment) are consumed
directly by `instructor` to force Claude's output into valid JSON matching
this exact shape.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import List, Optional

from pydantic import BaseModel, Field, field_validator


class City(str, Enum):
    RIYADH = "Riyadh"
    JEDDAH = "Jeddah"
    DUBAI = "Dubai"
    ABU_DHABI = "Abu Dhabi"


class PaymentMethod(str, Enum):
    COD = "cash_on_delivery"
    TABBY = "tabby_bnpl"
    TAMARA = "tamara_bnpl"
    CARD = "card"


class Currency(str, Enum):
    SAR = "SAR"
    AED = "AED"


class RawDeliveryOrder(BaseModel):
    """Order payload as received from the hub fulfillment API."""

    order_id: str
    hub_id: str
    hub_city: City
    hub_lat: float
    hub_lon: float
    customer_lat: float
    customer_lon: float
    order_placed_at: datetime          # naive local timestamp from source system
    promised_delivery_minutes: int
    actual_delivered_at: Optional[datetime] = None
    payment_method: PaymentMethod
    currency: Currency
    order_amount: float
    sku_category: str
    units_ordered: int

    @field_validator("order_amount")
    @classmethod
    def _amount_positive(cls, v: float) -> float:
        if v <= 0:
            raise ValueError("order_amount must be positive")
        return v


class RawSettlementRecord(BaseModel):
    """Settlement/reconciliation payload from the BNPL / COD gateway API."""

    order_id: str
    payment_method: PaymentMethod
    gross_amount: float
    gateway_fee_pct: float             # e.g. 0.029 for 2.9%
    settled_amount: float
    settlement_currency: Currency
    settlement_batch_id: str
    settled_at: datetime


class EnrichedOrder(BaseModel):
    """Order after spatial + financial transformation stages."""

    order_id: str
    hub_id: str
    hub_city: City
    distance_km: float
    eta_minutes: float
    delivered_minutes: Optional[float] = None
    sla_breached: bool
    sla_breach_minutes_over: float = 0.0
    local_timestamp: datetime          # tz-aware, AST or GST
    payment_method: PaymentMethod
    order_amount: float
    currency: Currency
    amount_sar_equivalent: float
    sku_category: str
    units_ordered: int


class ReconciliationResult(BaseModel):
    """Financial reconciliation outcome for a single order."""

    order_id: str
    payment_method: PaymentMethod
    expected_settlement: float
    actual_settlement: float
    variance: float
    variance_flagged: bool
    fee_pct_applied: float


class HubDemandSnapshot(BaseModel):
    """Aggregated per-hub demand used for stockout risk scoring."""

    hub_id: str
    hub_city: City
    sku_category: str
    units_ordered_last_hour: int
    hub_capacity_units_per_hour: int
    demand_capacity_ratio: float
    stockout_risk: bool


class TabbyPaymentStatus(str, Enum):
    """Mirrors Tabby's actual payment.status values from the Payments API."""

    CREATED = "created"
    AUTHORIZED = "authorized"
    CLOSED = "closed"          # captured (fully or finally)
    REJECTED = "rejected"
    EXPIRED = "expired"


class TabbyCapture(BaseModel):
    id: str
    amount: str
    created_at: datetime


class TabbyRefund(BaseModel):
    id: str
    amount: str
    created_at: datetime


class TabbyOrderRef(BaseModel):
    reference_id: str  # this is OUR order_id — the join key back to the hub order


class TabbyPayment(BaseModel):
    """
    Shape of a single payment object as returned by Tabby's
    `GET /api/v2/payments/{id}` and `GET /api/v2/payments` (list) endpoints.
    """

    id: str
    status: TabbyPaymentStatus
    amount: str                 # Tabby returns amount as a decimal string, e.g. "349.00"
    currency: Currency
    created_at: datetime
    order: TabbyOrderRef
    captures: List[TabbyCapture] = Field(default_factory=list)
    refunds: List[TabbyRefund] = Field(default_factory=list)

    @property
    def order_id(self) -> str:
        return self.order.reference_id

    @property
    def amount_float(self) -> float:
        return float(self.amount)

    @property
    def is_captured(self) -> bool:
        return self.status == TabbyPaymentStatus.CLOSED and len(self.captures) > 0

    @property
    def is_refunded(self) -> bool:
        return len(self.refunds) > 0


class AramexUpdateCode(str, Enum):
    """
    Common Aramex shipment tracking UpdateCode values. Exact codes/labels are
    account- and service-line-specific — confirm the authoritative set against
    your Aramex account portal before relying on them for automated decisions.
    """

    RECORD_CREATED = "SH014"
    PICKED_UP_FROM_SHIPPER = "SH012"
    IN_TRANSIT = "SH022"
    ON_HOLD = "SH008"
    DELIVERY_RESCHEDULED = "SH044"
    DELIVERED = "SH005"
    COLLECTED_BY_CONSIGNEE = "SH006"
    RETURNED_TO_SHIPPER = "SH069"


class AramexTrackingUpdate(BaseModel):
    """One entry in the `Value` array of an Aramex TrackShipments response."""

    waybill_number: str
    update_code: AramexUpdateCode
    update_description: str
    update_location: Optional[str] = None
    update_datetime: datetime
    comments: Optional[str] = None
    problem_code: Optional[str] = None


class ShipmentTrackingRecord(BaseModel):
    """Full tracking history for one shipment, joined back to our order_id."""

    order_id: str
    waybill_number: str
    updates: List[AramexTrackingUpdate] = Field(default_factory=list)

    @property
    def latest_update(self) -> Optional[AramexTrackingUpdate]:
        if not self.updates:
            return None
        return max(self.updates, key=lambda u: u.update_datetime)

    @property
    def is_delivered(self) -> bool:
        latest = self.latest_update
        return latest is not None and latest.update_code in (
            AramexUpdateCode.DELIVERED,
            AramexUpdateCode.COLLECTED_BY_CONSIGNEE,
        )

    @property
    def is_returned(self) -> bool:
        latest = self.latest_update
        return latest is not None and latest.update_code == AramexUpdateCode.RETURNED_TO_SHIPPER


class PaymentShippingMismatchType(str, Enum):
    CAPTURED_NOT_SHIPPED = "captured_not_shipped_timely"
    DELIVERED_NOT_CAPTURED = "delivered_but_payment_not_captured"
    RETURNED_NOT_REFUNDED = "returned_to_shipper_but_not_refunded"
    NO_TRACKING_FOUND = "no_tracking_record_found"


class PaymentShippingReconciliation(BaseModel):
    """Real-time reconciliation outcome between a Tabby payment and its Aramex shipment."""

    order_id: str
    payment_status: TabbyPaymentStatus
    shipment_status: Optional[str] = None   # latest Aramex UpdateDescription, if any
    payment_amount: float
    currency: Currency
    mismatch_flagged: bool
    mismatch_type: Optional[PaymentShippingMismatchType] = None
    hours_since_payment: float


class AnomalySeverity(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class AnomalyEnrichment(BaseModel):
    """
    Structured output CONTRACT enforced on Claude via `instructor`.
    The model must return exactly this shape — no free text, no extra keys.
    """

    order_id: str = Field(..., description="Order ID this enrichment applies to")
    root_cause_category: str = Field(
        ..., description="Short category label, e.g. 'traffic_delay', 'fee_misconfiguration', 'hub_understaffed'"
    )
    severity: AnomalySeverity
    recommended_action: str = Field(..., description="One concise, actionable recommendation for ops team")
    confidence: float = Field(..., ge=0.0, le=1.0)
    customer_sentiment_summary: Optional[str] = Field(
        default=None, description="One-sentence sentiment summary if complaint text was provided"
    )


class PipelineAlert(BaseModel):
    """Final structured alert payload sent to Slack/webhook."""

    order_id: str
    hub_city: City
    alert_type: str
    severity: AnomalySeverity
    message: str
    recommended_action: str
    generated_at: datetime
