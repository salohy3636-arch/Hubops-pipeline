"""
ingestion.py
------------
Step 1: Extraction layer — real API contracts.

Two independent systems are polled and joined on `order_id`:

1. Tabby Payments API (payment gateway)
   Base URL is region-specific (choose per merchant's operating country):
     - https://api.tabby.ai            (production)
   Auth: `Authorization: Bearer <secret_key>` (Tabby secret key, server-side only)
   Endpoints used:
     - GET /api/v2/payments                 (list, filterable by created_at/status)
     - GET /api/v2/payments/{id}             (single payment detail)
   A payment's `order.reference_id` field is where WE put our own order_id at
   checkout time — that's the join key back to the shipment side.

2. Aramex Shipment Tracking API (logistics)
   Endpoint: POST https://ws.aramex.net/ShippingAPI.V2/Tracking/Service_1_0.svc/json/TrackShipments
   (sandbox: https://ws.dev.aramex.net/ShippingAPI.V2/Tracking/Service_1_0.svc/json/TrackShipments)
   Auth is NOT a bearer token — Aramex authenticates every request via account
   credentials embedded in the request body (`ClientInfo`), not headers.
   Request body shape: {ClientInfo, Transaction, Shipments: [<waybill_numbers>]}
   Response: {HasErrors, Notifications, TrackingResults: [{Key: <waybill>, Value: [<updates>]}]}
   `UpdateDateTime` is returned as a .NET JSON date, e.g. "/Date(1712345678000+0300)/",
   which we parse explicitly — a classic gotcha when integrating this API.

We don't get a shipment's waybill number for free — it's assigned by Aramex at
shipment-creation time and stored against the order in our own order-management
system. `get_order_waybill_map()` represents that internal lookup (implemented
here as a DB/API call in production; simulated for a runnable demo).
"""

from __future__ import annotations

import logging
import random
import re
from datetime import datetime, timezone
from typing import Dict, List, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.config import settings
from src.schemas import (
    AramexTrackingUpdate,
    AramexUpdateCode,
    Currency,
    ShipmentTrackingRecord,
    TabbyCapture,
    TabbyOrderRef,
    TabbyPayment,
    TabbyPaymentStatus,
    TabbyRefund,
)

logger = logging.getLogger("hubops.ingestion")


def _requests_session_with_retries() -> requests.Session:
    session = requests.Session()
    retry_strategy = Retry(
        total=3,
        backoff_factor=0.75,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


# ---------------------------------------------------------------------------
# 1. Tabby Payments API
# ---------------------------------------------------------------------------

def fetch_tabby_payments(since_minutes: int = 60, limit: int = 100) -> List[TabbyPayment]:
    """
    GET /api/v2/payments — list recent payments for reconciliation.
    Tabby supports filtering by `created_at__gte` (ISO 8601, no time = 00:00:00).
    We additionally page via `limit`; production code should follow the
    response's pagination cursor if total results exceed one page.
    """
    session = _requests_session_with_retries()
    since_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d")  # Tabby date filter is date-granular

    try:
        resp = session.get(
            f"{settings.bnpl_api_base_url}/api/v2/payments",
            headers={"Authorization": f"Bearer {settings.tabby_secret_key}"},
            params={"created_at__gte": since_iso, "limit": limit},
            timeout=10,
        )
        resp.raise_for_status()
        body = resp.json()
        raw_payments = body if isinstance(body, list) else body.get("results", [])
        payments = [_parse_tabby_payment(p) for p in raw_payments]
        logger.info("Fetched %d Tabby payments", len(payments))
        return payments
    except (requests.RequestException, ValueError, KeyError) as exc:
        logger.warning("Live Tabby API unavailable (%s) — using simulated payload", exc)
        return _simulate_tabby_payments(n=20)


def fetch_tabby_payment_by_id(payment_id: str) -> Optional[TabbyPayment]:
    """GET /api/v2/payments/{id} — used when a webhook or event points at one payment."""
    session = _requests_session_with_retries()
    try:
        resp = session.get(
            f"{settings.bnpl_api_base_url}/api/v2/payments/{payment_id}",
            headers={"Authorization": f"Bearer {settings.tabby_secret_key}"},
            timeout=10,
        )
        resp.raise_for_status()
        return _parse_tabby_payment(resp.json())
    except (requests.RequestException, ValueError, KeyError) as exc:
        logger.error("Failed to fetch Tabby payment %s: %s", payment_id, exc)
        return None


def _parse_tabby_payment(raw: dict) -> TabbyPayment:
    return TabbyPayment(
        id=raw["id"],
        status=TabbyPaymentStatus(raw["status"]),
        amount=raw["amount"],
        currency=Currency(raw["currency"]),
        created_at=raw["created_at"],
        order=TabbyOrderRef(reference_id=raw["order"]["reference_id"]),
        captures=[TabbyCapture(**c) for c in raw.get("captures", [])],
        refunds=[TabbyRefund(**r) for r in raw.get("refunds", [])],
    )


# ---------------------------------------------------------------------------
# 2. Aramex Shipment Tracking API
# ---------------------------------------------------------------------------

_ARAMEX_DATE_RE = re.compile(r"/Date\((\d+)([+-]\d{4})?\)/")


def _parse_aramex_date(value: str) -> datetime:
    """
    Aramex returns dates in the legacy .NET JSON format: '/Date(1712345678000+0300)/'.
    Extract the millisecond epoch and convert to a UTC-aware datetime.
    """
    match = _ARAMEX_DATE_RE.match(value)
    if not match:
        # Fall back to ISO parsing in case a future API version switches formats
        return datetime.fromisoformat(value)
    epoch_ms = int(match.group(1))
    return datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc)


def _aramex_client_info() -> dict:
    """
    ClientInfo block required on every Aramex API call. Unlike Tabby, Aramex
    does not use bearer tokens — account credentials travel in the body.
    Values are sourced from dedicated Aramex settings (see config.py /
    .env.example) rather than reused from other integrations.
    """
    return {
        "UserName": settings.aramex_username,
        "Password": settings.aramex_password,
        "Version": "v1.0",
        "AccountNumber": settings.aramex_account_number,
        "AccountPin": settings.aramex_account_pin,
        "AccountEntity": settings.aramex_account_entity,
        "AccountCountryCode": settings.aramex_account_country_code,
    }


def fetch_aramex_tracking(waybill_numbers: List[str]) -> Dict[str, ShipmentTrackingRecord]:
    """
    POST TrackShipments — Aramex allows tracking multiple shipments in a single
    call, which is why this takes a batch of waybill numbers rather than one
    at a time. Returns a dict keyed by waybill_number; order_id is attached
    by the caller via the order<->waybill map.
    """
    if not waybill_numbers:
        return {}

    session = _requests_session_with_retries()
    payload = {
        "ClientInfo": _aramex_client_info(),
        "Transaction": {"Reference1": "hubops-pipeline"},
        "Shipments": waybill_numbers,
        "GetLastTrackingUpdateOnly": False,
    }

    try:
        resp = session.post(
            "https://ws.aramex.net/ShippingAPI.V2/Tracking/Service_1_0.svc/json/TrackShipments",
            json=payload,
            timeout=10,
        )
        resp.raise_for_status()
        body = resp.json()
        if body.get("HasErrors"):
            logger.warning("Aramex TrackShipments returned errors: %s", body.get("Notifications"))
        return _parse_aramex_response(body)
    except (requests.RequestException, ValueError, KeyError) as exc:
        logger.warning("Live Aramex API unavailable (%s) — using simulated payload", exc)
        return _simulate_aramex_tracking(waybill_numbers)


def _parse_aramex_response(body: dict) -> Dict[str, ShipmentTrackingRecord]:
    results: Dict[str, ShipmentTrackingRecord] = {}
    for entry in body.get("TrackingResults", []):
        waybill = entry["Key"]
        updates = [
            AramexTrackingUpdate(
                waybill_number=waybill,
                update_code=AramexUpdateCode(u["UpdateCode"]),
                update_description=u["UpdateDescription"],
                update_location=u.get("UpdateLocation"),
                update_datetime=_parse_aramex_date(u["UpdateDateTime"]),
                comments=u.get("Comments"),
                problem_code=u.get("ProblemCode") or None,
            )
            for u in entry.get("Value", [])
            if u.get("UpdateCode") in AramexUpdateCode._value2member_map_
        ]
        results[waybill] = ShipmentTrackingRecord(order_id="", waybill_number=waybill, updates=updates)
    return results


def get_order_waybill_map(order_ids: List[str]) -> Dict[str, str]:
    """
    Internal lookup: order_id -> Aramex waybill_number, as stored in our own
    order-management system at the moment the Aramex shipment was created
    (Aramex's CreateShipment response returns `Shipments.ProcessedShipment.ID`,
    which we persist against the order). Simulated here with a deterministic
    mapping so the pipeline is runnable without a live OMS connection.
    """
    return {oid: f"3110{abs(hash(oid)) % 10_000_000:07d}" for oid in order_ids}


# ---------------------------------------------------------------------------
# Simulation fallbacks (used only when live APIs are unreachable)
# ---------------------------------------------------------------------------

def _simulate_tabby_payments(n: int = 20) -> List[TabbyPayment]:
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    payments = []
    for i in range(n):
        order_id = f"ORD-{now.strftime('%Y%m%d')}-{i:04d}"
        status = random.choices(
            list(TabbyPaymentStatus),
            weights=[0.05, 0.25, 0.55, 0.05, 0.10],  # mostly closed (captured), some authorized-only
        )[0]
        # Spread payments across the last 0.5-12 hours so the reconciliation
        # window (settings.sla_breach_minutes-based grace period) is actually
        # exercised, rather than every payment looking "just created".
        created_at = now - timedelta(hours=random.uniform(0.5, 12))
        amount = round(random.uniform(35, 480), 2)
        captures = (
            [TabbyCapture(id=f"cap_{i}", amount=str(amount), created_at=created_at)]
            if status == TabbyPaymentStatus.CLOSED
            else []
        )
        # ~8% of closed payments were refunded (simulates return-to-shipper cases)
        refunds = (
            [TabbyRefund(id=f"ref_{i}", amount=str(amount), created_at=created_at)]
            if status == TabbyPaymentStatus.CLOSED and random.random() < 0.08
            else []
        )
        payments.append(
            TabbyPayment(
                id=f"pay_{i:06d}",
                status=status,
                amount=str(amount),
                currency=random.choice(list(Currency)),
                created_at=created_at,
                order=TabbyOrderRef(reference_id=order_id),
                captures=captures,
                refunds=refunds,
            )
        )
    return payments


def _simulate_aramex_tracking(waybill_numbers: List[str]) -> Dict[str, ShipmentTrackingRecord]:
    now = datetime.now(timezone.utc)
    results: Dict[str, ShipmentTrackingRecord] = {}
    for wb in waybill_numbers:
        code = random.choices(
            list(AramexUpdateCode),
            weights=[0.05, 0.15, 0.30, 0.05, 0.05, 0.30, 0.05, 0.05],
        )[0]
        results[wb] = ShipmentTrackingRecord(
            order_id="",
            waybill_number=wb,
            updates=[
                AramexTrackingUpdate(
                    waybill_number=wb,
                    update_code=code,
                    update_description=code.name.replace("_", " ").title(),
                    update_location="Riyadh - KSA",
                    update_datetime=now,
                    comments=None,
                    problem_code=None,
                )
            ],
        )
    return results
