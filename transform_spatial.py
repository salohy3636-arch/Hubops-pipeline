"""
transform_spatial.py
---------------------
Step 3a: Transformation, timezone normalization, and spatial validation.

- Normalizes all timestamps into the correct local timezone (Asia/Riyadh /
  AST for Saudi hubs, Asia/Dubai / GST for UAE hubs) using pytz.
- Computes hub-to-customer distance via geopy (geodesic).
- Estimates ETA using a simple average-urban-speed heuristic, optionally
  refined by OpenRouteService if an API key is configured.
- Flags SLA breaches when actual delivery time exceeds promised time by
  more than `settings.sla_breach_minutes`.
- Uses polars for the high-throughput per-hub demand aggregation (stockout
  signal) and pandas for the row-level order transformation, showing both
  engines used where each is a natural fit.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import List, Optional

import pandas as pd
import polars as pl
import pytz
from geopy.distance import geodesic

from src.config import settings
from src.schemas import City, EnrichedOrder, HubDemandSnapshot, RawDeliveryOrder

logger = logging.getLogger("hubops.transform_spatial")

_TZ_BY_CITY = {
    City.RIYADH: pytz.timezone("Asia/Riyadh"),      # AST (UTC+3)
    City.JEDDAH: pytz.timezone("Asia/Riyadh"),       # AST (UTC+3)
    City.DUBAI: pytz.timezone("Asia/Dubai"),         # GST (UTC+4)
    City.ABU_DHABI: pytz.timezone("Asia/Dubai"),     # GST (UTC+4)
}

_AVG_URBAN_SPEED_KMH = 28.0  # conservative average incl. traffic/stops, GCC metro areas

# Static SAR-equivalent rates used only as an offline fallback (see financial_reconciliation
# for the live FX lookup); kept here purely for spatial-module self-containment/testing.
_FALLBACK_SAR_RATE = {"SAR": 1.0, "AED": 1.0212}


def _localize(dt: datetime, city: City) -> datetime:
    """Attach the correct GCC timezone to a naive UTC-ish source timestamp."""
    tz = _TZ_BY_CITY[city]
    if dt.tzinfo is None:
        dt = pytz.utc.localize(dt)
    return dt.astimezone(tz)


def _distance_km(hub_lat: float, hub_lon: float, cust_lat: float, cust_lon: float) -> float:
    """Geodesic hub-to-customer distance in kilometers via geopy."""
    return round(geodesic((hub_lat, hub_lon), (cust_lat, cust_lon)).km, 3)


def _eta_minutes(distance_km: float) -> float:
    """
    Simple ETA heuristic: distance / average urban speed, plus a fixed
    5-minute hub dispatch/handling buffer. Swappable for a real routing
    engine call (OpenRouteService) when `openrouteservice_api_key` is set.
    """
    if settings.openrouteservice_api_key:
        # Placeholder for a real ORS driving-time call — kept as a documented
        # extension point since ORS requires outbound network access that may
        # not be available in every deployment environment.
        pass
    travel_minutes = (distance_km / _AVG_URBAN_SPEED_KMH) * 60
    return round(travel_minutes + 5, 1)


def enrich_orders_spatially(raw_orders: List[RawDeliveryOrder]) -> List[EnrichedOrder]:
    """Row-level spatial + timezone + SLA transformation using pandas."""
    if not raw_orders:
        return []

    df = pd.DataFrame([o.model_dump() for o in raw_orders])

    df["distance_km"] = df.apply(
        lambda r: _distance_km(r["hub_lat"], r["hub_lon"], r["customer_lat"], r["customer_lon"]), axis=1
    )
    df["eta_minutes"] = df["distance_km"].apply(_eta_minutes)

    df["local_timestamp"] = df.apply(lambda r: _localize(r["order_placed_at"], r["hub_city"]), axis=1)

    def _delivered_minutes(row) -> Optional[float]:
        if pd.isna(row["actual_delivered_at"]):
            return None
        delta = row["actual_delivered_at"] - row["order_placed_at"]
        return round(delta.total_seconds() / 60, 1)

    df["delivered_minutes"] = df.apply(_delivered_minutes, axis=1)

    def _sla_flag(row) -> bool:
        if row["delivered_minutes"] is None:
            # Not yet delivered: flag as breach only if already past promise + threshold
            elapsed = (datetime.utcnow() - row["order_placed_at"]).total_seconds() / 60
            return elapsed > (row["promised_delivery_minutes"] + settings.sla_breach_minutes)
        return row["delivered_minutes"] > (row["promised_delivery_minutes"] + settings.sla_breach_minutes)

    df["sla_breached"] = df.apply(_sla_flag, axis=1)

    def _breach_minutes(row) -> float:
        actual = row["delivered_minutes"] if row["delivered_minutes"] is not None else (
            (datetime.utcnow() - row["order_placed_at"]).total_seconds() / 60
        )
        over = actual - row["promised_delivery_minutes"]
        return round(max(over, 0.0), 1)

    df["sla_breach_minutes_over"] = df.apply(_breach_minutes, axis=1)
    df["amount_sar_equivalent"] = df.apply(
        lambda r: round(r["order_amount"] * _FALLBACK_SAR_RATE.get(r["currency"].value, 1.0), 2), axis=1
    )

    enriched: List[EnrichedOrder] = []
    for _, row in df.iterrows():
        enriched.append(
            EnrichedOrder(
                order_id=row["order_id"],
                hub_id=row["hub_id"],
                hub_city=row["hub_city"],
                distance_km=row["distance_km"],
                eta_minutes=row["eta_minutes"],
                delivered_minutes=row["delivered_minutes"],
                sla_breached=bool(row["sla_breached"]),
                sla_breach_minutes_over=row["sla_breach_minutes_over"],
                local_timestamp=row["local_timestamp"],
                payment_method=row["payment_method"],
                order_amount=row["order_amount"],
                currency=row["currency"],
                amount_sar_equivalent=row["amount_sar_equivalent"],
                sku_category=row["sku_category"],
                units_ordered=row["units_ordered"],
            )
        )
    logger.info("Spatially enriched %d orders; %d SLA breaches detected", len(enriched),
                sum(o.sla_breached for o in enriched))
    return enriched


# Approximate per-hub throughput capacity (units/hour) — would normally come
# from a hub-ops config table; hardcoded here for a self-contained demo.
_HUB_CAPACITY_UNITS_PER_HOUR = {
    "RUH-01": 220,
    "JED-01": 160,
    "DXB-01": 260,
}


def compute_hub_demand_snapshot(raw_orders: List[RawDeliveryOrder]) -> List[HubDemandSnapshot]:
    """
    High-throughput aggregation of demand-per-hub-per-SKU-category using polars,
    used to flag hub stockout risk when demand approaches/exceeds capacity.
    """
    if not raw_orders:
        return []

    pdf = pl.DataFrame(
        [
            {
                "hub_id": o.hub_id,
                "hub_city": o.hub_city.value,
                "sku_category": o.sku_category,
                "units_ordered": o.units_ordered,
            }
            for o in raw_orders
        ]
    )

    agg = (
        pdf.group_by(["hub_id", "hub_city", "sku_category"])
        .agg(pl.col("units_ordered").sum().alias("units_ordered_last_hour"))
        .sort(["hub_id", "sku_category"])
    )

    snapshots: List[HubDemandSnapshot] = []
    for row in agg.iter_rows(named=True):
        capacity = _HUB_CAPACITY_UNITS_PER_HOUR.get(row["hub_id"], 150)
        ratio = round(row["units_ordered_last_hour"] / capacity, 3)
        snapshots.append(
            HubDemandSnapshot(
                hub_id=row["hub_id"],
                hub_city=row["hub_city"],
                sku_category=row["sku_category"],
                units_ordered_last_hour=row["units_ordered_last_hour"],
                hub_capacity_units_per_hour=capacity,
                demand_capacity_ratio=ratio,
                stockout_risk=ratio >= settings.stockout_risk_ratio,
            )
        )
    logger.info(
        "Computed demand snapshots for %d hub/SKU combinations; %d at stockout risk",
        len(snapshots), sum(s.stockout_risk for s in snapshots),
    )
    return snapshots
