#!/usr/bin/env python3
"""
pipeline.py
-----------
HubOps Intelligence Pipeline — end-to-end orchestrator.

Company / Sector : Hyper-growth quick-commerce network (Jahez/Ninja-style)
                    operating fulfillment hubs in Riyadh, Jeddah, and Dubai.
Bottleneck       : (1) Dynamic SLA breaches caused by GPS/geocoding-driven
                    delivery delays, (2) undetected hub stockout risk during
                    demand spikes, and (3) real-time payment/shipping gaps
                    between Tabby (payment gateway) and Aramex (logistics) —
                    captured-but-unshipped orders, delivered-but-uncaptured
                    payments, and returned shipments with no refund issued.

This script runs the full pipeline:
  1. Ingest    -> internal hub orders (requests, geo/SLA signal) + Tabby
                  Payments API (requests) + Aramex Tracking API (requests)
  2. Transform -> timezone (pytz), spatial (geopy), demand agg (polars/pandas)
  3. Validate  -> real-time reconciliation of Tabby payment status against
                  Aramex shipment status, joined on order_id
  4. Enrich    -> Claude (anthropic + instructor) triages every anomaly
  5. Persist   -> PostgreSQL (SQLAlchemy + psycopg2)
  6. Alert     -> Slack (slack_sdk) with webhook fallback

Run manually:      python pipeline.py
Run in CI/cron:     see .github/workflows/pipeline.yml
"""

from __future__ import annotations

import logging
import sys
import time

from src.config import settings
from src import (
    ingestion,
    transform_spatial,
    payment_shipping_reconciliation,
    ai_enrichment,
    storage,
    alerting,
)

logger = logging.getLogger("hubops.pipeline")

HUB_IDS = ["RUH-01", "JED-01", "DXB-01"]


def run_pipeline() -> int:
    """
    Executes the full pipeline. Returns process exit code (0 = success,
    1 = failure) so GitHub Actions / Airflow can mark the run appropriately.
    """
    start = time.monotonic()
    logger.info("=== HubOps Intelligence Pipeline run started ===")

    try:
        # --- Step 1: Ingestion ---
        raw_orders = ingestion.fetch_hub_orders(HUB_IDS, since_minutes=60)
        if not raw_orders:
            logger.warning("No orders ingested this run — exiting cleanly with no-op.")
            return 0

        # --- Step 3a: Spatial / timezone transformation (hub-side SLA & stockout signal) ---
        enriched_orders = transform_spatial.enrich_orders_spatially(raw_orders)
        demand_snapshots = transform_spatial.compute_hub_demand_snapshot(raw_orders)

        # --- Identify anomalies for AI triage ---
        breached_orders = [o for o in enriched_orders if o.sla_breached]
        stockout_risks = [s for s in demand_snapshots if s.stockout_risk]

        logger.info(
            "Anomaly summary: %d SLA breaches | %d stockout risks",
            len(breached_orders), len(stockout_risks),
        )

        # --- Step 4: AI enrichment (Claude + instructor structured outputs) ---
        enrichments = []
        enrichments += ai_enrichment.enrich_sla_breaches(breached_orders)
        enrichments += ai_enrichment.enrich_stockout_risks(stockout_risks)

        # --- Step 5a: Persist to PostgreSQL ---
        storage.init_schema()
        storage.upsert_enriched_orders(enriched_orders)
        storage.insert_hub_demand_snapshots(demand_snapshots)
        storage.insert_anomaly_enrichments(enrichments)

        # --- Real-time payment <-> shipping reconciliation (Tabby x Aramex) ---
        tabby_payments = ingestion.fetch_tabby_payments(since_minutes=60)
        payment_order_ids = [p.order_id for p in tabby_payments]
        order_waybill_map = ingestion.get_order_waybill_map(payment_order_ids)
        tracking_by_waybill = ingestion.fetch_aramex_tracking(list(order_waybill_map.values()))
        tracking_by_order = payment_shipping_reconciliation.build_tracking_by_order(
            order_waybill_map, tracking_by_waybill
        )
        payment_shipping_results = payment_shipping_reconciliation.reconcile_payments_with_shipments(
            tabby_payments, tracking_by_order
        )
        flagged_mismatches = [r for r in payment_shipping_results if r.mismatch_flagged]

        logger.info("Payment/shipping reconciliation: %d mismatches flagged out of %d payments",
                    len(flagged_mismatches), len(tabby_payments))

        payment_shipping_enrichments = ai_enrichment.enrich_payment_shipping_mismatches(flagged_mismatches)
        enrichments += payment_shipping_enrichments

        storage.upsert_payment_shipping_reconciliation(payment_shipping_results)
        storage.insert_anomaly_enrichments(payment_shipping_enrichments)

        # --- Step 5b: Alerting ---
        alerts = alerting.build_alerts(breached_orders, stockout_risks, enrichments)
        alerts += alerting.build_payment_shipping_alerts(flagged_mismatches, payment_shipping_enrichments)
        alerting.send_alerts(alerts)

        elapsed = round(time.monotonic() - start, 2)
        logger.info(
            "=== Pipeline run completed successfully in %ss | %d orders | %d alerts fired ===",
            elapsed, len(enriched_orders), len(alerts),
        )
        return 0

    except Exception as exc:
        logger.exception("Pipeline run failed with an unhandled exception: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(run_pipeline())
