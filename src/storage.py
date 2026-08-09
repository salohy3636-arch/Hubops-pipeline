"""
storage.py
----------
Step 5a: Persistence layer.

Defines the PostgreSQL schema via SQLAlchemy ORM (driven by psycopg2 under
the hood) and provides idempotent upsert functions so re-running the
pipeline (e.g. on a cron retry) never creates duplicate rows.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import List

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    String,
    create_engine,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import declarative_base, sessionmaker

from src.config import settings
from src.schemas import (
    AnomalyEnrichment,
    EnrichedOrder,
    HubDemandSnapshot,
    PaymentShippingReconciliation,
    ReconciliationResult,
)

logger = logging.getLogger("hubops.storage")

Base = declarative_base()


class EnrichedOrderRow(Base):
    __tablename__ = "enriched_orders"

    order_id = Column(String, primary_key=True)
    hub_id = Column(String, nullable=False)
    hub_city = Column(String, nullable=False)
    distance_km = Column(Float, nullable=False)
    eta_minutes = Column(Float, nullable=False)
    delivered_minutes = Column(Float, nullable=True)
    sla_breached = Column(Boolean, nullable=False)
    sla_breach_minutes_over = Column(Float, nullable=False)
    local_timestamp = Column(DateTime(timezone=True), nullable=False)
    payment_method = Column(String, nullable=False)
    order_amount = Column(Float, nullable=False)
    currency = Column(String, nullable=False)
    amount_sar_equivalent = Column(Float, nullable=False)
    sku_category = Column(String, nullable=False)
    units_ordered = Column(Integer, nullable=False)
    loaded_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class ReconciliationRow(Base):
    __tablename__ = "reconciliation_results"

    order_id = Column(String, primary_key=True)
    payment_method = Column(String, nullable=False)
    expected_settlement = Column(Float, nullable=False)
    actual_settlement = Column(Float, nullable=False)
    variance = Column(Float, nullable=False)
    variance_flagged = Column(Boolean, nullable=False)
    fee_pct_applied = Column(Float, nullable=False)
    loaded_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class HubDemandRow(Base):
    __tablename__ = "hub_demand_snapshots"

    id = Column(Integer, primary_key=True, autoincrement=True)
    hub_id = Column(String, nullable=False)
    hub_city = Column(String, nullable=False)
    sku_category = Column(String, nullable=False)
    units_ordered_last_hour = Column(Integer, nullable=False)
    hub_capacity_units_per_hour = Column(Integer, nullable=False)
    demand_capacity_ratio = Column(Float, nullable=False)
    stockout_risk = Column(Boolean, nullable=False)
    snapshot_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class PaymentShippingReconciliationRow(Base):
    __tablename__ = "payment_shipping_reconciliation"

    order_id = Column(String, primary_key=True)
    payment_status = Column(String, nullable=False)
    shipment_status = Column(String, nullable=True)
    payment_amount = Column(Float, nullable=False)
    currency = Column(String, nullable=False)
    mismatch_flagged = Column(Boolean, nullable=False)
    mismatch_type = Column(String, nullable=True)
    hours_since_payment = Column(Float, nullable=False)
    loaded_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class AnomalyEnrichmentRow(Base):
    __tablename__ = "anomaly_enrichments"

    id = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(String, nullable=False)
    root_cause_category = Column(String, nullable=False)
    severity = Column(String, nullable=False)
    recommended_action = Column(String, nullable=False)
    confidence = Column(Float, nullable=False)
    customer_sentiment_summary = Column(String, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


_engine = create_engine(settings.database_url, pool_pre_ping=True, pool_size=5, max_overflow=5)
SessionLocal = sessionmaker(bind=_engine)


def init_schema() -> None:
    """Create tables if they do not already exist. Safe to call on every run."""
    try:
        Base.metadata.create_all(_engine)
        logger.info("Database schema verified/created successfully")
    except Exception as exc:
        logger.error("Failed to initialize schema: %s", exc)
        raise


def upsert_enriched_orders(orders: List[EnrichedOrder]) -> None:
    if not orders:
        return
    with SessionLocal() as session:
        try:
            rows = [o.model_dump() for o in orders]
            for r in rows:
                r["hub_city"] = r["hub_city"].value if hasattr(r["hub_city"], "value") else r["hub_city"]
                r["payment_method"] = r["payment_method"].value if hasattr(r["payment_method"], "value") else r["payment_method"]
                r["currency"] = r["currency"].value if hasattr(r["currency"], "value") else r["currency"]
                r["loaded_at"] = datetime.utcnow()
            stmt = pg_insert(EnrichedOrderRow).values(rows)
            update_cols = {c.name: getattr(stmt.excluded, c.name) for c in EnrichedOrderRow.__table__.columns if c.name != "order_id"}
            stmt = stmt.on_conflict_do_update(index_elements=["order_id"], set_=update_cols)
            session.execute(stmt)
            session.commit()
            logger.info("Upserted %d enriched orders into PostgreSQL", len(rows))
        except Exception as exc:
            session.rollback()
            logger.error("Failed to upsert enriched orders: %s", exc)
            raise


def upsert_reconciliation_results(results: List[ReconciliationResult]) -> None:
    if not results:
        return
    with SessionLocal() as session:
        try:
            rows = [r.model_dump() for r in results]
            for r in rows:
                r["payment_method"] = r["payment_method"].value if hasattr(r["payment_method"], "value") else r["payment_method"]
                r["loaded_at"] = datetime.utcnow()
            stmt = pg_insert(ReconciliationRow).values(rows)
            update_cols = {c.name: getattr(stmt.excluded, c.name) for c in ReconciliationRow.__table__.columns if c.name != "order_id"}
            stmt = stmt.on_conflict_do_update(index_elements=["order_id"], set_=update_cols)
            session.execute(stmt)
            session.commit()
            logger.info("Upserted %d reconciliation results into PostgreSQL", len(rows))
        except Exception as exc:
            session.rollback()
            logger.error("Failed to upsert reconciliation results: %s", exc)
            raise


def upsert_payment_shipping_reconciliation(results: List[PaymentShippingReconciliation]) -> None:
    if not results:
        return
    with SessionLocal() as session:
        try:
            rows = [r.model_dump() for r in results]
            for r in rows:
                r["payment_status"] = r["payment_status"].value if hasattr(r["payment_status"], "value") else r["payment_status"]
                r["mismatch_type"] = r["mismatch_type"].value if hasattr(r["mismatch_type"], "value") else r["mismatch_type"]
                r["currency"] = r["currency"].value if hasattr(r["currency"], "value") else r["currency"]
                r["loaded_at"] = datetime.utcnow()
            stmt = pg_insert(PaymentShippingReconciliationRow).values(rows)
            update_cols = {
                c.name: getattr(stmt.excluded, c.name)
                for c in PaymentShippingReconciliationRow.__table__.columns
                if c.name != "order_id"
            }
            stmt = stmt.on_conflict_do_update(index_elements=["order_id"], set_=update_cols)
            session.execute(stmt)
            session.commit()
            logger.info("Upserted %d payment/shipping reconciliation rows into PostgreSQL", len(rows))
        except Exception as exc:
            session.rollback()
            logger.error("Failed to upsert payment/shipping reconciliation: %s", exc)
            raise


def insert_hub_demand_snapshots(snapshots: List[HubDemandSnapshot]) -> None:
    if not snapshots:
        return
    with SessionLocal() as session:
        try:
            rows = [s.model_dump() for s in snapshots]
            for r in rows:
                r["hub_city"] = r["hub_city"].value if hasattr(r["hub_city"], "value") else r["hub_city"]
                r["snapshot_at"] = datetime.utcnow()
            session.execute(pg_insert(HubDemandRow).values(rows))
            session.commit()
            logger.info("Inserted %d hub demand snapshots into PostgreSQL", len(rows))
        except Exception as exc:
            session.rollback()
            logger.error("Failed to insert hub demand snapshots: %s", exc)
            raise


def insert_anomaly_enrichments(enrichments: List[AnomalyEnrichment]) -> None:
    if not enrichments:
        return
    with SessionLocal() as session:
        try:
            rows = [e.model_dump() for e in enrichments]
            for r in rows:
                r["severity"] = r["severity"].value if hasattr(r["severity"], "value") else r["severity"]
                r["created_at"] = datetime.utcnow()
            session.execute(pg_insert(AnomalyEnrichmentRow).values(rows))
            session.commit()
            logger.info("Inserted %d AI anomaly enrichments into PostgreSQL", len(rows))
        except Exception as exc:
            session.rollback()
            logger.error("Failed to insert anomaly enrichments: %s", exc)
            raise
