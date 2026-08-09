# HubOps Intelligence Pipeline

![Python](https://img.shields.io/badge/Python-3.11-blue)
![License](https://img.shields.io/badge/License-MIT-green)
![Status](https://img.shields.io/badge/Status-Portfolio%20Demo-orange)

> **Portfolio project** — an end-to-end data engineering pipeline built to
> demonstrate production-style architecture (ingestion → transformation →
> AI enrichment → storage → alerting) for a realistic GCC e-commerce
> scenario. Built against the **real, publicly documented API contracts**
> of Tabby (payment gateway) and Aramex (logistics), not toy mock data.
> Runs fully offline in **simulation mode** by default — no live merchant
> accounts required to see it work end-to-end.

## Skills demonstrated

- **Data pipeline design** — modular ETL/ELT architecture, idempotent
  upserts, clean separation of ingestion / transform / enrichment / storage
- **Third-party API integration** — two genuinely different real-world auth
  models in one pipeline: Tabby's Bearer-token REST API vs. Aramex's
  legacy credential-in-body SOAP-style JSON API (including its `.NET`
  date format quirk)
- **Data validation & typing** — `pydantic` schemas enforced at every
  hand-off point, so no malformed data silently flows downstream
- **AI-in-the-loop enrichment** — `anthropic` + `instructor` to force LLM
  output into a guaranteed structured schema (no manual JSON parsing)
- **Spatial & temporal data handling** — `geopy` geodesic distance, `pytz`
  multi-timezone (AST/GST) localization
- **Financial reconciliation logic** — real-time payment-vs-fulfillment
  mismatch detection, a genuinely tricky cross-system correctness problem
- **Infra-as-code** — Postgres schema via `SQLAlchemy` ORM, scheduled
  execution via GitHub Actions

## Phase 1 — Problem Definition & Context

**Target company/sector:** A hyper-growth quick-commerce operator in Saudi
Arabia and the UAE (Jahez/Ninja-style), running fulfillment hubs in Riyadh,
Jeddah, and Dubai, with checkout split across Cash-on-Delivery and BNPL
(Tabby, Tamara).

**Operational bottleneck (logistics + fintech combined):**
1. **Dynamic SLA breaches** — GPS distance and real traffic conditions mean
   promised delivery windows are frequently missed, but breaches are only
   discovered from customer complaints, not proactively.
2. **Real-time payment/shipping reconciliation gaps** — Tabby (payment
   gateway) and Aramex (logistics) are two independent systems with no
   native cross-check. In practice this produces three costly failure
   modes: orders captured by Tabby that never actually ship, orders Aramex
   confirms as delivered while the Tabby authorization was never captured
   (the sale is lost when the hold expires), and shipments Aramex marks
   Returned to Shipper with no matching Tabby refund (a direct customer-
   trust and chargeback risk).
3. **Hub stockout risk** — demand spikes at a specific hub/SKU category
   aren't flagged until the hub is already out of stock and orders start
   failing.

**Pipeline objective:** Ingest live Tabby payment records and Aramex
shipment tracking every 30 minutes, join them on `order_id`, use Claude to
triage every mismatch into a root cause + recommended action, persist
everything to Postgres for BI/audit, and push severity-ranked alerts to
Slack so ops/finance can act within minutes instead of days.

## Phase 2 — Pipeline Architecture

| Step | Module | What it does |
|---|---|---|
| 1. Ingestion | `src/ingestion.py` | `requests` against Tabby's `GET /api/v2/payments` (Bearer auth) and Aramex's `POST TrackShipments` (credential-in-body `ClientInfo` auth); parses Aramex's legacy `/Date(ms)/` timestamp format |
| 2. Security | `src/config.py` | `python-dotenv` loads `.env`; `pydantic` validates every required var at startup, fails fast otherwise |
| 3a. Transform | `src/transform_spatial.py` | `pandas`/`polars` cleaning & aggregation, `pytz` for AST/GST localization, `geopy` for hub→customer distance/ETA (SLA + stockout signal from the hub's own order system) |
| 3b. Reconcile | `src/payment_shipping_reconciliation.py` | Joins Tabby payment status against Aramex shipment status per order; flags captured-not-shipped, delivered-not-captured, and returned-not-refunded |
| 4. AI Enrichment | `src/ai_enrichment.py` | `anthropic` + `instructor` force every anomaly through the `AnomalyEnrichment` pydantic schema (root cause, severity, action, confidence) |
| 5. Storage & Alerting | `src/storage.py`, `src/alerting.py` | `SQLAlchemy`/`psycopg2-binary` idempotent upserts to Postgres; `slack_sdk` alerts with webhook fallback |

Orchestration: `pipeline.py` runs all steps in order with full
try/except + logging at every stage, and returns a proper exit code for CI.

## API Contracts

**Tabby Payments API** — `GET https://api.tabby.ai/api/v2/payments`
Auth: `Authorization: Bearer <secret_key>`. Each payment object carries
`order.reference_id`, which is where the merchant's own `order_id` is
stored at checkout — this is the join key back to the shipment side.
Status values: `created`, `authorized`, `closed` (captured), `rejected`,
`expired`.

**Aramex Shipment Tracking API** — `POST https://ws.aramex.net/ShippingAPI.V2/Tracking/Service_1_0.svc/json/TrackShipments`
Unlike Tabby, Aramex does not use a bearer token — every request carries
account credentials in a `ClientInfo` body object
(`UserName`, `Password`, `AccountNumber`, `AccountPin`, `AccountEntity`,
`AccountCountryCode`). A single call can track a batch of waybill numbers.
`UpdateDateTime` is returned in the legacy .NET JSON date format
(`/Date(1712345678000+0300)/`), which `ingestion._parse_aramex_date`
handles explicitly.

A waybill number isn't returned by the payment flow — it's assigned by
Aramex when the shipment is created and must be stored against the order
in your own order-management system. `ingestion.get_order_waybill_map()`
represents that internal lookup (simulated here; swap in a real DB/OMS
call in production).

## Phase 4 — Setup & Execution

### Quick demo (no live merchant accounts needed)
Every external call — Tabby, Aramex, the FX API — automatically falls back
to a realistic simulated payload if it can't reach the live endpoint, so
you don't need real Tabby/Aramex accounts to see the ingestion,
transformation, and reconciliation logic run end-to-end.

Two things are still required, since they're core to the pipeline rather
than optional third-party calls:
- A reachable **PostgreSQL** instance for the storage step (a local
  `docker run -e POSTGRES_PASSWORD=demo -p 5432:5432 postgres:16` works fine)
- A real **`ANTHROPIC_API_KEY`** to see actual Claude-generated root-cause
  enrichments (a deterministic fallback message is used if it's missing,
  so the pipeline still completes, just without real AI output)

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in DATABASE_URL + ANTHROPIC_API_KEY; rest can stay as placeholders
python pipeline.py
```

### Running against real accounts
Fill in `.env` with real Tabby/Aramex/Postgres/Slack credentials — see
`.env.example` for the full list — and the same `python pipeline.py`
command talks to the live APIs instead.

### Scheduling (optional — for demonstration purposes)
`.github/workflows/pipeline.yml` shows how this pipeline would be scheduled
in production, running every 30 minutes via GitHub Actions cron. For a
portfolio repo you likely won't wire up real secrets and let this run
live — it's included to demonstrate CI/CD and orchestration knowledge.
If you do want it to actually execute, add these as repository secrets
(Settings → Secrets and variables → Actions):

`HUB_API_BASE_URL`, `HUB_API_KEY`, `TABBY_SECRET_KEY`, `ARAMEX_USERNAME`,
`ARAMEX_PASSWORD`, `ARAMEX_ACCOUNT_NUMBER`, `ARAMEX_ACCOUNT_PIN`,
`ARAMEX_ACCOUNT_ENTITY`, `ARAMEX_ACCOUNT_COUNTRY_CODE`, `FX_API_BASE_URL`,
`OPENROUTESERVICE_API_KEY`, `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`,
`DATABASE_URL`, `SLACK_BOT_TOKEN`, `SLACK_CHANNEL_ID`, `SLACK_WEBHOOK_URL`.

For heavier orchestration needs (backfills, DAG dependencies, retries with
SLAs), the same `pipeline.py` entrypoint can be wrapped in an Airflow
`PythonOperator` / `BashOperator` without modification.

### Notes on running without live credentials
`ingestion.py` automatically falls back to a realistic simulated payload
if Tabby or Aramex are unreachable, so the full pipeline (transform → AI
enrichment → storage → alerting) is runnable end-to-end for local
development/demo purposes with only `ANTHROPIC_API_KEY` and a reachable
`DATABASE_URL` set.

### A note on the Aramex UpdateCode set
`schemas.AramexUpdateCode` lists the eight codes used by this pipeline
(`SH005` Delivered, `SH069` Returned to Shipper, etc.), sourced from
publicly documented Aramex integrations. Exact codes and labels are
account- and service-line-specific — confirm the authoritative set for
your Aramex account before using it for automated financial decisions.
