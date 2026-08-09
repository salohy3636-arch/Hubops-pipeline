"""
config.py
---------
Centralized, secure configuration loader for the HubOps Intelligence Pipeline.

Uses python-dotenv to load secrets from a local .env file (never committed to
version control) and pydantic to validate that every required variable is
present and well-formed BEFORE the pipeline starts doing any work. Failing
fast here avoids partial/corrupt runs against production databases or the
Slack channel.
"""

from __future__ import annotations

import os
import sys
import logging
from pathlib import Path

from dotenv import load_dotenv
from pydantic import BaseModel, Field, field_validator, ValidationError

# ---------------------------------------------------------------------------
# Logging setup (shared across the whole pipeline)
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("hubops.config")

# Load .env from project root (does not override real environment variables,
# e.g. those injected by GitHub Actions secrets in CI)
ENV_PATH = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=ENV_PATH, override=False)


class Settings(BaseModel):
    """Validated runtime configuration for the pipeline."""

    # --- Hub / order source API ---
    hub_api_base_url: str = Field(..., description="Base URL for the fulfillment hub orders API")
    hub_api_key: str = Field(..., description="API key for the hub orders API")

    # --- Tabby Payments API ---
    # Region-specific base URL — choose per merchant's operating country;
    # test vs. live environment is determined by which secret key is used.
    bnpl_api_base_url: str = Field(default="https://api.tabby.ai", description="Tabby API base URL")
    tabby_secret_key: str = Field(..., description="Tabby secret key, sent as Authorization: Bearer <key>")

    # --- Aramex Shipment Tracking API ---
    # Aramex authenticates via credentials embedded in the request body
    # (ClientInfo), not a bearer token — these five fields together identify
    # the merchant account, distinct from any other integration's API key.
    aramex_username: str = Field(..., description="Aramex API username")
    aramex_password: str = Field(..., description="Aramex API password")
    aramex_account_number: str = Field(..., description="Aramex account number")
    aramex_account_pin: str = Field(..., description="Aramex account PIN")
    aramex_account_entity: str = Field(default="RUH", description="Aramex origin entity code, e.g. RUH, DXB, JED")
    aramex_account_country_code: str = Field(default="SA", description="Aramex account country code, e.g. SA, AE")

    # --- Currency / FX ---
    fx_api_base_url: str = Field(default="https://api.exchangerate.host", description="FX rates API")

    # --- Geo / routing ---
    geocoding_user_agent: str = Field(default="hubops-pipeline", description="User agent for geopy Nominatim")
    openrouteservice_api_key: str | None = Field(default=None, description="Optional ORS API key for ETA calc")

    # --- AI enrichment ---
    anthropic_api_key: str = Field(..., description="Anthropic API key for anomaly enrichment")
    openai_api_key: str | None = Field(default=None, description="Optional fallback OpenAI API key")

    # --- Database ---
    database_url: str = Field(..., description="SQLAlchemy connection string, e.g. postgresql+psycopg2://...")

    # --- Alerting ---
    slack_bot_token: str | None = Field(default=None, description="Slack bot token (xoxb-...)")
    slack_channel_id: str | None = Field(default=None, description="Slack channel to post alerts to")
    slack_webhook_url: str | None = Field(default=None, description="Fallback incoming webhook URL")

    # --- Business thresholds ---
    sla_breach_minutes: int = Field(default=45, description="Minutes past ETA considered an SLA breach")
    cod_variance_threshold_sar: float = Field(default=5.0, description="Max acceptable COD variance in SAR")
    stockout_risk_ratio: float = Field(default=0.85, description="Demand/capacity ratio that triggers stockout risk")

    @field_validator("database_url")
    @classmethod
    def _validate_db_url(cls, v: str) -> str:
        if not v.startswith(("postgresql+psycopg2://", "postgresql://")):
            raise ValueError("database_url must be a PostgreSQL SQLAlchemy URL")
        return v

    class Config:
        frozen = True


def load_settings() -> Settings:
    """Load and validate settings, exiting the process with a clear error if invalid."""
    try:
        return Settings(
            hub_api_base_url=os.environ["HUB_API_BASE_URL"],
            hub_api_key=os.environ["HUB_API_KEY"],
            bnpl_api_base_url=os.environ.get("BNPL_API_BASE_URL", "https://api.tabby.ai"),
            tabby_secret_key=os.environ["TABBY_SECRET_KEY"],
            aramex_username=os.environ["ARAMEX_USERNAME"],
            aramex_password=os.environ["ARAMEX_PASSWORD"],
            aramex_account_number=os.environ["ARAMEX_ACCOUNT_NUMBER"],
            aramex_account_pin=os.environ["ARAMEX_ACCOUNT_PIN"],
            aramex_account_entity=os.environ.get("ARAMEX_ACCOUNT_ENTITY", "RUH"),
            aramex_account_country_code=os.environ.get("ARAMEX_ACCOUNT_COUNTRY_CODE", "SA"),
            fx_api_base_url=os.environ.get("FX_API_BASE_URL", "https://api.exchangerate.host"),
            geocoding_user_agent=os.environ.get("GEOCODING_USER_AGENT", "hubops-pipeline"),
            openrouteservice_api_key=os.environ.get("OPENROUTESERVICE_API_KEY"),
            anthropic_api_key=os.environ["ANTHROPIC_API_KEY"],
            openai_api_key=os.environ.get("OPENAI_API_KEY"),
            database_url=os.environ["DATABASE_URL"],
            slack_bot_token=os.environ.get("SLACK_BOT_TOKEN"),
            slack_channel_id=os.environ.get("SLACK_CHANNEL_ID"),
            slack_webhook_url=os.environ.get("SLACK_WEBHOOK_URL"),
            sla_breach_minutes=int(os.environ.get("SLA_BREACH_MINUTES", 45)),
            cod_variance_threshold_sar=float(os.environ.get("COD_VARIANCE_THRESHOLD_SAR", 5.0)),
            stockout_risk_ratio=float(os.environ.get("STOCKOUT_RISK_RATIO", 0.85)),
        )
    except KeyError as missing:
        logger.error("Missing required environment variable: %s", missing)
        sys.exit(1)
    except ValidationError as ve:
        logger.error("Invalid configuration: %s", ve)
        sys.exit(1)


settings = load_settings()
