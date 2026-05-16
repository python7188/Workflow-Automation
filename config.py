"""
Configuration module — uses Pydantic BaseSettings for strict validation.
Fails fast and loudly on application startup if required vars are missing.

Infrastructure Notes:
  DATABASE_URL  → Must point to PgBouncer (NOT direct PostgreSQL).
                  PgBouncer pgbouncer.ini MUST include:
                    ignore_startup_parameters = extra_float_digits
  RABBITMQ_URL  → Must be a 3-node cluster for quorum queue support.
                  e.g. amqp://user:pass@rabbitmq-host:5672/
  PROXY_URL     → MUST use socks5h:// prefix to force remote DNS resolution.
                  e.g. socks5h://user:pass@proxy-host:1080
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # --- Server & Security ---
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000
    API_BEARER_TOKEN: str  # Required to protect FastAPI endpoints

    # --- Infrastructure: Message Queue ---
    RABBITMQ_URL: str = "amqp://guest:guest@localhost/"

    # --- Infrastructure: Database (via PgBouncer) ---
    DATABASE_URL: str  # Must point to PgBouncer, NOT direct PostgreSQL
    DB_POOL_MIN_SIZE: int = 1
    DB_POOL_MAX_SIZE: int = 50  # Set based on: floor(PGBOUNCER_MAX_CLIENT_CONN / total_pods)

    # --- Infrastructure: Redis (Rate Limiting Only) ---
    REDIS_URL: str = "redis://localhost:6379"

    # --- Callbacks ---
    N8N_CALLBACK_URL: str  # Webhook URL for background tasks to return data

    # --- Gemini API ---
    GEMINI_API_KEY: str
    GEMINI_REQUESTS_PER_MINUTE: int = 15
    GEMINI_DELAY_SECONDS: float = 4.0

    # --- Google Maps API ---
    GOOGLE_MAPS_API_KEY: str
    GOOGLE_MAPS_DAILY_LIMIT: int = 200

    # --- Google Sheets API ---
    GOOGLE_SHEETS_CREDENTIALS_FILE: str = "credentials.json"
    GOOGLE_SHEET_ID: str

    # --- Outreach Platform Integration (Smartlead / Instantly) ---
    OUTREACH_PLATFORM_API_KEY: str
    OUTREACH_CAMPAIGN_ID: str

    # --- Proxy (MUST use socks5h:// for remote DNS resolution) ---
    PROXY_URL: str = ""  # e.g. socks5h://user:pass@residential-proxy:1080

    # --- Business Info ---
    YOUR_NAME: str = ""
    YOUR_BUSINESS: str = ""
    YOUR_DEMO_SITE: str = ""
    YOUR_DEMO_VIDEO: str = ""
    YOUR_PHONE: str = ""
    YOUR_EMAIL: str = ""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


config = Settings()
