# Apache Superset Configuration
import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "crypto-market-analytics-superset-secret-key-2026")

# Superset metadata store (dashboards, users, charts)
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"

FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True,
}

HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {
        "div": ["style", "className", "title", "id"],
        "span": ["style", "className", "title"],
        "a": ["style", "className", "href"],
        "h2": ["style", "className", "id"],
        "h3": ["style", "className", "id"],
        "p": ["style", "className"],
    }
}

ENABLE_PROXY_FIX = False
TALISMAN_ENABLED = False
