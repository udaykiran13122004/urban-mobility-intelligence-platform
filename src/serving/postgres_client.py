from pathlib import Path

import psycopg

from src.settings import load_config


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def get_password(role):
    """Read an approved database role's local secret."""

    roles = load_config()["postgres"]["roles"]

    if role not in roles:
        raise ValueError(f"Unknown database role: {role}")

    path = PROJECT_ROOT / roles[role]["password_file"]

    password = path.read_text(encoding="utf-8").strip()

    if not password:
        raise ValueError("Database password file is empty")

    return password


def get_connection(role="loader"):
    """Create a transaction-managed PostgreSQL connection."""

    config = load_config()["postgres"]

    if role not in config["roles"]:
        raise ValueError(f"Unknown database role: {role}")

    return psycopg.connect(
        host=config["host"],
        port=config["port"],
        dbname=config["database"],
        user=config["roles"][role]["username"],
        password=get_password(role),
        connect_timeout=config["connect_timeout_seconds"],
        application_name=f"mobility-{role}",
        autocommit=False
    )
