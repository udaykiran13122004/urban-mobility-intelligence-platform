import os
import tomllib
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = PROJECT_ROOT / "config" / "sources.toml"


def load_config():
    """Load project configuration from TOML."""
    with CONFIG_PATH.open("rb") as file:
        return tomllib.load(file)


def get_data_root():
    """Return the configured local data directory."""
    value = os.getenv("MOBILITY_DATA_ROOT")

    if not value:
        raise RuntimeError(
            "MOBILITY_DATA_ROOT environment variable is not set"
        )

    return Path(value).expanduser().resolve()
