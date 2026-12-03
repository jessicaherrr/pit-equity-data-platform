"""Environment, config folder and data folder lookup shared by every layer."""

import os
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(REPO_ROOT / ".env", override=False)


def config_dir() -> Path:
    return _resolve(os.environ.get("PIT_CONFIG_DIR", "config"))


def data_dir() -> Path:
    return _resolve(os.environ.get("PIT_DATA_DIR", "data"))


def load_config(name: str) -> dict[str, Any]:
    """Load config/<name>.yml from the active config folder.

    The fixture config folder only overrides the universe; anything it does
    not contain falls back to the main config folder.
    """
    path = config_dir() / f"{name}.yml"
    if not path.exists():
        path = REPO_ROOT / "config" / f"{name}.yml"
    with path.open() as f:
        return yaml.safe_load(f)


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set. Copy .env.example to .env and fill it in.")
    return value


def _resolve(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else (REPO_ROOT / path).resolve()
