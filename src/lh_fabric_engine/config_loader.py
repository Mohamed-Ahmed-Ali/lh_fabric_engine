"""Load data product configuration payloads for framework runners."""

from __future__ import annotations

import glob
import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from .logging_utils import logger
from .runtime import get_notebookutils


DEFAULT_CONFIG_DIR_CANDIDATES = [
    "../Config",
    "./Config",
]


def normalize_notebook_run_path(path: str) -> str:
    """Normalize a config notebook file path into a Fabric notebook run path."""

    normalized = path.replace("\\", "/").replace(".ipynb", "")
    if "Config/" in normalized:
        normalized = "../Config/" + normalized.split("Config/")[-1]
    return normalized


def find_config_dir(candidates: Optional[List[str]] = None) -> Optional[str]:
    """Return the first existing config directory from known candidates."""

    for candidate in candidates or DEFAULT_CONFIG_DIR_CANDIDATES:
        if os.path.exists(candidate):
            return candidate
    return None


def discover_data_product_notebooks(config_dir: Optional[str] = None, candidates: Optional[List[str]] = None) -> List[str]:
    """Discover ``DP_*.ipynb`` data product notebooks."""

    active_dir = config_dir or find_config_dir(candidates)
    if not active_dir:
        raise FileNotFoundError("Could not locate Config directory for auto-discovery.")
    files = glob.glob(os.path.join(active_dir, "DP_*.ipynb"))
    return [normalize_notebook_run_path(path) for path in files]


def load_data_product_config(path: str, timeout_seconds: int = 120) -> Dict[str, Any]:
    """Execute a data product config notebook and parse its JSON payload."""

    notebookutils = get_notebookutils()
    run_path = path.replace(".ipynb", "")
    config_str = notebookutils.notebook.run(run_path, timeout_seconds)
    return json.loads(config_str)


def config_from_json(table_config_json: str) -> Dict[str, Any]:
    """Parse an injected table/view configuration JSON string."""

    return json.loads(table_config_json)


def active_configs_from_payload(config: Dict[str, Any], classification: str) -> List[Dict[str, Any]]:
    """Extract active table/view configs from a data product payload."""

    actual = config.get("classification", "").strip().lower()
    dp_name = config.get("data_product_name", "Unknown")
    expected = classification.strip().lower()
    if actual != expected:
        raise ValueError(
            f"Data product '{dp_name}' has classification '{actual}', which is not supported by the {expected} runner."
        )
    key = "INGESTION_TABLES" if expected == "foundational" else "GOLD_TABLES"
    return [item for item in config.get(key, []) if item.get("enabled", True)]


def load_active_configs(
    classification: str,
    table_config_json: str = "",
    data_product_config_path: str = "",
    config_dir: Optional[str] = None,
    timeout_seconds: int = 120,
) -> List[Dict[str, Any]]:
    """Load active table/view configs from injected JSON, a single DP notebook, or auto-discovery."""

    if table_config_json and table_config_json.strip():
        logger.info(f"Loading injected {classification} table/view configuration.")
        return [config_from_json(table_config_json)]

    if data_product_config_path and data_product_config_path.strip():
        logger.info(f"Loading targeted data product configuration: {data_product_config_path}")
        payload = load_data_product_config(data_product_config_path, timeout_seconds=timeout_seconds)
        configs = active_configs_from_payload(payload, classification)
        logger.info(f"Loaded {len(configs)} active {classification} configs from targeted data product.")
        return configs

    active_configs: List[Dict[str, Any]] = []
    for notebook_path in discover_data_product_notebooks(config_dir=config_dir):
        try:
            payload = load_data_product_config(notebook_path, timeout_seconds=timeout_seconds)
            if payload.get("classification", "").strip().lower() == classification.strip().lower():
                active_configs.extend(active_configs_from_payload(payload, classification))
            else:
                logger.info(
                    f"Skipping non-{classification} data product '{payload.get('data_product_name', 'Unknown')}'."
                )
        except Exception as exc:
            logger.warning(f"Failed to load auto-discovered configuration {notebook_path}: {exc}")
    return active_configs


def discover_data_product_payloads(
    data_product_config_path: str = "",
    config_dir: Optional[str] = None,
    timeout_seconds: int = 120,
) -> List[Dict[str, Any]]:
    """Load full data product payloads for DDL/bootstrap scenarios."""

    paths = [data_product_config_path.replace(".ipynb", "")] if data_product_config_path.strip() else discover_data_product_notebooks(config_dir)
    payloads: List[Dict[str, Any]] = []
    for path in paths:
        payloads.append(load_data_product_config(path, timeout_seconds=timeout_seconds))
    return payloads


def load_data_product_payload_from_file(path: str) -> Dict[str, Any]:
    """Load a JSON data product payload from a local file for non-Fabric tests."""

    return json.loads(Path(path).read_text(encoding="utf-8"))
