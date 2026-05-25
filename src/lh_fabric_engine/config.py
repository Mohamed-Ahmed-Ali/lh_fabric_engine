"""Configuration validation helpers."""

from __future__ import annotations

from typing import Dict, List


class ConfigValidator:
    """Validate table configuration dictionaries."""

    VALID_PIPELINE_TYPES = {"cdc", "delta_merge", "overwrite", "gold"}
    VALID_DQ_SEVERITIES = {"WARN", "FAIL", "INFO"}

    @staticmethod
    def validate(config: Dict, required_keys: List[str]) -> bool:
        missing = [key for key in required_keys if key not in config]
        if missing:
            raise ValueError(f"Missing required configuration keys: {missing}")
        return True

    @classmethod
    def required_keys_for(cls, pipeline_type: str) -> List[str]:
        """Return required keys for a pipeline type."""

        pipeline_type = (pipeline_type or "overwrite").strip().lower()
        if pipeline_type == "gold":
            return ["name", "sql", "target_schema", "target_table"]
        if pipeline_type in {"cdc", "delta_merge"}:
            return ["name", "source_table", "target_table", "key_columns"]
        return ["name", "source_table", "target_table"]

    @classmethod
    def validate_full(cls, config: Dict) -> List[str]:
        """Return validation issues as strings without raising."""

        issues: List[str] = []
        pipeline_type = config.get("pipeline_type", "overwrite").strip().lower()

        for key in cls.required_keys_for(pipeline_type):
            if key not in config:
                issues.append(f"CRITICAL: Missing required field '{key}'")

        if pipeline_type and pipeline_type not in cls.VALID_PIPELINE_TYPES:
            issues.append(f"WARNING: Unknown pipeline_type '{pipeline_type}'. Valid: {cls.VALID_PIPELINE_TYPES}")

        severity = config.get("dq_severity", "").strip().upper()
        if severity and severity not in cls.VALID_DQ_SEVERITIES:
            issues.append(f"WARNING: Unknown dq_severity '{severity}'. Valid: {cls.VALID_DQ_SEVERITIES}")

        partition_cols = config.get("partition_columns", [])
        ddl = config.get("ddl", "")
        if partition_cols and ddl:
            for column in partition_cols:
                if column.upper() not in ddl.upper():
                    issues.append(f"WARNING: Partition column '{column}' not found in DDL schema")

        key_cols = config.get("key_columns", [])
        if not key_cols and pipeline_type in {"cdc", "delta_merge"}:
            issues.append("CRITICAL: key_columns required for CDC/delta_merge pipelines")

        return issues

