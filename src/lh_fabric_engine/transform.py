"""Metadata-driven Spark DataFrame transformations."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Dict, List

from .logging_utils import logger


class DataTransformer:
    """Apply reusable transformations based on a config dictionary."""

    def __init__(self, config: Dict):
        self.config = config
        self._schema_drift_log: List[Dict] = []

    def transform(self, df):
        from pyspark.sql import functions as F

        self._validate_partition_columns(df)
        for key_col in self.config.get("key_columns", []):
            if key_col in df.columns:
                col_type = next((dtype for name, dtype in df.dtypes if name == key_col), None)
                if col_type == "string":
                    df = df.withColumn(key_col, F.trim(F.col(key_col)))
        df = self._transform_dates(df)
        df = self._transform_times(df)
        df = self._transform_decimals(df)
        df = self._transform_other_types(df)
        df = self._apply_transform_specs(df)
        df = self._apply_custom_sql_transformations(df)
        df = self._apply_schema_stabilization(df)
        self._flush_schema_drift_telemetry()
        return df

    def _validate_partition_columns(self, df) -> None:
        missing = [column for column in self.config.get("partition_columns", []) if column not in df.columns]
        if missing:
            logger.warning("Partition columns not found in DataFrame", table=self.config.get("name"), missing=missing)

    def _log_schema_drift(self, drift_type: str, column: str, details: str) -> None:
        self._schema_drift_log.append(
            {
                "timestamp": datetime.now().isoformat(),
                "table": self.config.get("name", "unknown"),
                "drift_type": drift_type,
                "column": column,
                "details": details,
            }
        )

    def _flush_schema_drift_telemetry(self) -> None:
        for entry in self._schema_drift_log:
            logger.info(f"Schema drift detected: {entry['drift_type']} on {entry['column']}", **entry)
        self._schema_drift_log = []

    def _null_condition(self, column_expr, null_values):
        from pyspark.sql import functions as F

        trimmed = F.trim(column_expr.cast("string"))
        condition = column_expr.isNull()
        for null_value in null_values:
            condition = condition | (trimmed == null_value)
        return condition, trimmed

    def _transform_dates(self, df):
        from pyspark.sql import functions as F

        null_values = self.config.get("null_values", ["", "00000000"])
        for column, date_format in self.config.get("date_columns", {}).items():
            if column in df.columns:
                condition, trimmed = self._null_condition(F.col(column), null_values)
                df = df.withColumn(column, F.when(condition, None).otherwise(F.to_date(trimmed, date_format)))
            else:
                self._log_schema_drift("COLUMN_MISSING", column, "Date column not found")
        return df

    def _transform_times(self, df):
        from pyspark.sql import functions as F

        null_values = self.config.get("null_values", ["", "000000"])
        for column, time_format in self.config.get("time_columns", {}).items():
            if column in df.columns:
                condition, trimmed = self._null_condition(F.col(column), null_values)
                df = df.withColumn(column, F.when(condition, None).otherwise(F.to_timestamp(trimmed, time_format)))
            else:
                self._log_schema_drift("COLUMN_MISSING", column, "Time column not found")
        return df

    def _transform_decimals(self, df):
        from pyspark.sql import functions as F
        from pyspark.sql.types import DecimalType

        null_values = self.config.get("null_values", [""])
        for column, dec_info in self.config.get("decimal_columns", {}).items():
            if column not in df.columns:
                self._log_schema_drift("COLUMN_MISSING", column, "Decimal column not found")
                continue
            precision, scale, divide_by_scale = 10, 0, False
            if isinstance(dec_info, dict):
                precision = int(dec_info.get("precision", 10))
                scale = int(dec_info.get("scale", 0))
                divide_by_scale = bool(dec_info.get("divide_by_scale", False))
            elif isinstance(dec_info, str):
                match = re.match(r"DecimalType\((\d+),\s*(\d+)\)", dec_info)
                if match:
                    precision, scale = int(match.group(1)), int(match.group(2))
            condition, trimmed = self._null_condition(F.col(column), null_values)
            decimal_type = DecimalType(precision, scale)
            if divide_by_scale and scale > 0:
                high_precision_type = DecimalType(min(precision + scale, 38), scale)
                value = trimmed.cast(high_precision_type) / (10 ** scale)
            else:
                value = trimmed
            df = df.withColumn(column, F.when(condition, None).otherwise(value.cast(decimal_type)))
        return df

    def _transform_other_types(self, df):
        from pyspark.sql import functions as F

        null_values = self.config.get("null_values", [""])
        mappings = {
            "integer_columns": "int",
            "string_columns": "string",
            "float_columns": "float",
            "boolean_columns": "boolean",
        }
        for key, cast_type in mappings.items():
            for column in self.config.get(key, []):
                if column not in df.columns:
                    self._log_schema_drift("COLUMN_MISSING", column, f"{key} column not found")
                    continue
                condition, trimmed = self._null_condition(F.col(column), null_values)
                value = trimmed if cast_type == "string" else trimmed.cast(cast_type)
                df = df.withColumn(column, F.when(condition, None).otherwise(value))
        return df

    def _apply_transform_specs(self, df):
        from pyspark.sql import functions as F

        for spec in self.config.get("transform_specs", []):
            op = spec.get("operation", "").strip().lower()
            column = spec.get("column")
            target_column = spec.get("target_column", column)
            if column not in df.columns:
                continue
            if op == "hash_column":
                algo = spec.get("algorithm", "sha256").strip().lower()
                df = df.withColumn(target_column, F.md5(F.col(column).cast("string")) if algo == "md5" else F.sha2(F.col(column).cast("string"), 256))
            elif op == "regex_replace":
                df = df.withColumn(
                    target_column,
                    F.regexp_replace(F.col(column), spec.get("pattern", ""), spec.get("replacement", "")),
                )
            elif op == "flatten_json":
                for key in spec.get("keys", []):
                    df = df.withColumn(f"{column}_{key}", F.get_json_object(F.col(column), f"$.{key}"))
        return df

    def _apply_custom_sql_transformations(self, df):
        from pyspark.sql import functions as F

        for column, sql_expr in self.config.get("custom_sql_transformations", {}).items():
            try:
                df = df.withColumn(column, F.expr(sql_expr))
            except Exception as exc:
                logger.warning(f"Failed custom SQL transformation on {column}: {exc}")
        return df

    def _apply_schema_stabilization(self, df):
        from pyspark.sql import functions as F

        for column, target_type in self.config.get("schema_stabilization", {}).items():
            if column in df.columns:
                target_type = target_type.strip().lower()
                if target_type in {"double", "string", "int", "integer", "float", "boolean"}:
                    df = df.withColumn(column, F.col(column).cast("int" if target_type == "integer" else target_type))
        return df

