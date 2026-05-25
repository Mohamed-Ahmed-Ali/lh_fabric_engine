"""Data quality, DLQ, and circuit breaker utilities."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from .exceptions import CircuitBreakerException
from .logging_utils import logger
from .runtime import get_delta_table_class, get_spark
from .utils import is_dataframe_empty, safe_cache, safe_unpersist


class DeadLetterQueue:
    """Route rejected records to sibling Delta DLQ tables."""

    def __init__(self, base_table_path: str, config: Dict):
        self.base_path = base_table_path
        self.dlq_path = f"{base_table_path}_rejected"
        self.config = config
        self.table_name = config.get("name", "unknown")
        self._rejected_count = 0

    def route_rejected_records(self, df_rejected, rule_name: str, batch_id: str, parse_error: Optional[str] = None) -> int:
        from pyspark.sql import functions as F

        if is_dataframe_empty(df_rejected):
            return 0
        count = df_rejected.count()
        self._rejected_count += count
        enriched_df = (
            df_rejected.withColumn("_rejected_by_rule", F.lit(rule_name))
            .withColumn("_rejected_timestamp", F.current_timestamp())
            .withColumn("_source_batch_id", F.lit(batch_id))
            .withColumn("_table_name", F.lit(self.table_name))
        )
        if parse_error:
            enriched_df = enriched_df.withColumn("_raw_payload", F.to_json(F.struct("*"))).withColumn(
                "_parse_error", F.lit(parse_error)
            )
        (
            enriched_df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(self.dlq_path)
        )
        logger.warning(
            f"Routed {count} records to DLQ",
            table=self.table_name,
            dlq_path=self.dlq_path,
            rule=rule_name,
            count=count,
        )
        return count

    def get_rejected_count(self) -> int:
        return self._rejected_count

    def get_dlq_total_count(self) -> int:
        try:
            spark = get_spark()
            DeltaTable = get_delta_table_class()
            if DeltaTable.isDeltaTable(spark, self.dlq_path):
                return spark.read.format("delta").load(self.dlq_path).count()
        except Exception:
            pass
        return 0

    @staticmethod
    def reprocess_records(dlq_path: str, target_pipeline=None, filter_condition: Optional[str] = None) -> int:
        spark = get_spark()
        try:
            df = spark.read.format("delta").load(dlq_path)
            if filter_condition:
                df = df.filter(filter_condition)
            meta_cols = [
                "_rejected_by_rule",
                "_rejected_timestamp",
                "_source_batch_id",
                "_table_name",
                "_raw_payload",
                "_parse_error",
            ]
            for column in meta_cols:
                if column in df.columns:
                    df = df.drop(column)
            count = df.count()
            if count > 0 and target_pipeline is not None and hasattr(target_pipeline, "run"):
                logger.info(f"Prepared {count} records from DLQ for reprocessing", dlq_path=dlq_path)
            return count
        except Exception as exc:
            logger.error(f"DLQ reprocessing failed: {exc}")
            return 0


class CircuitBreaker:
    """Halt processing when rejection percentage exceeds threshold."""

    def __init__(self, config: Dict):
        self.threshold_pct = float(config.get("max_rejection_percentage", 5.0))
        self.table_name = config.get("name", "unknown")
        self.enabled = bool(config.get("enable_circuit_breaker", True))

    def check(self, total_records: int, rejected_records: int) -> None:
        if not self.enabled or total_records == 0:
            return
        rejection_pct = (rejected_records / total_records) * 100
        if rejection_pct > self.threshold_pct:
            error_msg = (
                f"Circuit breaker triggered for {self.table_name}: "
                f"{rejection_pct:.2f}% rejection rate exceeds {self.threshold_pct}% threshold "
                f"({rejected_records}/{total_records} records rejected)"
            )
            logger.error(error_msg)
            raise CircuitBreakerException(error_msg)
        logger.info(
            "Circuit breaker check passed",
            table=self.table_name,
            rejection_pct=round(rejection_pct, 2),
            threshold_pct=self.threshold_pct,
        )

    def get_threshold(self) -> float:
        return self.threshold_pct


class QualityCheckResult:
    """Result object for a single data quality check."""

    def __init__(self, check_type: str, column: str, passed: bool, details: str, timestamp: datetime, df_rejected=None):
        self.check_type = check_type
        self.column = column
        self.passed = passed
        self.details = details
        self.timestamp = timestamp
        self.df_rejected = df_rejected


class DataQualityChecker:
    """Run row-level data quality checks with optional DLQ and circuit breaker."""

    MONITORING_TABLE = "monitoring.data_quality_results"

    def __init__(
        self,
        config: Dict,
        dlq: Optional[DeadLetterQueue] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
        ensure_monitoring_table: bool = True,
    ):
        self.config = config
        self.results: List[QualityCheckResult] = []
        self.dlq = dlq
        self.circuit_breaker = circuit_breaker
        self._total_rejected = 0
        dq_config = self.config.get("data_quality", {})
        self.null_checks = dq_config.get("null_checks", [])
        self.duplicate_check_cols = dq_config.get("duplicate_checks", [])
        self.range_checks = dq_config.get("range_checks", {})
        self.custom_rules = dq_config.get("custom_rules", [])
        if ensure_monitoring_table:
            self._ensure_monitoring_table_exists()

    def _quality_schema(self):
        from pyspark.sql.types import BooleanType, FloatType, LongType, StringType, StructField, StructType, TimestampType

        return StructType(
            [
                StructField("pipeline_id", StringType(), False),
                StructField("execution_id", StringType(), False),
                StructField("table_name", StringType(), False),
                StructField("check_type", StringType(), False),
                StructField("column", StringType(), False),
                StructField("passed", BooleanType(), False),
                StructField("details", StringType(), True),
                StructField("timestamp", TimestampType(), False),
                StructField("record_count", LongType(), False),
                StructField("failure_count", LongType(), False),
                StructField("success_percentage", FloatType(), True),
                StructField("failure_percentage", FloatType(), True),
            ]
        )

    def _ensure_monitoring_table_exists(self) -> None:
        try:
            spark = get_spark()
            spark.sql("CREATE SCHEMA IF NOT EXISTS monitoring")
            if not spark.catalog.tableExists(self.MONITORING_TABLE):
                spark.createDataFrame([], self._quality_schema()).write.format("delta").mode("overwrite").saveAsTable(
                    self.MONITORING_TABLE
                )
        except Exception as exc:
            logger.warning(f"Could not ensure monitoring table exists: {exc}")

    def check_data_quality(self, df, pipeline_id: str, batch_id: Optional[str] = None) -> Tuple[bool, object]:
        self.results = []
        self._total_rejected = 0
        if is_dataframe_empty(df):
            logger.warning("Skipping DQ checks: DataFrame is empty.")
            return True, df

        batch_id = batch_id or f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        cached_df = safe_cache(df)
        total_records = cached_df.count()
        try:
            df_clean = self._run_all_checks(cached_df, batch_id)
            self._run_enhanced_gx_validation(cached_df)
            self._save_quality_results(pipeline_id, total_records)
            if self.circuit_breaker:
                self.circuit_breaker.check(total_records, self._total_rejected)
            passed = all(result.passed for result in self.results)
            severity = self.config.get("dq_severity", "FAIL").strip().upper()
            if not passed and severity == "FAIL":
                return False, df_clean
            return True, df_clean
        finally:
            safe_unpersist(cached_df)

    def _run_all_checks(self, df, batch_id: str):
        df = self._check_nulls_with_dlq(df, batch_id)
        df = self._check_duplicates_with_dlq(df, batch_id)
        df = self._check_ranges_with_dlq(df, batch_id)
        df = self._check_custom_rules_with_dlq(df, batch_id)
        return df

    def _check_nulls_with_dlq(self, df, batch_id: str):
        from pyspark.sql import functions as F

        for column in self.null_checks:
            if column not in df.columns:
                continue
            rejected = df.filter(F.col(column).isNull())
            count = rejected.count()
            self.results.append(QualityCheckResult("null_check", column, count == 0, f"Found {count} null value(s)", datetime.now()))
            if count and self.dlq:
                self._total_rejected += self.dlq.route_rejected_records(rejected, f"null_check_{column}", batch_id)
                df = df.filter(F.col(column).isNotNull())
        return df

    def _check_duplicates_with_dlq(self, df, batch_id: str):
        from pyspark.sql import Window, functions as F

        cols = [column for column in self.duplicate_check_cols if column in df.columns]
        if not cols:
            return df
        sort_cols = [F.col(c) for c in df.columns if c not in cols]
        window_spec = Window.partitionBy(*cols).orderBy(*sort_cols) if sort_cols else Window.partitionBy(*cols).orderBy(F.lit(1))
        with_rownum = df.withColumn("_dup_rownum", F.row_number().over(window_spec))
        rejected = with_rownum.filter(F.col("_dup_rownum") > 1).drop("_dup_rownum")
        count = rejected.count()
        self.results.append(QualityCheckResult("duplicate_check", ",".join(cols), count == 0, f"Found {count} duplicate record(s)", datetime.now()))
        if count and self.dlq:
            self._total_rejected += self.dlq.route_rejected_records(rejected, f"duplicate_check_{','.join(cols)}", batch_id)
        return with_rownum.filter(F.col("_dup_rownum") == 1).drop("_dup_rownum")

    def _check_ranges_with_dlq(self, df, batch_id: str):
        from pyspark.sql import functions as F

        for column, info in self.range_checks.items():
            if column not in df.columns:
                continue
            min_val, max_val = info.get("min"), info.get("max")
            condition = F.col(column).between(min_val, max_val)
            rejected = df.filter(~condition & F.col(column).isNotNull())
            count = rejected.count()
            self.results.append(
                QualityCheckResult("range_check", column, count == 0, f"Found {count} value(s) outside [{min_val}, {max_val}]", datetime.now())
            )
            if count and self.dlq:
                self._total_rejected += self.dlq.route_rejected_records(rejected, f"range_check_{column}", batch_id)
                df = df.filter(condition | F.col(column).isNull())
        return df

    def _check_custom_rules_with_dlq(self, df, batch_id: str):
        from pyspark.sql import functions as F

        for rule in self.custom_rules:
            rule_name = rule.get("name", "Unnamed Rule")
            condition_str = rule.get("condition", "")
            route_to_dlq = rule.get("route_to_dlq", True)
            if not condition_str:
                continue
            try:
                condition = F.expr(condition_str)
                # Treat false and null conditions as rejected. This is safer than
                # only filtering on NOT condition under SQL three-valued logic.
                rejected = df.filter(~F.coalesce(condition.cast("boolean"), F.lit(False)))
                count = rejected.count()
                self.results.append(QualityCheckResult("custom_rule", rule_name, count == 0, f"Found {count} rule violations", datetime.now()))
                if count and self.dlq and route_to_dlq:
                    self._total_rejected += self.dlq.route_rejected_records(rejected, f"custom_rule_{rule_name}", batch_id)
                    df = df.filter(F.coalesce(condition.cast("boolean"), F.lit(False)))
            except Exception as exc:
                logger.warning(f"Custom rule validation '{rule_name}' failed to run: {exc}")
        return df

    def _run_enhanced_gx_validation(self, df) -> None:
        expectations = self.config.get("great_expectations", {}).get("expectations", [])
        if expectations:
            self.results.extend(EnhancedGXValidator().validate(df, expectations))

    def _save_quality_results(self, pipeline_id: str, total_records: int) -> None:
        if not self.results:
            return
        spark = get_spark()
        table_name = self.config.get("name", "unknown")
        rows = []
        for result in self.results:
            fail_count = self._parse_failure_count(result.details)
            fail_pct = (fail_count / total_records * 100) if total_records > 0 else 0
            rows.append(
                (
                    pipeline_id,
                    pipeline_id,
                    table_name,
                    result.check_type,
                    result.column,
                    result.passed,
                    result.details,
                    result.timestamp,
                    total_records,
                    fail_count,
                    100.0 - fail_pct,
                    fail_pct,
                )
            )
        try:
            spark.createDataFrame(rows, self._quality_schema()).write.format("delta").mode("append").option(
                "mergeSchema", "true"
            ).saveAsTable(self.MONITORING_TABLE)
        except Exception as exc:
            logger.warning(f"Could not write quality metrics to monitoring table: {exc}")

    def _parse_failure_count(self, details: str) -> int:
        try:
            match = re.search(r"\d+", details)
            return int(match.group()) if match else 0
        except Exception:
            return 0

    def get_total_rejected(self) -> int:
        return self._total_rejected


class EnhancedGXValidator:
    """Great Expectations-style validation without requiring the GX package."""

    SUPPORTED_EXPECTATIONS = {
        "expect_column_values_to_not_be_null": "_check_not_null",
        "expect_column_values_to_be_in_set": "_check_in_set",
        "expect_column_values_to_be_unique": "_check_unique",
        "expect_column_values_to_match_regex": "_check_regex",
        "expect_column_values_to_be_between": "_check_between",
        "expect_column_mean_to_be_between": "_check_mean_between",
        "expect_table_row_count_to_be_between": "_check_row_count",
        "expect_column_value_lengths_to_be_between": "_check_length_between",
        "expect_column_distinct_values_to_be_in_set": "_check_distinct_in_set",
    }

    def validate(self, df, expectations: List[Dict]) -> List[QualityCheckResult]:
        results: List[QualityCheckResult] = []
        for expectation in expectations:
            exp_type = expectation.get("expectation_type")
            kwargs = expectation.get("kwargs", {})
            method_name = self.SUPPORTED_EXPECTATIONS.get(exp_type)
            if not method_name:
                logger.warning(f"Unsupported expectation type: {exp_type}")
                continue
            results.append(getattr(self, method_name)(df, kwargs))
        return results

    def _check_not_null(self, df, kwargs: Dict) -> QualityCheckResult:
        from pyspark.sql import functions as F

        column = kwargs.get("column")
        if column not in df.columns:
            return QualityCheckResult("gx_not_null", column, False, f"Column {column} not found", datetime.now())
        count = df.filter(F.col(column).isNull()).count()
        return QualityCheckResult("gx_not_null", column, count == 0, f"[GX] Null count: {count}", datetime.now())

    def _check_in_set(self, df, kwargs: Dict) -> QualityCheckResult:
        from pyspark.sql import functions as F

        column = kwargs.get("column")
        value_set = kwargs.get("value_set", [])
        if column not in df.columns:
            return QualityCheckResult("gx_in_set", column, False, f"Column {column} not found", datetime.now())
        count = df.filter(~F.col(column).isin(value_set) & F.col(column).isNotNull()).count()
        return QualityCheckResult("gx_in_set", column, count == 0, f"[GX] Invalid count: {count}", datetime.now())

    def _check_unique(self, df, kwargs: Dict) -> QualityCheckResult:
        column = kwargs.get("column")
        if column not in df.columns:
            return QualityCheckResult("gx_unique", column, False, f"Column {column} not found", datetime.now())
        total = df.count()
        distinct = df.select(column).distinct().count()
        count = total - distinct
        return QualityCheckResult("gx_unique", column, count == 0, f"[GX] Duplicate count: {count}", datetime.now())

    def _check_regex(self, df, kwargs: Dict) -> QualityCheckResult:
        from pyspark.sql import functions as F

        column = kwargs.get("column")
        regex = kwargs.get("regex")
        if column not in df.columns:
            return QualityCheckResult("gx_regex", column, False, f"Column {column} not found", datetime.now())
        count = df.filter(~F.col(column).rlike(regex) & F.col(column).isNotNull()).count()
        return QualityCheckResult("gx_regex", column, count == 0, f"[GX] Regex mismatch count: {count}", datetime.now())

    def _check_between(self, df, kwargs: Dict) -> QualityCheckResult:
        from pyspark.sql import functions as F

        column = kwargs.get("column")
        min_val = kwargs.get("min_value")
        max_val = kwargs.get("max_value")
        if column not in df.columns:
            return QualityCheckResult("gx_between", column, False, f"Column {column} not found", datetime.now())
        count = df.filter((F.col(column) < min_val) | (F.col(column) > max_val)).count()
        return QualityCheckResult("gx_between", column, count == 0, f"[GX] Out of range count: {count}", datetime.now())

    def _check_mean_between(self, df, kwargs: Dict) -> QualityCheckResult:
        from pyspark.sql import functions as F

        column = kwargs.get("column")
        min_val = kwargs.get("min_value")
        max_val = kwargs.get("max_value")
        if column not in df.columns:
            return QualityCheckResult("gx_mean_between", column, False, f"Column {column} not found", datetime.now())
        mean_val = df.select(F.mean(column)).first()[0]
        passed = min_val <= mean_val <= max_val if mean_val is not None else False
        return QualityCheckResult("gx_mean_between", column, passed, f"[GX] Mean: {mean_val}", datetime.now())

    def _check_row_count(self, df, kwargs: Dict) -> QualityCheckResult:
        min_val = kwargs.get("min_value", 0)
        max_val = kwargs.get("max_value", float("inf"))
        count = df.count()
        return QualityCheckResult("gx_row_count", "TABLE", min_val <= count <= max_val, f"[GX] Row count: {count}", datetime.now())

    def _check_length_between(self, df, kwargs: Dict) -> QualityCheckResult:
        from pyspark.sql import functions as F

        column = kwargs.get("column")
        min_len = kwargs.get("min_value", 0)
        max_len = kwargs.get("max_value", 999999)
        if column not in df.columns:
            return QualityCheckResult("gx_length", column, False, f"Column {column} not found", datetime.now())
        count = df.filter((F.length(F.col(column)) < min_len) | (F.length(F.col(column)) > max_len)).count()
        return QualityCheckResult("gx_length", column, count == 0, f"[GX] Invalid length count: {count}", datetime.now())

    def _check_distinct_in_set(self, df, kwargs: Dict) -> QualityCheckResult:
        from pyspark.sql import functions as F

        column = kwargs.get("column")
        value_set = set(kwargs.get("value_set", []))
        if column not in df.columns:
            return QualityCheckResult("gx_distinct_set", column, False, f"Column {column} not found", datetime.now())
        invalid_count = df.select(column).distinct().filter(F.col(column).isNotNull() & ~F.col(column).isin(list(value_set))).count()
        return QualityCheckResult(
            "gx_distinct_set",
            column,
            invalid_count == 0,
            f"[GX] Invalid distinct count: {invalid_count}",
            datetime.now(),
        )

