"""High-level pipeline classes."""

from __future__ import annotations

import traceback
import uuid
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Dict, List, Tuple, Optional

from .cdc import CDCDataFilter
from .config import ConfigValidator
from .delta import DeltaUpsertHandler
from .exceptions import CircuitBreakerException
from .logging_utils import logger, pipeline_operation
from .quality import CircuitBreaker, DataQualityChecker, DeadLetterQueue
from .reconciliation import DataReconciliator
from .runtime import get_delta_table_class, get_spark
from .state import WatermarkManager
from .transform import DataTransformer
from .utils import is_dataframe_empty


class BasePipeline(ABC):
    """Abstract base class for framework pipeline implementations."""

    def __init__(self, config: Dict):
        self.config = config
        self.errors: List[str] = []
        self.pipeline_id = f"pipeline_{uuid.uuid4().hex}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        self.batch_id = f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
        self._init_enterprise_components()
        self._validate_config()

    def _init_enterprise_components(self) -> None:
        target_path = self.config.get("target_table", "")
        self.dlq = DeadLetterQueue(target_path, self.config) if self.config.get("enable_dlq", True) and target_path else None
        self.circuit_breaker = CircuitBreaker(self.config) if self.config.get("enable_circuit_breaker", True) else None
        self.watermark_manager = WatermarkManager() if self.config.get("enable_watermark_tracking", False) else None
        dq_enabled = self.config.get("perform_data_quality_checks", False) or bool(self.config.get("data_quality")) or bool(self.config.get("great_expectations"))
        self.dq_checker = (
            DataQualityChecker(self.config, dlq=self.dlq, circuit_breaker=self.circuit_breaker)
            if dq_enabled
            else None
        )
        self.transformer = DataTransformer(self.config)
        self.upsert_handler = DeltaUpsertHandler(self.config)

    def _validate_config(self) -> None:
        for issue in ConfigValidator.validate_full(self.config):
            if issue.startswith("CRITICAL"):
                self.errors.append(issue)
                logger.error(issue, table=self.config.get("name"))
            else:
                logger.warning(issue, table=self.config.get("name"))

    @abstractmethod
    def run(self) -> List[str]:
        """Execute the pipeline and return error messages."""

    def _read_source(self):
        spark = get_spark()
        source = self.config["source_table"]
        source_format = self.config.get("source_format", "delta").strip().lower()
        reader = spark.read.format(source_format)
        for key, value in self.config.get("source_options", {}).items():
            reader = reader.option(key, str(value))
        return reader.load(source)

    def _run_dq_checks(self, df) -> Tuple[bool, object]:
        if not self.config.get("perform_data_quality_checks", False) or self.dq_checker is None:
            return True, df
        return self.dq_checker.check_data_quality(df, self.pipeline_id, self.batch_id)

    def _run_reconciliation(self, df, target_path: str) -> None:
        if self.config.get("enable_reconciliation", False):
            recon_results = DataReconciliator(self.config).reconcile(df, target_path)
            logger.info("Data reconciliation check completed", table=self.config.get("name"), reconciliation=recon_results)

    def _log_completion(self, table_name: str, status: str = "SUCCESS") -> None:
        logger.info(f"Pipeline completed for {table_name}: {status}", pipeline_id=self.pipeline_id, batch_id=self.batch_id)
        logger.flush_telemetry(self.pipeline_id, table_name)


class CDCPipeline(BasePipeline):
    """CDC or snapshot merge pipeline."""

    def __init__(self, config: Dict, custom_transformations: Optional[Dict] = None):
        ConfigValidator.validate(config, ConfigValidator.required_keys_for(config.get("pipeline_type", "cdc")))
        super().__init__(config)
        self.cdc_filter = CDCDataFilter(config, watermark_manager=self.watermark_manager)
        self.custom_transformations = custom_transformations or {}

    def _ensure_cdf_enabled(self, path: str) -> None:
        try:
            spark = get_spark()
            DeltaTable = get_delta_table_class()
            if DeltaTable.isDeltaTable(spark, path):
                spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
        except Exception as exc:
            logger.warning(f"Could not automatically enable Change Data Feed on source {path}: {exc}")

    def run(self) -> List[str]:
        table_name = self.config["name"]
        source = self.config["source_table"]
        target = self.config["target_table"]
        keys = self.config["key_columns"]
        pipeline_type = self.config.get("pipeline_type", "cdc").strip().lower()
        with pipeline_operation("CDC Pipeline", self.pipeline_id, table_name):
            try:
                if self.errors:
                    return self.errors
                if pipeline_type == "cdc":
                    self._ensure_cdf_enabled(source)
                    try:
                        raw_cdf_df = self.cdc_filter.read_cdf_feed(source, self.cdc_filter.get_starting_timestamp(target))
                        df_updates, df_deletes = self.cdc_filter.deduplicate_cdf(raw_cdf_df, keys)
                    except Exception as exc:
                        logger.warning(f"CDC read failed: {exc}. Falling back to source read and SAP RECORDMODE detection.")
                        df_updates, df_deletes = self.cdc_filter.detect_sap_recordmode(self._read_source())
                elif pipeline_type == "delta_merge":
                    df_updates, df_deletes = self.cdc_filter.detect_sap_recordmode(self._read_source())
                else:
                    raise ValueError(f"Unsupported pipeline_type: {pipeline_type}")

                dq_passed, df_clean = self._run_dq_checks(df_updates)
                if not dq_passed:
                    self.errors.append(f"Table {table_name} processing skipped: Data Quality validation failed.")
                    self._log_completion(table_name, "DQ_FAILED")
                    return self.errors
                if table_name in self.custom_transformations:
                    for column, func in self.custom_transformations[table_name].items():
                        df_clean = func(df_clean, column)
                transformed = self.transformer.transform(df_clean)
                self.upsert_handler.upsert(transformed, target, keys)
                if str(self.config.get("enable_cdc_deletes", False)).strip().lower() == "true" and not is_dataframe_empty(df_deletes):
                    self.upsert_handler.delete(df_deletes, target, keys)
                records_processed = transformed.count() if not is_dataframe_empty(transformed) else 0
                self.cdc_filter.update_watermark(transformed, self.batch_id, records_processed)
                self._run_reconciliation(transformed, target)
                self._log_completion(table_name)
            except CircuitBreakerException as exc:
                self.errors.append(f"Circuit breaker tripped for {table_name}: {exc}")
                self._log_completion(table_name, "CIRCUIT_BREAKER")
            except Exception as exc:
                self.errors.append(f"Pipeline failed on {table_name}: {exc}")
                logger.error(str(exc), traceback=traceback.format_exc())
                self._log_completion(table_name, "FAILED")
            finally:
                self.cdc_filter.cleanup()
        return self.errors


class OverWritePipeline(BasePipeline):
    """Full overwrite pipeline."""

    def __init__(self, config: Dict, custom_transformations: Dict = None):
        ConfigValidator.validate(config, ConfigValidator.required_keys_for("overwrite"))
        super().__init__(config)
        self.custom_transformations = custom_transformations or {}

    def run(self) -> List[str]:
        table_name = self.config["name"]
        target = self.config["target_table"]
        with pipeline_operation("Overwrite Pipeline", self.pipeline_id, table_name):
            try:
                if self.errors:
                    return self.errors
                df = self._read_source()
                dq_passed, df_clean = self._run_dq_checks(df)
                if not dq_passed:
                    self.errors.append(f"Table {table_name} skipped: Data Quality checks failed.")
                    self._log_completion(table_name, "DQ_FAILED")
                    return self.errors
                if table_name in self.custom_transformations:
                    for column, func in self.custom_transformations[table_name].items():
                        df_clean = func(df_clean, column)
                transformed = self.transformer.transform(df_clean)
                writer = (
                    transformed.write.format("delta")
                    .mode("overwrite")
                    .option("mergeSchema", "true")
                    .option("delta.enableChangeDataFeed", str(self.config.get("enable_cdf", True)).lower())
                )
                partitions = [column for column in self.config.get("partition_columns", []) if column in transformed.columns]
                if partitions:
                    writer = writer.partitionBy(*partitions)
                writer.save(target)
                if self.config.get("optimize_on_write", True):
                    self.upsert_handler._optimize_table(target)
                self._run_reconciliation(transformed, target)
                self._log_completion(table_name)
            except CircuitBreakerException as exc:
                self.errors.append(f"Circuit breaker tripped for {table_name}: {exc}")
                self._log_completion(table_name, "CIRCUIT_BREAKER")
            except Exception as exc:
                self.errors.append(f"Overwrite Pipeline failed on {table_name}: {exc}")
                logger.error(str(exc), traceback=traceback.format_exc())
                self._log_completion(table_name, "FAILED")
        return self.errors


class GoldPipeline(BasePipeline):
    """SQL materialization pipeline for analytical tables."""

    def __init__(self, config: Dict):
        ConfigValidator.validate(config, ConfigValidator.required_keys_for("gold"))
        super().__init__(config)
        self.broadcast_threshold_mb = config.get("broadcast_threshold_mb", 100)

    def _add_broadcast_hints(self, sql: str, small_tables: List[str]) -> str:
        import re

        modified = sql
        for table in small_tables:
            modified = re.sub(rf"(FROM\s+)({re.escape(table)})(\s)", rf"\1/*+ BROADCAST({table}) */ \2\3", modified, flags=re.IGNORECASE)
            modified = re.sub(rf"(JOIN\s+)({re.escape(table)})(\s)", rf"\1/*+ BROADCAST({table}) */ \2\3", modified, flags=re.IGNORECASE)
        return modified

    def _detect_small_tables(self, sql: str) -> List[str]:
        import re

        if self.config.get("broadcast_tables", []):
            return self.config["broadcast_tables"]
        if not self.config.get("auto_detect_broadcast", False):
            return []
        spark = get_spark()
        small_tables: List[str] = []
        for table in set(re.findall(r"(?:FROM|JOIN)\s+([a-zA-Z_][a-zA-Z0-9_.]*)", sql, re.IGNORECASE)):
            try:
                size_row = spark.sql(f"DESCRIBE DETAIL {table}").select("sizeInBytes").first()
                if size_row and size_row[0] and size_row[0] / (1024 * 1024) < self.broadcast_threshold_mb:
                    small_tables.append(table)
            except Exception:
                pass
        return small_tables

    def run(self) -> List[str]:
        view_name = self.config["name"]
        target_schema = self.config["target_schema"]
        target_table = self.config["target_table"]
        with pipeline_operation("Gold Pipeline", self.pipeline_id, view_name):
            try:
                if self.errors:
                    return self.errors
                spark = get_spark()
                query = self._add_broadcast_hints(self.config["sql"], self._detect_small_tables(self.config["sql"]))
                compiled_df = spark.sql(query)
                dq_passed, compiled_df = self._run_dq_checks(compiled_df)
                if not dq_passed:
                    self.errors.append(f"Gold view {view_name} skipped: Data Quality checks failed.")
                    self._log_completion(view_name, "DQ_FAILED")
                    return self.errors
                full_target_name = f"{target_schema}.{target_table}"
                writer = compiled_df.write.format("delta").mode("overwrite").option("mergeSchema", "true")
                partitions = [column for column in self.config.get("partition_columns", []) if column in compiled_df.columns]
                if partitions:
                    writer = writer.partitionBy(*partitions)
                writer.saveAsTable(full_target_name)
                zorder_cols = self.config.get("optimize_zorder", [])
                if zorder_cols:
                    try:
                        spark.sql(f"OPTIMIZE {full_target_name} ZORDER BY ({', '.join(zorder_cols)})")
                    except Exception as exc:
                        logger.warning(f"OPTIMIZE ZORDER skipped: {exc}")
                if self.config.get("create_view", False):
                    spark.sql(f"CREATE OR REPLACE VIEW {target_schema}.vw_{target_table} AS SELECT * FROM {full_target_name}")
                self._log_completion(view_name)
            except CircuitBreakerException as exc:
                self.errors.append(f"Circuit breaker tripped for {view_name}: {exc}")
                self._log_completion(view_name, "CIRCUIT_BREAKER")
            except Exception as exc:
                self.errors.append(f"Gold view compilation failed on {view_name}: {exc}")
                logger.error(str(exc), traceback=traceback.format_exc())
                self._log_completion(view_name, "FAILED")
        return self.errors


class PipelineFactory:
    """Create pipeline instances by configured pipeline type."""

    _registry: Dict[str, type] = {}

    @classmethod
    def register(cls, pipeline_type: str, pipeline_class: type) -> None:
        cls._registry[pipeline_type.strip().lower()] = pipeline_class

    @classmethod
    def create(cls, config: Dict, custom_transformations: Optional[Dict] = None) -> BasePipeline:
        pipeline_type = config.get("pipeline_type", "overwrite").strip().lower()
        if pipeline_type not in cls._registry:
            raise ValueError(f"Unknown pipeline type: {pipeline_type}. Available: {list(cls._registry.keys())}")
        pipeline_class = cls._registry[pipeline_type]
        import inspect
        sig = inspect.signature(pipeline_class.__init__)
        if "custom_transformations" in sig.parameters:
            return pipeline_class(config, custom_transformations=custom_transformations)
        return pipeline_class(config)

    @classmethod
    def list_types(cls) -> List[str]:
        return list(cls._registry.keys())


PipelineFactory.register("cdc", CDCPipeline)
PipelineFactory.register("delta_merge", CDCPipeline)
PipelineFactory.register("overwrite", OverWritePipeline)
PipelineFactory.register("gold", GoldPipeline)

