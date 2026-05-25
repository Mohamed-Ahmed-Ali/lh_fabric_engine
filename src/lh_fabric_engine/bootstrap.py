"""DDL bootstrap entry points for the framework."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .config_loader import discover_data_product_payloads
from .logging_utils import logger
from .runtime import get_delta_table_class, get_spark


def check_table_exists(path: str) -> bool:
    """Return whether a Delta table exists at ``path``."""

    try:
        DeltaTable = get_delta_table_class()
        return bool(DeltaTable.isDeltaTable(get_spark(), path))
    except Exception:
        return False


def set_permanent_history(
    target_path: str,
    table_name: str,
    log_retention: str = "interval 36500 days",
    deleted_retention: str = "interval 7 days",
) -> None:
    """Set Delta history and deleted-file retention properties."""

    spark = get_spark()
    try:
        spark.sql(
            f"""
            ALTER TABLE delta.`{target_path}`
            SET TBLPROPERTIES (
                'delta.logRetentionDuration' = '{log_retention}',
                'delta.deletedFileRetentionDuration' = '{deleted_retention}'
            )
            """
        )
        logger.info(
            f"Set retention properties for {table_name}",
            logRetention=log_retention,
            deletedRetention=deleted_retention,
        )
    except Exception as exc:
        logger.warning(f"Could not set retention properties for {table_name}: {exc}")


def _schema_from_ddl(ddl_schema_str: str):
    from pyspark.sql.types import StructType

    try:
        return StructType.fromDDL(ddl_schema_str)
    except Exception as exc:
        raise ValueError(f"Invalid DDL schema: {exc}") from exc


def bootstrap_delta_table(tbl_config: Dict[str, Any], enable_cdf: Optional[bool] = None) -> bool:
    """Create an empty Delta table from a table configuration.

    Returns ``True`` when a new table is created and ``False`` when skipped or
    already present.
    """

    spark = get_spark()
    name = tbl_config["name"]
    target_path = tbl_config["target_table"]
    ddl_schema_str = tbl_config.get("ddl", "").strip()
    log_retention = tbl_config.get("log_retention_duration", "interval 36500 days")
    deleted_retention = tbl_config.get("deleted_file_retention_duration", "interval 7 days")
    enable_cdf = tbl_config.get("enable_cdf", True) if enable_cdf is None else enable_cdf

    if not ddl_schema_str:
        logger.warning(f"Skipping table '{name}': No DDL schema found in configuration.")
        return False

    if check_table_exists(target_path):
        logger.info(f"Table '{name}' already exists at: {target_path}. Ensuring retention properties are set.")
        set_permanent_history(target_path, name, log_retention, deleted_retention)
        return False

    logger.info(f"Bootstrapping new empty Delta table: {name} at {target_path}")
    try:
        schema = _schema_from_ddl(ddl_schema_str)
    except ValueError as exc:
        logger.error(f"Failed to parse DDL for table '{name}': {exc}")
        logger.error(f"DDL string was: {ddl_schema_str[:200]}..." if len(ddl_schema_str) > 200 else f"DDL string was: {ddl_schema_str}")
        raise

    writer = (
        spark.createDataFrame([], schema)
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("delta.enableChangeDataFeed", str(enable_cdf).lower())
    )
    partitions = tbl_config.get("partition_columns", [])
    if partitions:
        writer = writer.partitionBy(*partitions)
    writer.save(target_path)
    set_permanent_history(target_path, name, log_retention, deleted_retention)
    logger.info(f"Delta table '{name}' initialized successfully with CDF={enable_cdf}.")
    return True


def bootstrap_system_tables() -> Dict[str, bool]:
    """Create framework system tables for logs, watermarks, and DQ metrics."""

    from pyspark.sql.types import BooleanType, FloatType, LongType, StringType, StructField, StructType, TimestampType

    spark = get_spark()
    created = {
        "sys_watermark_log": False,
        "sys_pipeline_logs": False,
        "monitoring.data_quality_results": False,
    }

    watermark_schema = StructType(
        [
            StructField("table_name", StringType(), False),
            StructField("watermark_column", StringType(), True),
            StructField("watermark_value", StringType(), False),
            StructField("batch_id", StringType(), False),
            StructField("records_processed", LongType(), True),
            StructField("updated_at", TimestampType(), False),
            StructField("status", StringType(), False),
        ]
    )
    if not check_table_exists("Tables/sys_watermark_log"):
        spark.createDataFrame([], watermark_schema).write.format("delta").mode("overwrite").save("Tables/sys_watermark_log")
        created["sys_watermark_log"] = True

    pipeline_log_schema = StructType(
        [
            StructField("pipeline_id", StringType(), False),
            StructField("table_name", StringType(), True),
            StructField("timestamp", StringType(), False),
            StructField("level", StringType(), False),
            StructField("message", StringType(), False),
            StructField("context_json", StringType(), True),
        ]
    )
    if not check_table_exists("Tables/sys_pipeline_logs"):
        spark.createDataFrame([], pipeline_log_schema).write.format("delta").mode("overwrite").save("Tables/sys_pipeline_logs")
        created["sys_pipeline_logs"] = True

    quality_schema = StructType(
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
    try:
        spark.sql("CREATE SCHEMA IF NOT EXISTS monitoring")
        if not spark.catalog.tableExists("monitoring.data_quality_results"):
            spark.createDataFrame([], quality_schema).write.format("delta").mode("overwrite").saveAsTable(
                "monitoring.data_quality_results"
            )
            created["monitoring.data_quality_results"] = True
    except Exception as exc:
        logger.warning(f"Could not create monitoring.data_quality_results table: {exc}")
        fallback = "Tables/monitoring/data_quality_results"
        if not check_table_exists(fallback):
            spark.createDataFrame([], quality_schema).write.format("delta").mode("overwrite").save(fallback)
            created["monitoring.data_quality_results"] = True

    logger.info("System tables bootstrap completed.", created=created)
    return created


def bootstrap_data_product_payload(payload: Dict[str, Any]) -> Dict[str, int]:
    """Bootstrap all enabled foundational tables from a data product payload."""

    summary = {"processed": 0, "created": 0, "skipped": 0}
    classification = payload.get("classification", "foundational").strip().lower()
    if classification != "foundational":
        logger.info(f"Skipping direct DDL bootstrap for analytical data product '{payload.get('data_product_name', 'Unknown')}'.")
        return summary

    for tbl_config in payload.get("INGESTION_TABLES", []):
        if not tbl_config.get("enabled", True):
            continue
        summary["processed"] += 1
        if bootstrap_delta_table(tbl_config, enable_cdf=tbl_config.get("enable_cdf", True)):
            summary["created"] += 1
        else:
            summary["skipped"] += 1
    return summary


def run_ddl_bootstrap(
    data_product_config_path: str = "",
    config_dir: Optional[str] = None,
    include_system_tables: bool = True,
    timeout_seconds: int = 120,
) -> Dict[str, Any]:
    """Framework entry point equivalent to ``DDL/FW_DDL_Bootstrap.ipynb``."""

    logger.info("Starting Lakehouse DDL Bootstrap Process...")
    result: Dict[str, Any] = {
        "system_tables": {},
        "data_products": 0,
        "tables_processed": 0,
        "tables_created": 0,
        "tables_skipped": 0,
    }
    if include_system_tables:
        result["system_tables"] = bootstrap_system_tables()

    payloads = discover_data_product_payloads(
        data_product_config_path=data_product_config_path,
        config_dir=config_dir,
        timeout_seconds=timeout_seconds,
    )
    for payload in payloads:
        result["data_products"] += 1
        summary = bootstrap_data_product_payload(payload)
        result["tables_processed"] += summary["processed"]
        result["tables_created"] += summary["created"]
        result["tables_skipped"] += summary["skipped"]

    logger.info("DDL Lakehouse Bootstrap Process Completed Successfully!", result=result)
    return result

