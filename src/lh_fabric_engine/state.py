"""Watermark state management."""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from .logging_utils import logger
from .runtime import get_delta_table_class, get_spark


class WatermarkManager:
    """Manage incremental load watermarks with rollback history."""

    def __init__(self, state_table_path: str = "Tables/sys_watermark_log", ensure_table: bool = True):
        self.state_path = state_table_path
        if ensure_table:
            self._ensure_table_exists()

    def _schema(self):
        from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

        return StructType(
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

    def _ensure_table_exists(self) -> None:
        try:
            spark = get_spark()
            DeltaTable = get_delta_table_class()
            if not DeltaTable.isDeltaTable(spark, self.state_path):
                spark.createDataFrame([], self._schema()).write.format("delta").mode("overwrite").save(self.state_path)
                logger.info(f"Created watermark state table at: {self.state_path}")
        except Exception as exc:
            logger.warning(f"Could not create watermark table: {exc}")

    def get_watermark(self, table_name: str, watermark_column: Optional[str] = None) -> Optional[str]:
        from pyspark.sql import functions as F

        try:
            spark = get_spark()
            df = spark.read.format("delta").load(self.state_path)
            filtered = df.filter((F.col("table_name") == table_name) & (F.col("status").isin("SUCCESS", "ROLLBACK")))
            if watermark_column:
                filtered = filtered.filter(F.col("watermark_column") == watermark_column)
            result = filtered.orderBy(F.col("updated_at").desc()).first()
            return result["watermark_value"] if result else None
        except Exception as exc:
            logger.warning(f"Failed to get watermark for {table_name}: {exc}")
            return None

    def set_watermark(
        self,
        table_name: str,
        watermark_value: str,
        batch_id: str,
        watermark_column: Optional[str] = None,
        records_processed: Optional[int] = None,
        status: str = "SUCCESS",
        fail_on_error: bool = False,
    ) -> None:
        try:
            spark = get_spark()
            row = spark.createDataFrame(
                [(table_name, watermark_column, watermark_value, batch_id, records_processed, datetime.now(), status)],
                self._schema(),
            )
            row.write.format("delta").mode("append").save(self.state_path)
            logger.info(f"Set watermark for {table_name}", watermark=watermark_value, batch_id=batch_id)
        except Exception as exc:
            logger.warning(f"Failed to set watermark: {exc}")
            if fail_on_error:
                raise

    def rollback_watermark(self, table_name: str, to_batch_id: str) -> bool:
        from pyspark.sql import functions as F

        try:
            spark = get_spark()
            target = (
                spark.read.format("delta")
                .load(self.state_path)
                .filter((F.col("table_name") == table_name) & (F.col("batch_id") == to_batch_id))
                .first()
            )
            if target:
                self.set_watermark(
                    table_name=table_name,
                    watermark_value=target["watermark_value"],
                    batch_id=f"rollback_{to_batch_id}_{datetime.now().strftime('%Y%m%d%H%M%S')}",
                    watermark_column=target["watermark_column"],
                    status="ROLLBACK",
                )
                return True
        except Exception as exc:
            logger.error(f"Watermark rollback failed: {exc}")
        return False

    def get_watermark_history(self, table_name: str, limit: int = 10):
        from pyspark.sql import functions as F

        try:
            spark = get_spark()
            return (
                spark.read.format("delta")
                .load(self.state_path)
                .filter(F.col("table_name") == table_name)
                .orderBy(F.col("updated_at").desc())
                .limit(limit)
            )
        except Exception:
            spark = get_spark()
            return spark.createDataFrame([], self._schema())

