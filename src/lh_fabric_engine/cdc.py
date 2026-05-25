"""Change Data Feed reading and deduplication helpers."""

from __future__ import annotations

from datetime import timedelta
from typing import Dict, List, Optional, Tuple

from .logging_utils import logger
from .runtime import get_delta_table_class, get_spark
from .state import WatermarkManager
from .utils import safe_unpersist


class CDCDataFilter:
    """Read CDF, deduplicate changes, and split update/delete records."""

    def __init__(self, config: Dict, watermark_manager: Optional[WatermarkManager] = None):
        self.config = config
        self.watermark_manager = watermark_manager
        self._cached_df = None

    def get_starting_timestamp(self, target_path: str) -> str:
        table_name = self.config.get("name", "unknown")
        watermark_col = self.config.get("cdc_timestamp_column", "_commit_timestamp")
        if self.watermark_manager:
            saved = self.watermark_manager.get_watermark(table_name, watermark_col)
            if saved:
                return saved
        max_timestamp = "1970-01-01T00:00:00Z"
        try:
            spark = get_spark()
            DeltaTable = get_delta_table_class()
            if DeltaTable.isDeltaTable(spark, target_path):
                latest = spark.sql(f"DESCRIBE HISTORY delta.`{target_path}`").select("timestamp").orderBy("timestamp", ascending=False).first()
                if latest and latest["timestamp"]:
                    max_timestamp = (latest["timestamp"] - timedelta(seconds=30)).isoformat()
        except Exception as exc:
            logger.warning(f"Failed to scan target table history: {exc}. Using raw snapshot loading.")
        return max_timestamp

    def read_cdf_feed(self, source_path: str, starting_timestamp: str):
        spark = get_spark()
        return (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingTimestamp", starting_timestamp)
            .load(source_path)
        )

    def deduplicate_cdf(self, cdc_df, key_cols: List[str]) -> Tuple[object, object]:
        from pyspark.sql import Window, functions as F

        self._cached_df = cdc_df.withColumn(
            "_change_type_rank",
            F.when(F.col("_change_type") == "delete", 1)
            .when(F.col("_change_type") == "update_postimage", 2)
            .when(F.col("_change_type") == "insert", 3)
            .otherwise(4),
        ).cache()
        window_spec = Window.partitionBy(*key_cols).orderBy(
            F.col("_commit_timestamp").desc(),
            F.col("_commit_version").desc(),
            F.col("_change_type_rank").asc(),
        )
        windowed = self._cached_df.withColumn("row_number", F.row_number().over(window_spec))
        deletes_df = windowed.filter(F.col("row_number") == 1).filter(F.col("_change_type") == "delete").select(*key_cols)
        updates_df = windowed.filter(F.col("row_number") == 1).filter(F.col("_change_type") != "delete")
        for key in key_cols:
            updates_df = updates_df.filter(F.col(key).isNotNull())
            deletes_df = deletes_df.filter(F.col(key).isNotNull())
        meta_cols = ["_change_type", "_commit_timestamp", "_commit_version", "_change_type_rank", "row_number"]
        return updates_df.drop(*meta_cols), deletes_df

    def detect_sap_recordmode(self, df) -> Tuple[object, object]:
        from pyspark.sql import functions as F

        recordmode_col = self.config.get("sap_recordmode_column", "RECORDMODE")
        key_cols = self.config.get("key_columns", [])
        if recordmode_col not in df.columns:
            spark = get_spark()
            return df, spark.createDataFrame([], df.schema)
        deletes_df = df.filter(F.trim(F.col(recordmode_col)) == "D")
        updates_df = df.filter(F.trim(F.col(recordmode_col)) != "D")
        if key_cols:
            deletes_df = deletes_df.select(*[F.col(key) for key in key_cols if key in df.columns])
        return updates_df, deletes_df

    def update_watermark(self, df, batch_id: str, records_processed: int, fail_on_error: bool = False) -> None:
        from pyspark.sql import functions as F

        if not self.watermark_manager:
            return
        table_name = self.config.get("name", "unknown")
        watermark_col = self.config.get("cdc_timestamp_column", "_commit_timestamp")
        try:
            if watermark_col in df.columns:
                max_ts = df.select(F.max(F.col(watermark_col))).first()[0]
                if max_ts:
                    value = max_ts.isoformat() if hasattr(max_ts, "isoformat") else str(max_ts)
                    self.watermark_manager.set_watermark(
                        table_name,
                        value,
                        batch_id,
                        watermark_column=watermark_col,
                        records_processed=records_processed,
                        status="SUCCESS",
                        fail_on_error=fail_on_error,
                    )
        except Exception as exc:
            logger.warning(f"Failed to update watermark: {exc}")
            if fail_on_error:
                raise

    def read_incremental_with_watermark(self, source_path: str, target_path: str):
        return self.read_cdf_feed(source_path, self.get_starting_timestamp(target_path))

    def cleanup(self) -> None:
        safe_unpersist(self._cached_df)
        self._cached_df = None

