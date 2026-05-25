"""Delta Lake write, merge, delete, and maintenance helpers."""

from __future__ import annotations

from functools import reduce
from typing import Dict, List

from .logging_utils import logger
from .runtime import get_delta_table_class, get_spark
from .utils import is_dataframe_empty, with_retry


class DeltaUpsertHandler:
    """Delta upsert handler for reusable merge and maintenance operations."""

    def __init__(self, config: Dict):
        self.config = config
        self.maintenance_mode = bool(config.get("maintenance_mode", False))
        self.optimize_on_write = bool(config.get("optimize_on_write", True))
        try:
            get_spark().conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        except Exception:
            pass

    @with_retry()
    def upsert(self, df_source, target_path: str, key_cols: List[str]) -> None:
        from pyspark.sql import functions as F

        if self.maintenance_mode:
            logger.warning(f"Maintenance mode enabled - skipping upsert for {target_path}")
            return
        if is_dataframe_empty(df_source):
            logger.info("Skipping upsert: source DataFrame is empty")
            return
        if self._table_exists(target_path):
            DeltaTable = get_delta_table_class()
            delta_table = DeltaTable.forPath(get_spark(), target_path)
            merge_cond = reduce(lambda left, right: left & right, [F.col(f"target.{key}") == F.col(f"source.{key}") for key in key_cols])
            update_map = {column: f"source.`{column}`" for column in df_source.columns if column not in key_cols}
            insert_map = {column: f"source.`{column}`" for column in df_source.columns}
            (
                delta_table.alias("target")
                .merge(df_source.alias("source"), merge_cond)
                .whenMatchedUpdate(set=update_map)
                .whenNotMatchedInsert(values=insert_map)
                .execute()
            )
        else:
            self.create_table(df_source, target_path)
        if self.optimize_on_write:
            self._optimize_table(target_path)

    @with_retry()
    def delete(self, df_deletes, target_path: str, key_cols: List[str]) -> None:
        from pyspark.sql import functions as F

        if self.maintenance_mode or is_dataframe_empty(df_deletes) or not self._table_exists(target_path):
            return
        DeltaTable = get_delta_table_class()
        delta_table = DeltaTable.forPath(get_spark(), target_path)
        merge_cond = reduce(lambda left, right: left & right, [F.col(f"target.{key}") == F.col(f"source.{key}") for key in key_cols])
        delta_table.alias("target").merge(df_deletes.alias("source"), merge_cond).whenMatchedDelete().execute()

    def create_table(self, df, path: str) -> None:
        from pyspark.sql import functions as F

        cleaned_df = df
        for key in self.config.get("key_columns", []):
            if key in cleaned_df.columns:
                cleaned_df = cleaned_df.filter(F.col(key).isNotNull())
        writer = (
            cleaned_df.write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .option("delta.enableChangeDataFeed", str(self.config.get("enable_cdf", True)).lower())
        )
        partitions = [column for column in self.config.get("partition_columns", []) if column in cleaned_df.columns]
        if partitions:
            writer = writer.partitionBy(*partitions)
        writer.save(path)

    def _table_exists(self, path: str) -> bool:
        try:
            DeltaTable = get_delta_table_class()
            DeltaTable.forPath(get_spark(), path)
            return True
        except Exception:
            return False

    def _optimize_table(self, target_path: str) -> None:
        spark = get_spark()
        zorder_cols = self.config.get("optimize_zorder", [])
        try:
            if zorder_cols:
                spark.sql(f"OPTIMIZE delta.`{target_path}` ZORDER BY ({', '.join(zorder_cols)})")
            else:
                spark.sql(f"OPTIMIZE delta.`{target_path}`")
        except Exception as exc:
            logger.warning(f"OPTIMIZE command skipped: {exc}")

    def run_maintenance(self, target_path: str, vacuum_hours: int = 168) -> None:
        spark = get_spark()
        try:
            spark.sql(f"OPTIMIZE delta.`{target_path}`")
            spark.sql(f"VACUUM delta.`{target_path}` RETAIN {vacuum_hours} HOURS")
        except Exception as exc:
            logger.warning(f"Maintenance operations failed: {exc}")

