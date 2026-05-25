"""Source-target reconciliation helpers."""

from __future__ import annotations

from datetime import datetime
from functools import reduce
from typing import Dict

from .logging_utils import logger
from .runtime import get_delta_table_class, get_spark


class DataReconciliator:
    """Compare source and target data by keys and row hashes."""

    def __init__(self, config: Dict):
        self.config = config

    def reconcile(self, df_source, target_path: str) -> Dict:
        from pyspark.sql import functions as F

        key_cols = self.config.get("key_columns", [])
        if not key_cols:
            return {"status": "SKIPPED", "message": "No key columns configured for reconciliation."}
        try:
            spark = get_spark()
            DeltaTable = get_delta_table_class()
            if not DeltaTable.isDeltaTable(spark, target_path):
                return {"status": "MISMATCH", "message": f"Target table does not exist at path: {target_path}"}
            df_target = spark.read.format("delta").load(target_path)
            
            pipeline_type = self.config.get("pipeline_type", "overwrite").strip().lower()
            is_incremental = pipeline_type in {"cdc", "delta_merge"}
            if is_incremental:
                join_cond = reduce(lambda left, right: left & right, [F.col(f"t.{key}") == F.col(f"s.{key}") for key in key_cols if key in df_target.columns])
                df_target = df_target.alias("t").join(df_source.alias("s"), join_cond, "inner").select("t.*")

            source_count = df_source.count()
            target_count = df_target.count()
            non_key_cols = [column for column in df_source.columns if column not in key_cols]
            src_key_expr = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(key).cast("string"), F.lit("")) for key in key_cols]), 256)
            src_hash_expr = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(column).cast("string"), F.lit("")) for column in non_key_cols]), 256)
            target_cols = df_target.columns
            tgt_key_expr = F.sha2(
                F.concat_ws("||", *[F.coalesce(F.col(key).cast("string"), F.lit("")) for key in key_cols if key in target_cols]),
                256,
            )
            tgt_hash_expr = F.sha2(
                F.concat_ws("||", *[F.coalesce(F.col(column).cast("string"), F.lit("")) for column in non_key_cols if column in target_cols]),
                256,
            )
            src = df_source.select(src_key_expr.alias("_pk_hash"), src_hash_expr.alias("_row_hash"))
            tgt = df_target.select(tgt_key_expr.alias("_pk_hash"), tgt_hash_expr.alias("_row_hash"))
            source_only = src.alias("s").join(tgt.alias("t"), F.col("s._pk_hash") == F.col("t._pk_hash"), "left_anti").count()
            target_only = tgt.alias("t").join(src.alias("s"), F.col("t._pk_hash") == F.col("s._pk_hash"), "left_anti").count()
            hash_mismatches = (
                src.alias("s")
                .join(tgt.alias("t"), F.col("s._pk_hash") == F.col("t._pk_hash"), "inner")
                .filter(F.col("s._row_hash") != F.col("t._row_hash"))
                .count()
            )
            total = source_only + target_only + hash_mismatches
            return {
                "status": "IN_SYNC" if total == 0 else "MISMATCH",
                "source_count": source_count,
                "target_count": target_count,
                "source_only_keys": source_only,
                "target_only_keys": target_only,
                "hash_mismatches": hash_mismatches,
                "total_mismatches": total,
                "timestamp": datetime.now().isoformat(),
            }
        except Exception as exc:
            logger.error(f"Reconciliation failed due to: {exc}")
            return {"status": "ERROR", "message": str(exc)}

    def get_mismatch_details(self, df_source, target_path: str, limit: int = 100):
        from pyspark.sql import functions as F
        from pyspark.sql.types import StructType

        key_cols = self.config.get("key_columns", [])
        spark = get_spark()
        DeltaTable = get_delta_table_class()
        if not key_cols or not DeltaTable.isDeltaTable(spark, target_path):
            return spark.createDataFrame([], StructType([]))
        df_target = spark.read.format("delta").load(target_path)
        non_key_cols = [column for column in df_source.columns if column not in key_cols]
        hash_expr = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(column).cast("string"), F.lit("")) for column in non_key_cols]), 256)
        src = df_source.withColumn("_row_hash", hash_expr)
        tgt = df_target.withColumn("_row_hash", hash_expr)
        join_cond = reduce(lambda left, right: left & right, [F.col(f"s.{key}") == F.col(f"t.{key}") for key in key_cols])
        return (
            src.alias("s")
            .join(tgt.alias("t"), join_cond, "full_outer")
            .filter(F.col("s._row_hash").isNull() | F.col("t._row_hash").isNull() | (F.col("s._row_hash") != F.col("t._row_hash")))
            .limit(limit)
        )

