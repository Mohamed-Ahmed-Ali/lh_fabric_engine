"""Structured logging helpers."""

from __future__ import annotations

import json
import logging
import time
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Dict, List, Optional


class StructuredLogger:
    """Machine-readable logger with optional Delta telemetry flushing."""

    def __init__(self, name: str, level: str = "INFO"):
        self.logger = logging.getLogger(name)
        self.logger.setLevel(level)
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter(
                '{"timestamp": "%(asctime)s", "level": "%(levelname)s", '
                '"module": "%(name)s", "message": "%(message)s"}'
            )
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)
        self._telemetry_buffer: List[Dict[str, Any]] = []

    def info(self, msg: str, **kwargs: Any) -> None:
        self.logger.info(self._format_msg(msg, kwargs))
        self._buffer_telemetry("INFO", msg, kwargs)

    def warning(self, msg: str, **kwargs: Any) -> None:
        self.logger.warning(self._format_msg(msg, kwargs))
        self._buffer_telemetry("WARNING", msg, kwargs)

    def error(self, msg: str, **kwargs: Any) -> None:
        self.logger.error(self._format_msg(msg, kwargs))
        self._buffer_telemetry("ERROR", msg, kwargs)

    def debug(self, msg: str, **kwargs: Any) -> None:
        self.logger.debug(self._format_msg(msg, kwargs))

    def _format_msg(self, msg: str, kwargs: Dict[str, Any]) -> str:
        if not kwargs:
            return msg
        context = ", ".join(f'"{k}": "{v}"' for k, v in kwargs.items())
        return f"{msg} | Context: {{{context}}}"

    def _buffer_telemetry(self, level: str, msg: str, context: Dict[str, Any]) -> None:
        self._telemetry_buffer.append(
            {
                "timestamp": datetime.now().isoformat(),
                "level": level,
                "message": msg,
                "context": context,
            }
        )

    def flush_telemetry(self, pipeline_id: str, table_name: Optional[str] = None) -> None:
        """Write buffered telemetry to ``Tables/sys_pipeline_logs`` when Spark is available."""

        if not self._telemetry_buffer:
            return
        try:
            from pyspark.sql.types import StringType, StructField, StructType

            from .runtime import get_spark

            spark = get_spark()
            rows = [
                (
                    pipeline_id,
                    table_name or "SYSTEM",
                    entry["timestamp"],
                    entry["level"],
                    entry["message"],
                    json.dumps(entry["context"]),
                )
                for entry in self._telemetry_buffer
            ]
            schema = StructType(
                [
                    StructField("pipeline_id", StringType(), False),
                    StructField("table_name", StringType(), True),
                    StructField("timestamp", StringType(), False),
                    StructField("level", StringType(), False),
                    StructField("message", StringType(), False),
                    StructField("context_json", StringType(), True),
                ]
            )
            df = spark.createDataFrame(rows, schema)
            df.write.format("delta").mode("append").option("mergeSchema", "true").save("Tables/sys_pipeline_logs")
            self._telemetry_buffer = []
        except Exception as exc:
            self.logger.warning(f"Failed to flush telemetry: {exc}")


logger = StructuredLogger("FabricFrameworkEnhanced")


@contextmanager
def pipeline_operation(operation_name: str, pipeline_id: str, table_name: str):
    """Log timing and exceptions for a pipeline operation."""

    logger.info(f"Starting {operation_name}", pipeline_id=pipeline_id, table=table_name)
    start_time = time.time()
    try:
        yield
        duration = time.time() - start_time
        logger.info(
            f"Completed {operation_name} in {duration:.2f}s",
            pipeline_id=pipeline_id,
            table=table_name,
            duration_seconds=round(duration, 2),
        )
    except Exception as exc:
        duration = time.time() - start_time
        logger.error(
            f"Failed {operation_name} after {duration:.2f}s: {exc}",
            pipeline_id=pipeline_id,
            table=table_name,
            error=str(exc),
            duration_seconds=round(duration, 2),
        )
        raise

