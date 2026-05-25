"""Runtime adapters for optional Spark, Delta, and Fabric notebook utilities."""

from __future__ import annotations

import builtins
from typing import Any, Optional

_SPARK = None
_NOTEBOOKUTILS = None


class OptionalDependencyError(RuntimeError):
    """Raised when a runtime dependency is required but unavailable."""


def configure_runtime(spark: Any = None, notebookutils: Any = None) -> None:
    """Inject runtime objects for environments without Fabric globals."""

    global _SPARK, _NOTEBOOKUTILS
    if spark is not None:
        _SPARK = spark
    if notebookutils is not None:
        _NOTEBOOKUTILS = notebookutils


def get_spark() -> Any:
    """Return the active Spark session.

    Resolution order:
    1. A global ``spark`` variable, as provided by Fabric notebooks.
    2. ``SparkSession.getActiveSession()`` from PySpark.

    Raises
    ------
    OptionalDependencyError
        If PySpark is unavailable or no active session exists.
    """

    if _SPARK is not None:
        return _SPARK

    spark_obj = getattr(builtins, "spark", None)
    if spark_obj is not None:
        return spark_obj

    try:
        from pyspark.sql import SparkSession
    except Exception as exc:  # pragma: no cover - depends on environment
        raise OptionalDependencyError("PySpark is required for this operation.") from exc

    session: Optional[Any] = SparkSession.getActiveSession()
    if session is None:
        raise OptionalDependencyError("No active SparkSession is available.")
    return session


def get_delta_table_class() -> Any:
    """Return ``delta.tables.DeltaTable`` lazily."""

    try:
        from delta.tables import DeltaTable
    except Exception as exc:  # pragma: no cover - depends on environment
        raise OptionalDependencyError("delta-spark is required for this operation.") from exc
    return DeltaTable


def get_notebookutils() -> Any:
    """Return Fabric ``notebookutils``/``mssparkutils`` if available."""

    if _NOTEBOOKUTILS is not None:
        return _NOTEBOOKUTILS

    for name in ("notebookutils", "mssparkutils"):
        obj = getattr(builtins, name, None)
        if obj is not None:
            return obj
        if name in globals():
            return globals()[name]
    raise OptionalDependencyError("Fabric notebookutils/mssparkutils is required for this operation.")


def has_delta_table(path: str) -> bool:
    """Return whether ``path`` is a Delta table."""

    spark = get_spark()
    DeltaTable = get_delta_table_class()
    try:
        return bool(DeltaTable.isDeltaTable(spark, path))
    except Exception:
        try:
            DeltaTable.forPath(spark, path)
            return True
        except Exception:
            return False
