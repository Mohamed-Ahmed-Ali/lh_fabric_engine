"""Public API for lh_fabric_engine.

The package is intentionally import-light. Spark and Delta dependencies are
resolved lazily by the methods that need them, so the package can be imported
in development environments that do not have an active Fabric runtime.
"""

from .bootstrap import (
    bootstrap_data_product_payload,
    bootstrap_delta_table,
    bootstrap_system_tables,
    check_table_exists,
    run_ddl_bootstrap,
    set_permanent_history,
)
from .config_loader import (
    active_configs_from_payload,
    config_from_json,
    discover_data_product_notebooks,
    discover_data_product_payloads,
    load_active_configs,
    load_data_product_config,
    normalize_notebook_run_path,
)
from .cdc import CDCDataFilter
from .config import ConfigValidator
from .delta import DeltaUpsertHandler
from .exceptions import CircuitBreakerException, DataQualityException, SchemaEvolutionException
from .logging_utils import StructuredLogger, logger, pipeline_operation
from .orchestrator import ParallelPipelineOrchestrator
from .pipelines import BasePipeline, CDCPipeline, GoldPipeline, OverWritePipeline, PipelineFactory
from .quality import CircuitBreaker, DataQualityChecker, DeadLetterQueue, EnhancedGXValidator, QualityCheckResult
from .reconciliation import DataReconciliator
from .runtime import configure_runtime, get_notebookutils
from .runners import create_foundational_pipeline, create_gold_pipeline, run_foundational_ingestion, run_gold_ingestion
from .schema import SchemaMigrationManager
from .state import WatermarkManager
from .table_access import SchemaAccessor, TableAccessor, TablePath
from .transform import DataTransformer
from .utils import is_dataframe_empty, safe_cache, safe_unpersist, with_retry

__version__ = "0.1.0"

try:
    get_notebookutils()
    eztbl = TablePath()
except Exception:
    # Outside Fabric, keep a usable empty accessor without logging discovery
    # warnings during import.
    eztbl = TablePath(auto_discover=False)

__all__ = [
    "BasePipeline",
    "CDCPipeline",
    "CDCDataFilter",
    "CircuitBreaker",
    "CircuitBreakerException",
    "ConfigValidator",
    "DataQualityChecker",
    "DataQualityException",
    "DataReconciliator",
    "DataTransformer",
    "DeadLetterQueue",
    "DeltaUpsertHandler",
    "EnhancedGXValidator",
    "GoldPipeline",
    "OverWritePipeline",
    "ParallelPipelineOrchestrator",
    "PipelineFactory",
    "QualityCheckResult",
    "SchemaAccessor",
    "SchemaEvolutionException",
    "SchemaMigrationManager",
    "StructuredLogger",
    "TableAccessor",
    "TablePath",
    "WatermarkManager",
    "active_configs_from_payload",
    "bootstrap_data_product_payload",
    "bootstrap_delta_table",
    "bootstrap_system_tables",
    "check_table_exists",
    "config_from_json",
    "create_foundational_pipeline",
    "create_gold_pipeline",
    "discover_data_product_notebooks",
    "discover_data_product_payloads",
    "eztbl",
    "__version__",
    "is_dataframe_empty",
    "load_active_configs",
    "load_data_product_config",
    "logger",
    "normalize_notebook_run_path",
    "pipeline_operation",
    "configure_runtime",
    "get_notebookutils",
    "run_ddl_bootstrap",
    "run_foundational_ingestion",
    "run_gold_ingestion",
    "safe_cache",
    "safe_unpersist",
    "set_permanent_history",
    "with_retry",
]
