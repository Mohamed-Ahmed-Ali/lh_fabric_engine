"""Framework runner entry points for ingestion and Gold materialization."""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

from .config_loader import load_active_configs
from .logging_utils import logger
from .orchestrator import ParallelPipelineOrchestrator
from .pipelines import BasePipeline, GoldPipeline, OverWritePipeline, PipelineFactory


def create_foundational_pipeline(config: Dict[str, Any], custom_transformations: Optional[Dict] = None) -> BasePipeline:
    """Create a foundational ingestion pipeline from config."""

    pipeline_type = config.get("pipeline_type", "overwrite").strip().lower()
    if pipeline_type == "overwrite":
        return OverWritePipeline(config, custom_transformations=custom_transformations or {})
    return PipelineFactory.create(config, custom_transformations=custom_transformations)


def create_gold_pipeline(config: Dict[str, Any]) -> GoldPipeline:
    """Create a Gold pipeline from config."""

    return GoldPipeline(config)


def _run_configs(
    configs: List[Dict[str, Any]],
    factory: Callable[[Dict[str, Any]], BasePipeline],
    parallel: bool = False,
    max_workers: int = 5,
    item_label: str = "pipeline",
    raise_on_error: bool = True,
) -> Dict[str, Any]:
    all_errors: List[str] = []
    results: Dict[str, List[str]] = {}

    if parallel and len(configs) > 1:
        orchestrator = ParallelPipelineOrchestrator(max_workers=max_workers)
        results = orchestrator.run_pipelines_parallel(configs, factory)
        summary = orchestrator.get_summary()
        for name, errors in results.items():
            if errors:
                all_errors.extend(errors)
                logger.error(f"{item_label} failed for {name}", errors=errors)
        response = {"results": results, "summary": summary, "errors": all_errors}
    else:
        if parallel and len(configs) <= 1:
            logger.info("Parallel execution requested but only one config is active. Running sequentially.")
        succeeded = 0
        for config in configs:
            name = config.get("name", "Unknown")
            try:
                errors = factory(config).run()
            except Exception as exc:
                errors = [f"Failed to create/run {item_label} for '{name}': {exc}"]
            results[name] = errors
            if errors:
                all_errors.extend(errors)
                logger.error(f"{item_label} failed for {name}", errors=errors)
            else:
                succeeded += 1
                logger.info(f"{item_label} succeeded for {name}.")
        total = len(configs)
        response = {
            "results": results,
            "summary": {
                "total": total,
                "succeeded": succeeded,
                "failed": total - succeeded,
                "success_rate": (succeeded / total * 100) if total else 0,
            },
            "errors": all_errors,
        }

    if all_errors and raise_on_error:
        raise Exception(f"{item_label} execution finished with {len(all_errors)} errors.")
    return response


def run_foundational_ingestion(
    table_config_json: str = "",
    data_product_config_path: str = "",
    config_dir: Optional[str] = None,
    enable_parallel_execution: bool = False,
    max_workers: int = 5,
    custom_transformations: Optional[Dict] = None,
    raise_on_error: bool = True,
    timeout_seconds: int = 120,
) -> Dict[str, Any]:
    """Framework entry point equivalent to ``ETL/FW_Foundational_Product_Ingestion.ipynb``."""

    configs = load_active_configs(
        classification="foundational",
        table_config_json=table_config_json,
        data_product_config_path=data_product_config_path,
        config_dir=config_dir,
        timeout_seconds=timeout_seconds,
    )
    factory = lambda config: create_foundational_pipeline(config, custom_transformations=custom_transformations)
    return _run_configs(
        configs,
        factory,
        parallel=enable_parallel_execution,
        max_workers=max_workers,
        item_label="Foundational ingestion pipeline",
        raise_on_error=raise_on_error,
    )


def run_gold_ingestion(
    table_config_json: str = "",
    data_product_config_path: str = "",
    config_dir: Optional[str] = None,
    enable_parallel_execution: bool = False,
    max_workers: int = 3,
    default_broadcast_threshold_mb: int = 100,
    raise_on_error: bool = True,
    timeout_seconds: int = 120,
) -> Dict[str, Any]:
    """Framework entry point equivalent to ``ETL/FW_Analytical_Product_Ingestion.ipynb``."""

    configs = load_active_configs(
        classification="analytical",
        table_config_json=table_config_json,
        data_product_config_path=data_product_config_path,
        config_dir=config_dir,
        timeout_seconds=timeout_seconds,
    )
    for config in configs:
        config.setdefault("broadcast_threshold_mb", default_broadcast_threshold_mb)
    return _run_configs(
        configs,
        create_gold_pipeline,
        parallel=enable_parallel_execution,
        max_workers=max_workers,
        item_label="Gold materialization pipeline",
        raise_on_error=raise_on_error,
    )

