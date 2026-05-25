"""Parallel pipeline orchestration."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable, Dict, List

from .logging_utils import logger


class ParallelPipelineOrchestrator:
    """Run independent pipeline configs with a ThreadPoolExecutor."""

    def __init__(self, max_workers: int = 5):
        self.max_workers = max_workers
        self.results: Dict[str, List[str]] = {}

    def run_pipelines_parallel(self, configs: List[dict], pipeline_factory_func: Callable) -> Dict[str, List[str]]:
        self.results = {}
        if not configs:
            return self.results
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            future_to_config = {
                executor.submit(self._run_single_pipeline, config, pipeline_factory_func): config
                for config in configs
            }
            for future in as_completed(future_to_config):
                config = future_to_config[future]
                table_name = config.get("name", "Unknown")
                try:
                    errors = future.result()
                    self.results[table_name] = errors
                    if errors:
                        logger.error(f"Pipeline failed for {table_name}", errors=errors)
                    else:
                        logger.info(f"Pipeline succeeded for {table_name}")
                except Exception as exc:
                    self.results[table_name] = [str(exc)]
                    logger.error(f"Pipeline exception for {table_name}: {exc}")
        return self.results

    def _run_single_pipeline(self, config: dict, factory_func: Callable) -> List[str]:
        try:
            return factory_func(config).run()
        except Exception as exc:
            return [f"Pipeline creation/execution failed: {exc}"]

    def get_summary(self) -> dict:
        total = len(self.results)
        failed = sum(1 for errors in self.results.values() if errors)
        succeeded = total - failed
        return {
            "total": total,
            "succeeded": succeeded,
            "failed": failed,
            "success_rate": (succeeded / total * 100) if total > 0 else 0,
        }

