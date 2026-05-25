"""Small Spark DataFrame utilities."""

from __future__ import annotations

import time
from functools import wraps
from typing import Any, Callable, Optional, Tuple

from .logging_utils import logger


def with_retry(max_attempts: int = 3, wait_seconds: int = 10, retryable_exceptions: Tuple[type, ...] = (Exception,)):
    """Retry a callable with exponential backoff."""

    def decorator(func: Callable):
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any):
            attempt = 1
            delay = wait_seconds
            last_exception: Optional[Exception] = None
            while attempt <= max_attempts:
                try:
                    return func(*args, **kwargs)
                except retryable_exceptions as exc:
                    last_exception = exc
                    if attempt == max_attempts:
                        logger.error(f"Failed after {max_attempts} attempts: {exc}", function=func.__name__)
                        raise
                    logger.warning(
                        f"Attempt {attempt} failed: {exc}. Retrying in {delay}s...",
                        function=func.__name__,
                        attempt=attempt,
                        delay=delay,
                    )
                    time.sleep(delay)
                    attempt += 1
                    delay *= 2
            if last_exception:
                raise last_exception

        return wrapper

    return decorator


def is_dataframe_empty(df: Any) -> bool:
    """Return ``True`` when a Spark DataFrame is ``None`` or empty."""

    if df is None:
        return True
    try:
        return bool(df.isEmpty())
    except AttributeError:
        return df.count() == 0


def safe_cache(df: Any) -> Any:
    """Cache a DataFrame when it is not ``None``."""

    return df.cache() if df is not None else df


def safe_unpersist(df: Any) -> None:
    """Unpersist a DataFrame, suppressing cleanup errors."""

    if df is not None:
        try:
            df.unpersist()
        except Exception:
            pass

