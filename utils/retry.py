"""
Retry decorator — handles transient failures (429, 500, timeouts).

FIXED: now correctly handles BOTH sync and async functions.
Previous version used time.sleep() on async functions, which blocked
the event loop and silently swallowed retries.

Usage (same API for both sync and async):
    @retry_on_failure(max_retries=3, base_delay=2.0)
    async def call_gemini(...):
        ...

    @retry_on_failure(max_retries=3, base_delay=2.0)
    def call_google_maps(...):
        ...
"""

import time
import asyncio
import logging
import inspect
import functools
from typing import Callable, Any

logger = logging.getLogger(__name__)


def retry_on_failure(
    max_retries: int = 3,
    base_delay: float = 2.0,
    max_delay: float = 60.0,
    retry_exceptions: tuple = (Exception,),
) -> Callable:
    """
    Exponential-backoff retry decorator for sync and async functions.

    Args:
        max_retries:      How many times to retry after the first failure.
        base_delay:       Initial delay in seconds (doubles each retry).
        max_delay:        Cap on delay so we don't wait forever.
        retry_exceptions: Tuple of exception types that trigger a retry.
    """

    def decorator(func: Callable) -> Callable:

        if inspect.iscoroutinefunction(func):
            # ── Async path: uses asyncio.sleep ─────────────────────────
            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                last_exception = None
                for attempt in range(max_retries + 1):
                    try:
                        return await func(*args, **kwargs)
                    except retry_exceptions as e:
                        last_exception = e
                        if attempt == max_retries:
                            logger.error(
                                f"[RETRY] {func.__name__} failed after "
                                f"{max_retries + 1} attempts: {e}"
                            )
                            raise
                        delay = min(base_delay * (2 ** attempt), max_delay)
                        logger.warning(
                            f"[RETRY] {func.__name__} attempt {attempt + 1}/{max_retries + 1} "
                            f"failed ({type(e).__name__}: {e}). "
                            f"Retrying in {delay:.1f}s..."
                        )
                        await asyncio.sleep(delay)
                raise last_exception  # type: ignore[misc]

            return async_wrapper

        else:
            # ── Sync path: uses time.sleep ──────────────────────────────
            @functools.wraps(func)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                last_exception = None
                for attempt in range(max_retries + 1):
                    try:
                        return func(*args, **kwargs)
                    except retry_exceptions as e:
                        last_exception = e
                        if attempt == max_retries:
                            logger.error(
                                f"[RETRY] {func.__name__} failed after "
                                f"{max_retries + 1} attempts: {e}"
                            )
                            raise
                        delay = min(base_delay * (2 ** attempt), max_delay)
                        logger.warning(
                            f"[RETRY] {func.__name__} attempt {attempt + 1}/{max_retries + 1} "
                            f"failed ({type(e).__name__}: {e}). "
                            f"Retrying in {delay:.1f}s..."
                        )
                        time.sleep(delay)
                raise last_exception  # type: ignore[misc]

            return sync_wrapper

    return decorator
