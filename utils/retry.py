"""
Retry decorator — handles transient failures (429, 500, timeouts).

Every external API call in this project wraps through this so that
a single flaky response doesn't nuke the whole batch.
"""

import time
import logging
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
    Exponential-backoff retry decorator.

    Args:
        max_retries:      How many times to retry before giving up.
        base_delay:       Initial delay in seconds (doubles each retry).
        max_delay:        Cap on delay so we don't sleep forever.
        retry_exceptions: Which exceptions trigger a retry.

    Usage:
        @retry_on_failure(max_retries=3, base_delay=2.0)
        def call_google_maps(query):
            ...
    """

    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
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

            # Should never reach here, but just in case
            raise last_exception  # type: ignore[misc]

        return wrapper
    return decorator
