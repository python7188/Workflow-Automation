import logging
import httpx
from tenacity import retry, wait_exponential, stop_after_attempt, retry_if_exception_type

logger = logging.getLogger(__name__)

# We retry on network errors or 5xx server errors
def is_retryable_error(exc):
    if isinstance(exc, httpx.HTTPError):
        # Retry on timeouts, connection errors, and 5xx
        if isinstance(exc, (httpx.TimeoutException, httpx.NetworkError)):
            return True
        if hasattr(exc, "response") and exc.response is not None:
            return exc.response.status_code >= 500
    return False

@retry(
    wait=wait_exponential(multiplier=1, min=2, max=30),
    stop=stop_after_attempt(5),
    retry=retry_if_exception_type(Exception),
    reraise=True
)
async def push_to_n8n(url: str, payload: dict) -> None:
    """
    Push processed data back to n8n webhook.
    Uses exponential backoff retry mechanism to prevent data loss.
    """
    logger.info(f"[Callback] Pushing to n8n: {url}")
    async with httpx.AsyncClient() as client:
        try:
            response = await client.post(url, json=payload, timeout=10.0)
            response.raise_for_status()
            logger.info("[Callback] Successfully delivered payload to n8n")
        except Exception as e:
            if is_retryable_error(e):
                logger.warning(f"[Callback] Delivery failed, retrying... Error: {e}")
                raise  # trigger tenacity retry
            else:
                logger.error(f"[Callback] Non-retryable error during delivery: {e}")
                # Don't raise if it's a 4xx error (e.g. n8n workflow deleted), just log it.
