"""
Outreach Integration Service — pushes leads to Smartlead/Instantly via API.

Idempotency:
  • Uses PostgreSQL (via asyncpg) for 90-day durable uniqueness — NOT Redis.
  • Redis was volatile (OOM evictions wipe state). PostgreSQL survives restarts.
  • On API failure, the idempotency record is rolled back to allow future retry.
"""

import logging
import httpx

from config import config
from utils.retry import retry_on_failure
from utils.db import is_duplicate_lead, remove_from_idempotency_log

logger = logging.getLogger(__name__)


@retry_on_failure(max_retries=3, base_delay=5.0)
async def push_lead_to_outreach(
    email: str,
    first_name: str,
    company_name: str,
    custom_variables: dict,
) -> dict:
    """
    Push a lead into the configured outreach platform (Smartlead/Instantly).

    Args:
        email: Lead's email address
        first_name: Lead's first name
        company_name: Target company name
        custom_variables: Dict of generated messages (email_subject, email_body, etc.)

    Returns:
        {"success": True, "email": ...} or {"success": False, "error": ...}
    """
    if not config.OUTREACH_PLATFORM_API_KEY or not config.OUTREACH_CAMPAIGN_ID:
        return {"success": False, "error": "Outreach platform credentials not configured in .env"}

    if not email or email == "Not found":
        return {"success": False, "error": "No valid email address"}

    # 1. Durable idempotency check via PostgreSQL
    if await is_duplicate_lead(email, config.OUTREACH_CAMPAIGN_ID):
        logger.warning(f"[Outreach] Duplicate blocked: {email}")
        return {"success": False, "error": "Duplicate lead — already processed for this campaign"}

    # 2. Build API payload (Smartlead format)
    payload = {
        "leadList": [
            {
                "email": email,
                "firstName": first_name,
                "companyName": company_name,
                **custom_variables,
            }
        ]
    }

    api_url = f"https://api.smartlead.ai/api/v1/campaigns/{config.OUTREACH_CAMPAIGN_ID}/leads"
    params  = {"api_key": config.OUTREACH_PLATFORM_API_KEY}

    # 3. Execute API call
    async with httpx.AsyncClient() as client:
        try:
            response = await client.post(api_url, params=params, json=payload, timeout=15.0)

            if response.status_code >= 400:
                # Revert idempotency lock so this lead can be retried
                await remove_from_idempotency_log(email, config.OUTREACH_CAMPAIGN_ID)
                response.raise_for_status()

            logger.info(f"[Outreach] Successfully pushed: {email}")
            return {"success": True, "email": email, "campaign": config.OUTREACH_CAMPAIGN_ID}

        except Exception as e:
            # Revert idempotency lock on any network failure
            await remove_from_idempotency_log(email, config.OUTREACH_CAMPAIGN_ID)
            logger.error(f"[Outreach] Failed to push {email}: {e}")
            raise  # Let the retry decorator handle it
