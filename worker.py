"""
RabbitMQ Worker Process — consumes all heavy processing tasks.

Architecture:
  • Consumes from 4 quorum queues (enrich, analyze, messages, outreach).
  • prefetch_count=30: leaves the event loop with headroom for RabbitMQ
    heartbeat network traffic (prevents heartbeat miss → connection drop loop).
  • Queues declare x-delivery-limit=3 + x-dead-letter-exchange at the broker level:
    if a message causes 3 consecutive worker crashes, RabbitMQ routes it to the
    poison-pill-queue DLX instead of killing the cluster.
  • Terminal Tenacity failures → persisted to PostgreSQL dead_letter_queue.
  • asyncpg and aio_pika initialized with wait_exponential_jitter for K8s safety.

Run with: python worker.py
"""

import asyncio
import json
import logging
from typing import Any

import aio_pika
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential_jitter,
    before_sleep_log,
)

from config import config
import utils.db as db
from services.callback_service import push_to_n8n
from services.scraper_service import scrape_contact_info
from services.gemini_service import analyze_business, generate_outreach_messages
from services.maps_service import enrich_business_from_maps
from services.email_service import push_lead_to_outreach

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

QUEUE_ENRICH   = "enrich"
QUEUE_ANALYZE  = "analyze"
QUEUE_MESSAGES = "messages"
QUEUE_OUTREACH = "outreach"
DLX_EXCHANGE   = "dlx-exchange"
DLX_QUEUE      = "poison-pill-queue"

# ── Resilient Startup ──────────────────────────────────────────────────

@retry(
    wait=wait_exponential_jitter(initial=1, max=10),
    stop=stop_after_attempt(10),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)
async def _connect_rabbitmq() -> aio_pika.RobustConnection:
    logger.info("[Worker] Attempting RabbitMQ connection...")
    return await aio_pika.connect_robust(config.RABBITMQ_URL)


@retry(
    wait=wait_exponential_jitter(initial=1, max=10),
    stop=stop_after_attempt(10),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)
async def _connect_postgres():
    logger.info("[Worker] Attempting PostgreSQL/PgBouncer connection...")
    await db.create_pool(
        database_url=config.DATABASE_URL,
        min_size=config.DB_POOL_MIN_SIZE,
        max_size=config.DB_POOL_MAX_SIZE,
    )


# ── Task Handlers ──────────────────────────────────────────────────────

async def handle_enrich(payload: dict) -> list[dict]:
    """Process Google Maps enrichment + contact scraping."""
    businesses = payload.get("businesses", [])
    results = []
    for biz in businesses:
        result: dict[str, Any] = {
            "business_name": biz.get("business_name"),
            "location": biz.get("location"),
            "category": biz.get("category", "business"),
            "row_number": biz.get("row_number", 0),
            "status": "error",
            "error_message": "",
        }
        try:
            maps_data = enrich_business_from_maps(
                biz.get("business_name"), biz.get("location"), biz.get("category", "business")
            )
            result.update(maps_data)
        except Exception as e:
            result["error_message"] = f"Maps error: {e}"
            await db.add_to_dlq("enrich_maps", biz, str(e))
            results.append(result)
            continue

        website = result.get("website", "Not found")
        try:
            contact_data = await scrape_contact_info(website)
            result.update(contact_data)
        except Exception as e:
            result["email"] = "Not found"
            result["social_links"] = {}
            result["whatsapp_link"] = "Not found"
            logger.warning(f"[Worker] Scrape failed for {biz.get('business_name')}: {e}")

        result["status"] = "enriched"
        results.append(result)
    return results


async def handle_analyze(payload: dict) -> list[dict]:
    """Process Gemini AI analysis."""
    businesses = payload.get("businesses", [])
    results = []
    for biz in businesses:
        result = dict(biz)
        try:
            analysis = await analyze_business(biz)
            result.update(analysis)
            result["status"] = "analyzed"
        except Exception as e:
            result.update({"strengths": [], "weaknesses": [], "value_prop": "", "tone": "friendly"})
            result["status"] = "error"
            result["error_message"] = str(e)
            logger.error(f"[Worker] Analyze failed for {biz.get('business_name')}: {e}")
            await db.add_to_dlq("analyze", biz, str(e))
        results.append(result)
    return results


async def handle_messages(payload: dict) -> list[dict]:
    """Process Gemini message generation."""
    businesses = payload.get("businesses", [])
    results = []
    for biz in businesses:
        result = dict(biz)
        try:
            messages = await generate_outreach_messages(biz)
            if messages.get("whatsapp"):
                messages["whatsapp"] = messages["whatsapp"][:160]
            result.update(messages)
            result["status"] = "messages_ready"
        except Exception as e:
            result.update({"email_subject": "", "email_body": "", "whatsapp": "",
                           "instagram_dm": "", "facebook_dm": "", "linkedin_message": ""})
            result["status"] = "error"
            result["error_message"] = str(e)
            logger.error(f"[Worker] Message gen failed for {biz.get('business_name')}: {e}")
            await db.add_to_dlq("messages", biz, str(e))
        results.append(result)
    return results


async def handle_outreach(payload: dict) -> list[dict]:
    """Process outreach platform push with idempotency."""
    businesses = payload.get("businesses", [])
    results = []
    for biz in businesses:
        result = dict(biz)
        try:
            outreach_result = await push_lead_to_outreach(
                email=biz.get("email", "Not found"),
                first_name=biz.get("business_name", "There"),
                company_name=biz.get("business_name", "Your Business"),
                custom_variables={
                    "email_subject": biz.get("email_subject", ""),
                    "email_body": biz.get("email_body", ""),
                    "whatsapp": biz.get("whatsapp", ""),
                },
            )
            result["status"] = "sent" if outreach_result["success"] else "email_failed"
            if not outreach_result["success"]:
                result["error_message"] = outreach_result.get("error", "Unknown")
        except Exception as e:
            result["status"] = "email_failed"
            result["error_message"] = str(e)
            await db.add_to_dlq("outreach", biz, str(e))
        results.append(result)
    return results


# ── Dispatch Router ────────────────────────────────────────────────────

_HANDLERS = {
    QUEUE_ENRICH:   ("enrich",   handle_enrich),
    QUEUE_ANALYZE:  ("analyze",  handle_analyze),
    QUEUE_MESSAGES: ("messages", handle_messages),
    QUEUE_OUTREACH: ("outreach", handle_outreach),
}


async def _process_message(message: aio_pika.IncomingMessage, job_type: str, handler) -> None:
    """
    Processes a single RabbitMQ message with explicit ACK/NACK.
    On success  → ACK (removes from queue).
    On failure  → NACK without requeue (RabbitMQ tracks delivery count via quorum queue;
                  after x-delivery-limit=3, routes to DLX poison-pill-queue).
    """
    async with message.process(requeue=False):
        try:
            payload = json.loads(message.body.decode())
            results = await handler(payload)

            if config.N8N_CALLBACK_URL:
                try:
                    await push_to_n8n(config.N8N_CALLBACK_URL, {"type": job_type, "results": results})
                except Exception as e:
                    await db.add_to_dlq(f"webhook_{job_type}", {"results": results}, str(e))

        except Exception as e:
            logger.error(f"[Worker] Fatal error processing {job_type} message: {e}")
            # NACK is implicit via message.process(requeue=False) — RabbitMQ increments
            # delivery count. After x-delivery-limit=3, broker routes to DLX automatically.
            raise


# ── Main Consumer Loop ─────────────────────────────────────────────────

async def main():
    await _connect_postgres()
    await db.init_schema()

    conn = await _connect_rabbitmq()
    channel = await conn.channel()

    # QoS: limit to 30 unacked messages to prevent OOM while keeping event loop
    # breathable enough for RabbitMQ's 60-second heartbeat network traffic.
    await channel.set_qos(prefetch_count=30)

    # Declare DLX (must exist before work queues reference it)
    dlx = await channel.declare_exchange(DLX_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)
    dlx_q = await channel.declare_queue(DLX_QUEUE, durable=True)
    await dlx_q.bind(dlx, routing_key=DLX_QUEUE)

    quorum_args = {
        "x-queue-type": "quorum",
        "x-delivery-limit": 3,
        "x-dead-letter-exchange": DLX_EXCHANGE,
    }

    for queue_name, (job_type, handler) in _HANDLERS.items():
        queue = await channel.declare_queue(queue_name, durable=True, arguments=quorum_args)
        await queue.consume(
            lambda msg, jt=job_type, h=handler: _process_message(msg, jt, h)
        )
        logger.info(f"[Worker] Consuming from queue: {queue_name}")

    logger.info("[Worker] All consumers active. Waiting for messages...")
    try:
        await asyncio.Future()  # Run forever
    finally:
        await conn.close()
        await db.close_pool()
        logger.info("[Worker] Shutdown complete.")


if __name__ == "__main__":
    asyncio.run(main())
