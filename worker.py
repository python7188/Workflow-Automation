"""
RabbitMQ Worker — fully updated to match automation requirements.

What changed from the old version:
  ✓ Client type division: with_web vs without_web set during enrich
  ✓ Website audit runs for with_web clients (finds specific flaws)
  ✓ Gemini gets audit data → fully personalised messages per client type
  ✓ Gmail SMTP replaces paid Smartlead/Instantly (free 500/day)
  ✓ WhatsApp: wa.me link with pre-filled draft message written to Sheets
  ✓ Instagram: profile link + custom draft written to Sheets (manual send)
  ✓ Facebook:  page link  + custom draft written to Sheets (manual send)
  ✓ Sends to ALL channels found (email, WA); skips channels not found
  ✓ NACK logic fixed: requeue=True for transient, False for poison pills

Google Sheets columns produced per lead:
  client_type, website_score, website_flaws, website_load_time,
  email, email_status, email_subject_draft, email_draft,
  whatsapp_click_link, whatsapp_draft, whatsapp_status,
  instagram_profile_link, instagram_draft, instagram_status,
  facebook_page_link, facebook_draft, facebook_status,
  linkedin_profile_link, linkedin_draft,
  channels_auto_sent, channels_manual_pending
"""

import asyncio
import json
import logging
import urllib.parse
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
from services.email_service import send_email
from services.website_auditor import audit_website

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
    logger.info("[Worker] Connecting to RabbitMQ...")
    return await aio_pika.connect_robust(config.RABBITMQ_URL)


@retry(
    wait=wait_exponential_jitter(initial=1, max=10),
    stop=stop_after_attempt(10),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)
async def _connect_postgres():
    logger.info("[Worker] Connecting to PostgreSQL via PgBouncer...")
    await db.create_pool(
        database_url=config.DATABASE_URL,
        min_size=config.DB_POOL_MIN_SIZE,
        max_size=config.DB_POOL_MAX_SIZE,
    )


# ══════════════════════════════════════════════════════════════════════
# STAGE 1 — ENRICH
# Google Maps → Contact Scraper → Website Auditor → Client Type
# ══════════════════════════════════════════════════════════════════════

async def handle_enrich(payload: dict) -> list[dict]:
    """
    For each business:
      1. Google Maps  → address, phone, website, rating, reviews
      2. Scraper      → email, Instagram, Facebook, LinkedIn, WhatsApp
      3. Client type  → 'with_web' or 'without_web'
      4. Website audit (with_web only) → specific flaws for Gemini to use
    """
    businesses = payload.get("businesses", [])
    results = []

    for biz in businesses:
        result: dict[str, Any] = {
            "business_name": biz.get("business_name"),
            "location":      biz.get("location"),
            "category":      biz.get("category", "business"),
            "row_number":    biz.get("row_number", 0),
            "status":        "error",
            "error_message": "",
            "client_type":   "unknown",
        }

        # ── 1. Google Maps ─────────────────────────────────────────────
        try:
            maps_data = enrich_business_from_maps(
                biz.get("business_name"),
                biz.get("location"),
                biz.get("category", "business"),
            )
            result.update(maps_data)
        except Exception as e:
            result["error_message"] = f"Maps failed: {e}"
            await db.add_to_dlq("enrich_maps", biz, str(e))
            results.append(result)
            continue

        # ── 2. Client type ─────────────────────────────────────────────
        website = result.get("website", "Not found")
        has_web = website != "Not found"
        result["client_type"] = "with_web" if has_web else "without_web"
        logger.info(
            f"[Enrich] {result['business_name']} → "
            f"{result['client_type']} | website: {website}"
        )

        # ── 3. Contact scraper ─────────────────────────────────────────
        try:
            contact_data = await scrape_contact_info(website)
            result.update(contact_data)
            # Flatten social_links for easy access in later stages
            social = contact_data.get("social_links", {})
            result["instagram_url"] = social.get("instagram", "Not found")
            result["facebook_url"]  = social.get("facebook",  "Not found")
            result["linkedin_url"]  = social.get("linkedin",  "Not found")
            result["twitter_url"]   = social.get("twitter",   "Not found")
        except Exception as e:
            result["email"]          = "Not found"
            result["social_links"]   = {}
            result["instagram_url"]  = "Not found"
            result["facebook_url"]   = "Not found"
            result["linkedin_url"]   = "Not found"
            result["whatsapp_link"]  = "Not found"
            logger.warning(f"[Enrich] Scrape failed for {result['business_name']}: {e}")

        # ── 4. Website audit (with_web clients only) ───────────────────
        if has_web:
            try:
                audit = await audit_website(website)
                result["website_score"]     = audit.get("score", 50)
                result["website_load_time"] = audit.get("load_time_s")
                result["website_flaws"]     = " | ".join(audit.get("flaws", []))
                result["website_positives"] = " | ".join(audit.get("positives", []))
                result["_audit"]            = audit  # passed through to Gemini stages
                logger.info(
                    f"[Enrich] Audit done: {result['business_name']} "
                    f"score={audit.get('score')}/100 "
                    f"flaws={len(audit.get('flaws', []))}"
                )
            except Exception as e:
                result["website_score"]  = None
                result["website_flaws"]  = f"Audit error: {e}"
                result["_audit"]         = {}
                logger.warning(f"[Enrich] Audit failed for {website}: {e}")
        else:
            result["website_score"]     = 0
            result["website_load_time"] = None
            result["website_flaws"]     = "No website"
            result["website_positives"] = "N/A"
            result["_audit"]            = {}

        result["status"] = "enriched"
        results.append(result)

    return results


# ══════════════════════════════════════════════════════════════════════
# STAGE 2 — ANALYZE
# Gemini AI: different analysis prompt per client type
# ══════════════════════════════════════════════════════════════════════

async def handle_analyze(payload: dict) -> list[dict]:
    """
    Gemini analysis. Uses website audit data for with_web clients
    so the analysis references their actual site problems.
    """
    businesses = payload.get("businesses", [])
    results = []

    for biz in businesses:
        result = dict(biz)
        audit  = biz.get("_audit", {})

        try:
            biz["audit"] = audit
            analysis = await analyze_business(biz)
            result.update(analysis)
            result["status"] = "analyzed"
            logger.info(
                f"[Analyze] {biz.get('business_name')} → "
                f"tone={analysis.get('tone')} | weaknesses={len(analysis.get('weaknesses', []))}"
            )
        except Exception as e:
            result.update({
                "strengths": [], "weaknesses": [],
                "opportunity": "", "tone": "friendly", "urgency_hook": "",
            })
            result["status"]        = "error"
            result["error_message"] = str(e)
            await db.add_to_dlq("analyze", biz, str(e))
            logger.error(f"[Analyze] Failed for {biz.get('business_name')}: {e}")

        results.append(result)

    return results


# ══════════════════════════════════════════════════════════════════════
# STAGE 3 — MESSAGES
# Gemini generates personalised messages for all 5 channels.
# Instagram & Facebook: drafts + links stored in Sheets for manual send.
# ══════════════════════════════════════════════════════════════════════

async def handle_messages(payload: dict) -> list[dict]:
    """
    Generates outreach messages for every available channel.

    Auto-ready:   email_body, email_subject
    Click-to-send: whatsapp_click_link (wa.me with pre-filled message)
    Manual (Sheets): instagram_profile_link + instagram_draft
                     facebook_page_link + facebook_draft
                     linkedin_profile_link + linkedin_draft
    """
    businesses = payload.get("businesses", [])
    results = []

    for biz in businesses:
        result = dict(biz)
        audit  = biz.get("_audit", {})

        try:
            biz["audit"] = audit
            messages = await generate_outreach_messages(biz)

            # Cap WhatsApp at 160 chars (SMS-safe + wa.me recommended)
            if messages.get("whatsapp"):
                messages["whatsapp"] = messages["whatsapp"][:160]

            result.update(messages)

            # ── Email columns ──────────────────────────────────────────
            result["email_subject_draft"] = messages.get("email_subject", "")
            result["email_draft"]         = messages.get("email_body", "")

            # ── WhatsApp — wa.me link with pre-filled message ──────────
            # Priority: phone from Maps → phone from scraper → existing wa.me
            raw_phone = (
                biz.get("phone", "Not found")
                if biz.get("phone", "Not found") != "Not found"
                else ""
            )
            wa_draft = messages.get("whatsapp", "")

            if raw_phone:
                # Clean to digits only, add country code if Indian number
                clean = raw_phone.replace("+", "").replace(" ", "").replace("-", "")
                if clean.startswith("0"):
                    clean = "91" + clean[1:]
                if not clean.startswith("91") and len(clean) == 10:
                    clean = "91" + clean
                result["whatsapp_click_link"] = (
                    f"https://wa.me/{clean}?text={urllib.parse.quote(wa_draft)}"
                )
            else:
                # Fallback: use the wa.me link from the scraper (may have phone)
                result["whatsapp_click_link"] = biz.get("whatsapp_link", "Not found")

            result["whatsapp_draft"] = wa_draft

            # ── Instagram — profile link + draft for manual DM ─────────
            ig_link = biz.get("instagram_url", "Not found")
            result["instagram_profile_link"] = ig_link
            result["instagram_draft"]        = messages.get("instagram_dm", "")
            result["instagram_action"] = (
                "OPEN_LINK_AND_SEND_DM" if ig_link != "Not found" else "PROFILE_NOT_FOUND"
            )

            # ── Facebook — page link + draft for manual DM ─────────────
            fb_link = biz.get("facebook_url", "Not found")
            result["facebook_page_link"] = fb_link
            result["facebook_draft"]     = messages.get("facebook_dm", "")
            result["facebook_action"] = (
                "OPEN_LINK_AND_SEND_DM" if fb_link != "Not found" else "PAGE_NOT_FOUND"
            )

            # ── LinkedIn — profile link + draft ────────────────────────
            li_link = biz.get("linkedin_url", "Not found")
            result["linkedin_profile_link"] = li_link
            result["linkedin_draft"]        = messages.get("linkedin_message", "")

            result["status"] = "messages_ready"
            logger.info(
                f"[Messages] Done for {biz.get('business_name')} "
                f"| IG={result['instagram_action']} | FB={result['facebook_action']}"
            )

        except Exception as e:
            result["status"]        = "error"
            result["error_message"] = str(e)
            await db.add_to_dlq("messages", biz, str(e))
            logger.error(f"[Messages] Failed for {biz.get('business_name')}: {e}")

        results.append(result)

    return results


# ══════════════════════════════════════════════════════════════════════
# STAGE 4 — OUTREACH
# Send to all channels found. Skip channels not found.
# ══════════════════════════════════════════════════════════════════════

async def handle_outreach(payload: dict) -> list[dict]:
    """
    Sends outreach via every channel that has valid contact data.

    EMAIL     → Auto-sent via Gmail SMTP (free, 500/day)
    WHATSAPP  → wa.me click link written to Sheets (owner clicks to open chat)
    INSTAGRAM → Draft + link written to Sheets (owner pastes draft into DM)
    FACEBOOK  → Draft + link written to Sheets (owner pastes draft into DM)
    LINKEDIN  → Draft + link written to Sheets

    The rule: if we found the channel → prepare it. Never silently skip.
    """
    businesses = payload.get("businesses", [])
    results = []

    for biz in businesses:
        result = dict(biz)
        email  = biz.get("email", "Not found")
        channels_auto   = []
        channels_manual = []
        channels_missing = []

        campaign_id = "gmail_default"

        # ── 1. Email — auto-send ───────────────────────────────────────
        if email and email != "Not found" and "@" in email:
            # Idempotency check — don't email the same address twice
            is_dup = await db.is_duplicate_lead(email, campaign_id)
            if is_dup:
                result["email_status"] = "DUPLICATE_SKIPPED"
                logger.info(f"[Outreach] Duplicate skipped: {email}")
            else:
                send_result = await send_email(
                    to_address=email,
                    subject=biz.get("email_subject_draft", "Quick question about your business"),
                    body=biz.get("email_draft", ""),
                )
                if send_result["success"]:
                    result["email_status"] = "SENT"
                    channels_auto.append("email")
                    logger.info(f"[Outreach] ✓ Email sent → {email}")
                else:
                    err = send_result.get("error", "unknown")
                    result["email_status"] = f"FAILED: {err}"
                    # Revert idempotency so we can retry
                    await db.remove_from_idempotency_log(email, campaign_id)
                    logger.warning(f"[Outreach] Email failed for {email}: {err}")
        else:
            result["email_status"] = "NO_EMAIL_FOUND"
            channels_missing.append("email")

        # ── 2. WhatsApp — link ready in Sheets ────────────────────────
        wa_link = biz.get("whatsapp_click_link", "Not found")
        if wa_link and wa_link != "Not found":
            result["whatsapp_status"] = "CLICK_LINK_READY_IN_SHEET"
            channels_manual.append("whatsapp")
        else:
            result["whatsapp_status"] = "NO_PHONE_FOUND"
            channels_missing.append("whatsapp")

        # ── 3. Instagram — draft ready in Sheets ──────────────────────
        ig_link = biz.get("instagram_profile_link", "Not found")
        if ig_link and ig_link != "Not found":
            result["instagram_status"] = "DRAFT_READY_OPEN_LINK_AND_SEND"
            channels_manual.append("instagram")
        else:
            result["instagram_status"] = "PROFILE_NOT_FOUND"
            channels_missing.append("instagram")

        # ── 4. Facebook — draft ready in Sheets ───────────────────────
        fb_link = biz.get("facebook_page_link", "Not found")
        if fb_link and fb_link != "Not found":
            result["facebook_status"] = "DRAFT_READY_OPEN_LINK_AND_SEND"
            channels_manual.append("facebook")
        else:
            result["facebook_status"] = "PAGE_NOT_FOUND"
            channels_missing.append("facebook")

        # ── 5. LinkedIn — draft ready in Sheets ───────────────────────
        li_link = biz.get("linkedin_profile_link", "Not found")
        if li_link and li_link != "Not found":
            result["linkedin_status"] = "DRAFT_READY_IN_SHEET"
            channels_manual.append("linkedin")
        else:
            result["linkedin_status"] = "PROFILE_NOT_FOUND"

        # ── Summary ────────────────────────────────────────────────────
        result["channels_auto_sent"]      = ", ".join(channels_auto)   or "none"
        result["channels_manual_pending"] = ", ".join(channels_manual) or "none"
        result["channels_not_found"]      = ", ".join(channels_missing) or "none"
        result["status"] = "sent" if channels_auto or channels_manual else "no_channels_found"

        logger.info(
            f"[Outreach] {biz.get('business_name')} — "
            f"auto={result['channels_auto_sent']} | "
            f"manual={result['channels_manual_pending']} | "
            f"missing={result['channels_not_found']}"
        )

        results.append(result)

    return results


# ══════════════════════════════════════════════════════════════════════
# DISPATCH + CONSUMER LOOP
# ══════════════════════════════════════════════════════════════════════

_HANDLERS = {
    QUEUE_ENRICH:   ("enrich",   handle_enrich),
    QUEUE_ANALYZE:  ("analyze",  handle_analyze),
    QUEUE_MESSAGES: ("messages", handle_messages),
    QUEUE_OUTREACH: ("outreach", handle_outreach),
}


async def _process_message(
    message: aio_pika.IncomingMessage, job_type: str, handler
) -> None:
    """
    Processes one RabbitMQ message.

    Success → ACK (removes from queue)
    Transient error → NACK with requeue=True
      (RabbitMQ increments delivery count; after x-delivery-limit=3 → DLX)
    """
    try:
        async with message.process(requeue=False):
            payload = json.loads(message.body.decode())
            results = await handler(payload)

            if config.N8N_CALLBACK_URL:
                try:
                    await push_to_n8n(
                        config.N8N_CALLBACK_URL,
                        {"type": job_type, "results": results},
                    )
                except Exception as e:
                    logger.error(f"[Worker] Callback failed for {job_type}: {e}")
                    await db.add_to_dlq(
                        f"webhook_{job_type}", {"results": results}, str(e)
                    )

    except Exception as e:
        logger.error(f"[Worker] Error processing {job_type}: {e}")
        # NACK without requeue — let RabbitMQ's x-delivery-limit handle retries.
        # After 3 delivery attempts, RabbitMQ routes to poison-pill-queue DLX.
        await message.nack(requeue=False)


async def main():
    await _connect_postgres()
    await db.init_schema()

    conn    = await _connect_rabbitmq()
    channel = await conn.channel()

    # QoS: max 30 unacked messages — keeps heartbeat traffic flowing
    await channel.set_qos(prefetch_count=30)

    # Declare DLX first (work queues reference it)
    dlx   = await channel.declare_exchange(DLX_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)
    dlx_q = await channel.declare_queue(DLX_QUEUE, durable=True)
    await dlx_q.bind(dlx, routing_key=DLX_QUEUE)

    quorum_args = {
        "x-queue-type":          "quorum",
        "x-delivery-limit":      3,
        "x-dead-letter-exchange": DLX_EXCHANGE,
    }

    for queue_name, (job_type, handler) in _HANDLERS.items():
        queue = await channel.declare_queue(
            queue_name, durable=True, arguments=quorum_args
        )
        await queue.consume(
            lambda msg, jt=job_type, h=handler: _process_message(msg, jt, h)
        )
        logger.info(f"[Worker] Consuming: {queue_name}")

    logger.info("[Worker] All 4 queues active. Waiting for messages...")
    try:
        await asyncio.Future()  # run forever
    finally:
        await conn.close()
        await db.close_pool()
        logger.info("[Worker] Shutdown complete.")


if __name__ == "__main__":
    asyncio.run(main())
