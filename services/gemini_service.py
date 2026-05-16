"""
Gemini AI Service — handles business analysis + message generation.

Upgraded to use Native Structured Outputs (Pydantic) for perfect schema adherence.
FREE tier limits (strictly enforced):
  • 15 requests/minute  → 4 second delay between calls
  • 1,500 requests/day
  • gemini-1.5-flash model (free, fastest)
"""

import json
import logging
import time
from typing import List

import google.generativeai as genai
from pydantic import BaseModel, Field

from config import config
from utils.retry import retry_on_failure
# Using the async rate limiter check
from utils.rate_limiter import rate_limiter

logger = logging.getLogger(__name__)

_model = None

# ── Pydantic Schemas for Structured Output ─────────────────────────────

class AnalysisResult(BaseModel):
    strengths: List[str] = Field(description="List of business strengths (max 12 words each)")
    weaknesses: List[str] = Field(description="List of digital weaknesses (no website, poor online presence, etc.)")
    value_prop: str = Field(description="One compelling sentence about how a digital upgrade would help them")
    tone: str = Field(description="'friendly' for restaurants/retail, 'formal' for professional services")

class OutreachResult(BaseModel):
    email_subject: str = Field(description="Short compelling subject line (max 8 words)")
    email_body: str = Field(description="Professional email (150-200 words). Start with their name. Mention specific weaknesses. Include demo link. End with soft CTA.")
    whatsapp: str = Field(description="Casual WhatsApp message (60-80 words). Friendly, conversational. Include demo link.")
    instagram_dm: str = Field(description="Instagram DM (40-60 words). Very casual, emoji okay. Mention seeing their business.")
    facebook_dm: str = Field(description="Facebook message (50-70 words). Friendly intro. Mention how you can help.")
    linkedin_message: str = Field(description="LinkedIn message (80-100 words). Professional tone. Focus on ROI and growth.")


def _get_model():
    global _model
    if _model is None:
        if not config.GEMINI_API_KEY:
            raise ValueError("GEMINI_API_KEY is not set in .env")
        genai.configure(api_key=config.GEMINI_API_KEY)
        _model = genai.GenerativeModel("gemini-1.5-flash")
    return _model


async def _call_gemini_async(prompt: str, response_schema: type[BaseModel]) -> dict:
    """
    Async Gemini call using Native Structured Outputs.
    On ResourceExhausted (quota hit), sleeps 60s and retries once.
    """
    import asyncio
    # Block until we have capacity in our 15 req/min window
    await rate_limiter.wait_for_capacity("limit:gemini:minute", window_seconds=60, max_requests=config.GEMINI_REQUESTS_PER_MINUTE)
    
    model = _get_model()
    
    generation_config = genai.GenerationConfig(
        response_mime_type="application/json",
        response_schema=response_schema,
        temperature=0.7
    )
    
    try:
        # In a fully async world, we'd use generate_content_async if available, 
        # but we can wrap the sync call in to_thread if needed.
        # google-generativeai supports generate_content_async.
        response = await model.generate_content_async(prompt, generation_config=generation_config)
        return json.loads(response.text.strip())
    except Exception as e:
        if "ResourceExhausted" in str(type(e).__name__) or "429" in str(e):
            logger.warning("[Gemini] Quota hit — sleeping 60s then retrying once")
            await asyncio.sleep(60)
            response = await model.generate_content_async(prompt, generation_config=generation_config)
            return json.loads(response.text.strip())
        raise


# ── Public API ─────────────────────────────────────────────────────────

@retry_on_failure(max_retries=3, base_delay=5.0, max_delay=60.0)
async def analyze_business(business: dict) -> dict:
    """
    Analyze a business and return strengths, weaknesses, value proposition, tone.
    """
    name = business.get("business_name", "this business")
    category = business.get("category", "business")
    website = business.get("website", "Not found")
    rating = business.get("rating", "Not found")
    review_count = business.get("review_count", "Not found")
    address = business.get("address", "Not found")
    has_website = website != "Not found"

    prompt = f"""You are a business analyst helping a web/digital marketing agency find clients.
Analyze this local Indian business:

Business: {name}
Category: {category}
Location: {address}
Website: {"YES - " + website if has_website else "NO WEBSITE"}
Google Rating: {rating} ({review_count} reviews)"""

    try:
        result = await _call_gemini_async(prompt, AnalysisResult)
        logger.info(f"[Gemini] Analyzed: {name}")
        return result
    except Exception as e:
        logger.error(f"[Gemini] Analysis failed for {name!r}: {e}")
        raise


@retry_on_failure(max_retries=3, base_delay=5.0, max_delay=60.0)
async def generate_outreach_messages(business: dict) -> dict:
    """
    Generate personalised outreach messages for all channels.
    """
    name = business.get("business_name", "your business")
    category = business.get("category", "business")
    website = business.get("website", "Not found")
    weaknesses = business.get("weaknesses", [])
    value_prop = business.get("value_prop", "")
    tone = business.get("tone", "friendly")
    has_website = website != "Not found"

    your_name = config.YOUR_NAME
    your_business = config.YOUR_BUSINESS
    demo_site = config.YOUR_DEMO_SITE
    demo_video = config.YOUR_DEMO_VIDEO
    your_email = config.YOUR_EMAIL

    weaknesses_text = "\n".join(f"- {w}" for w in weaknesses) if weaknesses else "- No strong online presence"

    if has_website:
        context = f"""They HAVE a website ({website}) but it has gaps.
Focus on: upgrading their existing site, improving SEO, and adding modern features."""
    else:
        context = """They have NO website at all.
Focus on: how much business they're losing without an online presence, and offer to build one."""

    prompt = f"""You are a {tone} digital marketing consultant writing outreach messages for local Indian businesses.

Business: {name} ({category})
{context}

Their digital weaknesses:
{weaknesses_text}

Value proposition: {value_prop}

Your details:
- Your name: {your_name}
- Your agency: {your_business}
- Demo site: {demo_site}
- Demo video: {demo_video}
- Your email: {your_email}

Rules:
- Personalise every message with the business name
- Sound human, not spammy
- Mention demo link in every message"""

    try:
        result = await _call_gemini_async(prompt, OutreachResult)

        # Add the wa.me link if phone available
        result["whatsapp_link"] = business.get("whatsapp_link", "Not found")

        logger.info(f"[Gemini] Messages generated for: {name}")
        return result
    except Exception as e:
        logger.error(f"[Gemini] Message generation failed for {name!r}: {e}")
        raise
