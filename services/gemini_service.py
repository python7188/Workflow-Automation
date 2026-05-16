"""
Gemini AI Service — business analysis + personalised outreach message generation.

Three client types handled differently:

  without_web        → Angle: "you are invisible online, competitors are taking your customers"
  with_web_audited   → Angle: "I visited your site and found these specific problems"
  with_web_no_audit  → Angle: "I saw your website, but notice you're missing out on local traffic"

FREE tier: 15 req/min, 1500/day — gemini-1.5-flash model
"""

import json
import logging
import asyncio
from typing import List

import google.generativeai as genai
from pydantic import BaseModel, Field

from config import config
from utils.rate_limiter import rate_limiter

logger = logging.getLogger(__name__)
_model = None


# ── Pydantic Output Schemas ────────────────────────────────────────────

class AnalysisResult(BaseModel):
    client_type: str = Field(
        description="Exactly 'with_web_audited', 'with_web_no_audit', or 'without_web'"
    )
    strengths: List[str] = Field(
        description="Up to 3 real strengths from Maps data (rating, review count, location)"
    )
    weaknesses: List[str] = Field(
        description=(
            "Specific digital weaknesses. "
            "with_web_audited: quote their actual site flaws. "
            "with_web_no_audit: mention generic website traffic leaks. "
            "without_web: describe what being offline costs them."
        )
    )
    opportunity: str = Field(
        description="One sentence: what would measurably improve for them if we fixed this"
    )
    tone: str = Field(
        description=(
            "'friendly' for restaurants, retail, salons, gyms. "
            "'formal' for doctors, lawyers, CAs, engineers, B2B."
        )
    )
    urgency_hook: str = Field(
        description=(
            "One sentence the business owner would immediately agree with "
            "— their pain, no solution mentioned yet. "
            "Example: 'Most people search Google before calling any business these days'"
        )
    )


class OutreachMessages(BaseModel):
    email_subject: str = Field(
        description=(
            "Subject line, max 8 words. "
            "Curiosity-driven, not salesy. No words: free, guaranteed, offer, deal. "
            "Example: 'Quick question about Sharma Dental's website'"
        )
    )
    email_body: str = Field(
        description=(
            "150-200 words. "
            "Line 1: Hi [FirstName], + a genuine compliment about their business. "
            "Lines 2-3: The urgency hook, then 2 specific flaws or opportunities. "
            "Line 4: What we do and how it fixes exactly that. "
            "Line 5: Demo link + video link as proof. "
            "Line 6: Soft CTA — one question, not 'buy now'. "
            "Sign off: Your name, business name, phone. "
            "Indian English, warm, not corporate."
        )
    )
    whatsapp: str = Field(
        description=(
            "60-80 words max. Casual, conversational, Indian-friendly tone. "
            "Start with their business name. One specific observation. "
            "Include demo link. End with a friendly question. "
            "No bullet points, no headers — just natural chat."
        )
    )
    instagram_dm: str = Field(
        description=(
            "40-50 words. Very casual. Start 'Hey [name]!'. "
            "Mention you came across their business/profile. "
            "One observation. Demo link. No hard sell — feel like a real DM."
        )
    )
    facebook_dm: str = Field(
        description=(
            "50-70 words. Friendly but slightly more formal than Instagram. "
            "Mention their page/business by name. "
            "One specific thing you noticed. Demo link. End with a soft question."
        )
    )
    linkedin_message: str = Field(
        description=(
            "80-100 words. Professional tone. "
            "Lead with a business outcome (revenue, leads, customers). "
            "Reference their industry specifically. Demo link. "
            "End with a meeting or call request."
        )
    )


# ── Model Setup ────────────────────────────────────────────────────────

def _get_model():
    global _model
    if _model is None:
        if not config.GEMINI_API_KEY:
            raise ValueError("GEMINI_API_KEY not set in .env")
        genai.configure(api_key=config.GEMINI_API_KEY)
        _model = genai.GenerativeModel("gemini-1.5-flash")
    return _model


async def _call_gemini(prompt: str, schema: type) -> dict:
    """Async Gemini call with rate limiting and quota retry."""
    await rate_limiter.wait_for_capacity(
        "limit:gemini:minute",
        window_seconds=60,
        max_requests=config.GEMINI_REQUESTS_PER_MINUTE,
    )
    model = _get_model()
    generation_config = genai.GenerationConfig(
        response_mime_type="application/json",
        response_schema=schema,
        temperature=0.75,
    )
    try:
        resp = await model.generate_content_async(prompt, generation_config=generation_config)
        return json.loads(resp.text.strip())
    except Exception as e:
        if "ResourceExhausted" in str(type(e).__name__) or "429" in str(e):
            logger.warning("[Gemini] Quota hit — sleeping 60s then retrying")
            await asyncio.sleep(60)
            resp = await model.generate_content_async(prompt, generation_config=generation_config)
            return json.loads(resp.text.strip())
        raise


# ── Public: Analysis ───────────────────────────────────────────────────

async def analyze_business(business: dict) -> dict:
    """
    Analyzes a business. Uses the audit data if available from the scraper.
    """
    name     = business.get("business_name", "this business")
    category = business.get("category", "business")
    website  = business.get("website", "Not found")
    rating   = business.get("rating", "Not found")
    reviews  = business.get("review_count", "Not found")
    address  = business.get("address", "Not found")
    
    has_web  = website != "Not found"
    audit    = business.get("audit", {})

    client_type = "without_web"
    if has_web:
        if audit.get("audit_done") and audit.get("flaws"):
            client_type = "with_web_audited"
        else:
            client_type = "with_web_no_audit"

    if client_type == "with_web_audited":
        flaws_list    = audit.get("flaws", [])
        positives_list = audit.get("positives", [])
        score         = audit.get("score", 50)
        load_time     = audit.get("load_time_s", 0)

        flaws_text    = "\n".join(f"  ✗ {f}" for f in flaws_list) if flaws_list else "  (no major flaws found)"
        positives_text = "\n".join(f"  ✓ {p}" for p in positives_list) if positives_list else "  (none)"

        website_section = f"""CLIENT TYPE: with_web_audited (they HAVE a website and we audited it)
Website URL: {website}
Audit score: {score}/100   Load time: {load_time}s

FLAWS FOUND ON THEIR ACTUAL SITE:
{flaws_text}

THINGS THEY'RE DOING RIGHT:
{positives_text}

Your analysis must reference their SPECIFIC flaws above.
Be precise — not generic. The owner should read this and think "how do they know?"
"""
    elif client_type == "with_web_no_audit":
        website_section = f"""CLIENT TYPE: with_web_no_audit (they HAVE a website, but we couldn't audit it)
Website URL: {website}

Your analysis must focus on:
  - How most local businesses have websites but fail to convert visitors into customers.
  - The gap between having a digital brochure and having a lead-generation machine.
"""
    else:
        website_section = """CLIENT TYPE: without_web (NO website at all)
They are completely invisible to anyone searching on Google.
Every day, potential customers search "[their category] near me" and they don't appear.

Your analysis must focus on:
  - The daily revenue they're losing to competitors who do have a website
  - How local customers in India now Google before they call anyone
  - The trust gap: no website = looks unprofessional to younger customers
"""

    prompt = f"""You are a senior digital marketing consultant in India.
Analyze this local business and return structured JSON.

Business: {name}
Category: {category}
Location: {address}
Google Rating: {rating} ({reviews} reviews)

{website_section}
"""

    result = await _call_gemini(prompt, AnalysisResult)
    result["client_type"] = client_type
    logger.info(f"[Gemini] Analyzed: {name} — type={result['client_type']}")
    return result


# ── Public: Message Generation ─────────────────────────────────────────

async def generate_outreach_messages(business: dict) -> dict:
    """
    Generates personalised outreach messages for all 5 channels.
    """
    name        = business.get("business_name", "your business")
    category    = business.get("category", "business")
    website     = business.get("website", "Not found")
    client_type = business.get("client_type", "without_web")
    weaknesses  = business.get("weaknesses", [])
    opportunity = business.get("opportunity", "")
    hook        = business.get("urgency_hook", "")
    tone        = business.get("tone", "friendly")

    # Your details from .env
    your_name     = config.YOUR_NAME
    your_business = config.YOUR_BUSINESS
    demo_link     = config.YOUR_DEMO_SITE
    demo_video    = config.YOUR_DEMO_VIDEO
    your_phone    = config.YOUR_PHONE
    your_email    = config.YOUR_EMAIL

    weaknesses_text = "\n".join(f"- {w}" for w in weaknesses) if weaknesses else "- No online presence"

    if client_type == "with_web_audited":
        audit = business.get("audit", {})
        top_flaws = audit.get("flaws", [])[:4]
        flaws_text = "\n".join(f"- {f}" for f in top_flaws) if top_flaws else weaknesses_text
        context_block = f"""CLIENT HAS A WEBSITE: {website}
SPECIFIC FLAWS YOU FOUND ON THEIR SITE:
{flaws_text}

MESSAGE ANGLE:
- Open with: "I visited {name}'s website and noticed a few things..."
- Reference 2-3 of their specific flaws above by name
- Make them feel: "this person actually looked at MY site"
- Offer: we can fix these exact issues
- Show proof: demo link + video

DO NOT write generic "you need a website" messages — they HAVE one.
Write as if you personally audited their site (which you did)."""

    elif client_type == "with_web_no_audit":
        context_block = f"""CLIENT HAS A WEBSITE: {website}

MESSAGE ANGLE:
- Open with a compliment about their business
- Say: "I saw your website, but I noticed you might be missing out on local traffic..."
- Point out that having a website isn't enough if it doesn't convert
- Offer: we build high-converting digital setups
- Show proof: demo link + video"""

    else:
        context_block = f"""CLIENT HAS NO WEBSITE
SPECIFIC PAIN POINTS:
{weaknesses_text}

MESSAGE ANGLE:
- Open with a compliment about their business (Google rating, reviews, reputation)
- Then: "but when someone searches for [{category}] in [their area] on Google..."
- Make them feel the gap between their real-world reputation and their online invisibility
- Show: here's what a professional website looks like for a business like yours (demo link)
- Offer: we build this for you, you keep 100% ownership

DO NOT say "you need a website" directly — show them what they're missing."""

    prompt = f"""You are a {tone} digital agency owner writing outreach messages in Indian English.

You are personally reaching out to: {name} ({category})

{context_block}

Their key opportunity: {opportunity}
Tension opener (use this or a variation): {hook}

YOUR DETAILS (include in messages as specified):
- Your name: {your_name}
- Your agency: {your_business}
- Demo website (shows your work): {demo_link}
- Demo video (60-second walkthrough): {demo_video}
- Your phone/WhatsApp: {your_phone}
- Your email: {your_email}

STRICT RULES:
1. Mention '{name}' by name in EVERY message — not "your business"
2. Include the demo link in email, WhatsApp, and at least one DM
3. Include the demo video link in the email body
4. Sound like a real person who genuinely looked at their business — not a mass blast
5. No forbidden words: revolutionize, leverage, game-changer, synergy, cutting-edge, seamless
6. Indian context: mention local competition, local customer search behaviour where relevant
7. Every message must feel custom-written for {name} specifically
"""

    result = await _call_gemini(prompt, OutreachMessages)
    result["client_type"] = client_type
    result["whatsapp_link"] = business.get("whatsapp_link", "Not found")
    logger.info(f"[Gemini] Messages generated for: {name} (type={client_type})")
    return result
