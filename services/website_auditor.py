"""
Website Auditor Service — checks a client's existing website for specific flaws.

Used ONLY for 'with_web' clients. Results are passed to Gemini so every
outreach message references their ACTUAL site problems, not generic copy.

Checks (all free, no paid tools):
  SSL, load time, mobile viewport, contact form, WhatsApp button,
  social media links, Google Analytics, Maps embed, reviews section,
  online booking, live chat widget.

Score: 0-100.  Lower = more problems = better sales opportunity for us.
"""

import time
import logging
from typing import Dict, List

from curl_cffi.requests import AsyncSession
from config import config

logger = logging.getLogger(__name__)

_TIMEOUT = 15


async def audit_website(url: str) -> Dict:
    """
    Scrapes a client website and returns structured audit data.

    Returns:
        {
          "flaws":      ["No SSL", "Not mobile-friendly", ...],
          "positives":  ["Has SSL", "Mobile responsive", ...],
          "score":      40,          # 0-100, lower = more pain points
          "load_time_s": 3.2,
          "audit_done": True
        }
    """
    if not url or url == "Not found":
        return _empty_audit()

    url = url if url.startswith("http") else f"https://{url}"
    flaws: List[str] = []
    positives: List[str] = []

    # ── 1. SSL (no request needed) ─────────────────────────────────────
    if url.startswith("https://"):
        positives.append("SSL certificate present (secure HTTPS site)")
    else:
        flaws.append("No SSL — site runs on HTTP, Google penalises this in rankings")

    # ── 2. Fetch the page ──────────────────────────────────────────────
    html = ""
    load_time = None
    proxies = {}
    if config.PROXY_URL:
        proxies = {"https": config.PROXY_URL, "http": config.PROXY_URL}

    try:
        t0 = time.time()
        async with AsyncSession(impersonate="chrome110", proxies=proxies) as session:
            resp = await session.get(url, timeout=_TIMEOUT)
            load_time = round(time.time() - t0, 2)
            if resp.status_code == 200:
                html = resp.text.lower()
            else:
                flaws.append(
                    f"Website returned HTTP {resp.status_code} — may be broken or misconfigured"
                )
    except Exception as e:
        logger.warning(f"[Auditor] Could not reach {url}: {e}")
        return {
            "flaws": [
                "Website could not be loaded — it may be down, too slow, or blocking visitors"
            ],
            "positives": [],
            "score": 5,
            "load_time_s": None,
            "audit_done": True,
        }

    # ── 3. Load time ───────────────────────────────────────────────────
    if load_time:
        if load_time > 5:
            flaws.append(
                f"Extremely slow load time ({load_time}s) — Google demotes slow sites "
                f"and visitors leave after 3s"
            )
        elif load_time > 3:
            flaws.append(
                f"Slow load time ({load_time}s) — ideal is under 2s for good SEO "
                f"and mobile user experience"
            )
        else:
            positives.append(f"Fast load time ({load_time}s)")

    # ── 4. Mobile responsiveness ───────────────────────────────────────
    if 'name="viewport"' in html or "name='viewport'" in html:
        positives.append("Mobile responsive (viewport meta tag present)")
    else:
        flaws.append(
            "Not mobile-friendly — no viewport tag detected. "
            "Over 70% of Indian users search on mobile, this site looks broken on phones"
        )

    # ── 5. Contact form ────────────────────────────────────────────────
    has_form = any(k in html for k in ["<form", "contact-form", "wpcf7", "wpforms", "contact_form"])
    if has_form:
        positives.append("Has a contact form")
    else:
        flaws.append(
            "No contact form — visitors have no easy way to enquire or get a quote online"
        )

    # ── 6. WhatsApp button ─────────────────────────────────────────────
    has_wa = any(k in html for k in ["wa.me", "api.whatsapp.com", "whatsapp"])
    if has_wa:
        positives.append("WhatsApp button present on site")
    else:
        flaws.append(
            "No WhatsApp button — most Indian customers prefer WhatsApp for first contact, "
            "especially in Tier 2 and Tier 3 cities"
        )

    # ── 7. Social links ────────────────────────────────────────────────
    missing_socials = []
    if "instagram.com" not in html:
        missing_socials.append("Instagram")
    if "facebook.com" not in html:
        missing_socials.append("Facebook")
    if missing_socials:
        flaws.append(
            f"No {' or '.join(missing_socials)} link on the website — "
            f"missing social proof that builds trust with new visitors"
        )
    else:
        positives.append("Social media links present")

    # ── 8. Google Analytics ────────────────────────────────────────────
    has_analytics = any(
        k in html for k in ["google-analytics", "gtag(", "googletagmanager", "ua-", "g-"]
    )
    if has_analytics:
        positives.append("Google Analytics tracking installed")
    else:
        flaws.append(
            "No Google Analytics — they have zero data on visitor numbers, "
            "traffic sources, or which pages make money"
        )

    # ── 9. Google Maps embed ───────────────────────────────────────────
    has_maps = any(
        k in html for k in ["maps.google", "google.com/maps/embed", "maps.googleapis"]
    )
    if has_maps:
        positives.append("Google Maps embedded (location visible to visitors)")
    else:
        flaws.append(
            "No Google Maps embed — customers have to search separately to find their location, "
            "many just give up"
        )

    # ── 10. Reviews / testimonials ─────────────────────────────────────
    has_reviews = any(
        k in html
        for k in ["testimonial", "review", "rating", "5 star", "⭐", "trustpilot", "google review", "client speak"]
    )
    if has_reviews:
        positives.append("Has reviews or testimonials section")
    else:
        flaws.append(
            "No testimonials or reviews on the site — this is the #1 trust signal "
            "for Indian consumers before they contact a business"
        )

    # ── 11. Online booking ─────────────────────────────────────────────
    has_booking = any(
        k in html
        for k in ["book now", "book an appointment", "schedule", "calendly", "appointment", "online booking"]
    )
    if has_booking:
        positives.append("Has online booking or appointment system")
    else:
        flaws.append(
            "No online booking — losing customers who want to book at night "
            "when the shop or clinic is closed"
        )

    # ── 12. Live chat ──────────────────────────────────────────────────
    has_chat = any(
        k in html for k in ["tawk.to", "intercom", "crisp.chat", "livechat", "freshchat", "tidio"]
    )
    if has_chat:
        positives.append("Live chat widget present")
    else:
        flaws.append(
            "No live chat — visitors who have a quick question leave and go to a competitor "
            "instead of waiting for an email reply"
        )

    # Score: start at 100, subtract 8 per flaw
    score = max(0, 100 - len(flaws) * 8)

    logger.info(
        f"[Auditor] Done — score: {score}/100, "
        f"flaws: {len(flaws)}, positives: {len(positives)}, load: {load_time}s"
    )

    return {
        "flaws": flaws,
        "positives": positives,
        "score": score,
        "load_time_s": load_time,
        "audit_done": True,
    }


def _empty_audit() -> Dict:
    return {
        "flaws": [],
        "positives": [],
        "score": 50,
        "load_time_s": None,
        "audit_done": False,
    }
