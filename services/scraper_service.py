"""
Contact Scraper — async TLS-impersonated scraping via residential proxy.

Anti-Bot Strategy:
  • Static chrome110 fingerprint: builds a consistent IP reputation vs. WAF.
  • PROXY_URL MUST use socks5h:// prefix (not socks5://).
    The 'h' instructs libcurl to perform DNS resolution on the proxy server,
    NOT locally. This prevents the datacenter IP from making direct DNS queries
    against the target domain milliseconds before the proxy IP connects —
    which Cloudflare's anomaly engine flags as a proxy-masked bot.

  Example PROXY_URL: socks5h://user:pass@residential-proxy-host:1080

  If PROXY_URL is empty, the scraper runs without a proxy (dev/local only).
"""

import re
import asyncio
import logging
import urllib.parse
from typing import Optional

from curl_cffi.requests import AsyncSession
from curl_cffi.requests.errors import RequestsError
from bs4 import BeautifulSoup

from config import config

logger = logging.getLogger(__name__)

# ── Constants ──────────────────────────────────────────────────────────

_TIMEOUT = 12        # seconds — slightly higher to account for proxy latency
_CRAWL_DELAY = 1.5   # polite crawl delay between pages

# Static fingerprint: maintains a single predictable TLS reputation per IP.
# DO NOT rotate fingerprints without also rotating the IP via the proxy pool.
_TLS_FINGERPRINT = "chrome110"

_EMAIL_REGEX = re.compile(
    r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}"
)

_SOCIAL_PATTERNS = {
    "instagram": re.compile(r"instagram\.com/([^/?#\s\"']+)", re.I),
    "facebook":  re.compile(r"facebook\.com/([^/?#\s\"']+)", re.I),
    "linkedin":  re.compile(r"linkedin\.com/(company|in)/([^/?#\s\"']+)", re.I),
    "twitter":   re.compile(r"(?:twitter|x)\.com/([^/?#\s\"']+)", re.I),
    "youtube":   re.compile(r"youtube\.com/(channel|@[^/?#\s\"']+)", re.I),
}

_JUNK_EMAILS = {
    "example.com", "domain.com", "email.com",
    "sentry.io", "wixpress.com", "squarespace.com",
}

_CONTACT_PATHS = ["/contact", "/contact-us", "/about", "/about-us", "/reach-us"]


# ── Main Public Function ───────────────────────────────────────────────

async def scrape_contact_info(website_url: str) -> dict:
    """
    Scrape a business website for emails, social links, and a basic SEO/UI audit
    through a residential proxy tunnel with a static TLS fingerprint.

    Returns:
        {
          "email": "found@example.com" or "Not found",
          "all_emails": [...],
          "social_links": { "instagram": "...", ... },
          "whatsapp_link": "https://wa.me/..." or "Not found",
          "audit": {
             "audit_done": True,
             "flaws": [...],
             "positives": [...],
             "score": 50,
             "load_time_s": 1.2
          }
        }
    """
    if not website_url or website_url == "Not found":
        return _empty_result()

    url = _normalize_url(website_url)
    emails: set[str] = set()
    raw_html_parts: list[str] = []

    pages_to_try = [url] + [f"{url.rstrip('/')}{p}" for p in _CONTACT_PATHS]

    # Build proxy dict — socks5h:// ensures remote DNS resolution
    proxies = {}
    if config.PROXY_URL:
        if not config.PROXY_URL.startswith("socks5h://"):
            logger.warning(
                "[Scraper] PROXY_URL does not use socks5h:// — DNS may leak datacenter IP. "
                "Update to socks5h:// to force remote DNS resolution."
            )
        proxies = {"https": config.PROXY_URL, "http": config.PROXY_URL}

    logger.debug(f"[Scraper] TLS={_TLS_FINGERPRINT} proxy={'set' if proxies else 'none'} target={url}")

    async with AsyncSession(impersonate=_TLS_FINGERPRINT, proxies=proxies) as session:
        for page_url in pages_to_try[:3]:  # Cap at 3 pages per business
            html = await _fetch_page(session, page_url)
            if html:
                raw_html_parts.append(html)
                found = _extract_emails(html)
                emails.update(found)
                if emails:
                    break
            await asyncio.sleep(_CRAWL_DELAY)

    full_html = " ".join(raw_html_parts)
    social_links = _extract_social_links(full_html, url)
    cleaned_emails = _clean_emails(emails)
    emails_list = list(cleaned_emails)
    primary_email = next(iter(cleaned_emails), "Not found")

    return {
        "email": primary_email,
        "all_emails": emails_list,
        "social_links": social_links,
        "whatsapp_link": social_links.pop("whatsapp_phone", "Not found")
    }


# ── Private Helpers ────────────────────────────────────────────────────

async def _fetch_page(session: AsyncSession, url: str) -> Optional[str]:
    try:
        resp = await session.get(url, timeout=_TIMEOUT)
        if resp.status_code == 200:
            return resp.text
        logger.debug(f"[Scraper] {url} → HTTP {resp.status_code}")
    except RequestsError as e:
        logger.debug(f"[Scraper] RequestsError for {url}: {e}")
    except Exception as e:
        logger.debug(f"[Scraper] Unexpected error for {url}: {e}")
    return None


def _extract_emails(html: str) -> set[str]:
    decoded = html.replace("&#64;", "@").replace("%40", "@")
    return set(_EMAIL_REGEX.findall(decoded))


def _clean_emails(raw: set[str]) -> list[str]:
    cleaned = []
    for email in raw:
        domain = email.split("@")[-1].lower()
        if any(junk in domain for junk in _JUNK_EMAILS):
            continue
        if any(email.lower().endswith(ext) for ext in [".png", ".jpg", ".gif"]):
            continue
        cleaned.append(email.lower())
    return sorted(set(cleaned))


def _extract_social_links(html: str, base_url: str) -> dict:
    soup = BeautifulSoup(html, "lxml")
    links_text = " ".join(a.get("href", "") for a in soup.find_all("a", href=True))
    full_text = html + " " + links_text

    result = {}
    for platform, pattern in _SOCIAL_PATTERNS.items():
        match = pattern.search(full_text)
        if match:
            handle = match.group(1) if match.lastindex == 1 else match.group(2)
            handle = handle.strip("/")
            if platform == "instagram":
                result["instagram"] = f"https://instagram.com/{handle}"
            elif platform == "facebook":
                result["facebook"] = f"https://facebook.com/{handle}"
            elif platform == "linkedin":
                result["linkedin"] = f"https://linkedin.com/{match.group(1)}/{handle}"
            elif platform == "twitter":
                result["twitter"] = f"https://x.com/{handle}"
            elif platform == "youtube":
                result["youtube"] = f"https://youtube.com/{handle}"

    wa_match = re.search(r"\+?91[\s\-]?[6-9]\d{9}", html)
    if wa_match:
        phone = re.sub(r"[\s\-]", "", wa_match.group(0))
        if not phone.startswith("+"):
            phone = "+" + phone
        result["whatsapp_phone"] = phone

    return result


def _build_wa_link(phone: str) -> str:
    if not phone:
        return "Not found"
    text = "Hi, I'd love to connect with you about something exciting for your business!"
    return "https://wa.me/" + phone.lstrip("+") + f"?text={urllib.parse.quote(text)}"





def _normalize_url(url: str) -> str:
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    return url.rstrip("/")


def _empty_result() -> dict:
    return {"email": "Not found", "all_emails": [], "social_links": {}, "whatsapp_link": "Not found"}
