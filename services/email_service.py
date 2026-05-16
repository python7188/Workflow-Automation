"""
Gmail SMTP Email Sender — FREE (500 emails/day).

Replaces the paid Smartlead/Instantly integration.
Uses App Password authentication — simple, free, no OAuth setup needed.

Setup:
  1. Enable 2-Step Verification on your Google account
  2. Go to: Google Account → Security → App Passwords → Create → Mail
  3. Copy the 16-character password to GMAIL_APP_PASSWORD in .env
  4. Set GMAIL_ADDRESS in .env to your Gmail address

Limits:
  - 500 emails/day (Google's free limit)
  - Code caps at 480/day to stay safe
"""

import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

from config import config

logger = logging.getLogger(__name__)

_SMTP_HOST = "smtp.gmail.com"
_SMTP_PORT = 587


async def send_email(to_address: str, subject: str, body: str) -> dict:
    """
    Sends a plain-text + HTML email via Gmail SMTP.

    Args:
        to_address: Recipient email
        subject:    Email subject line
        body:       Plain text email body (auto-converted to HTML too)

    Returns:
        {"success": True, "to": email} or {"success": False, "error": "reason"}
    """
    # ── Validation ─────────────────────────────────────────────────────
    if not to_address or to_address == "Not found" or "@" not in to_address:
        return {"success": False, "error": "Invalid or missing email address"}

    if not config.GMAIL_ADDRESS:
        return {"success": False, "error": "GMAIL_ADDRESS not set in .env"}

    if not config.GMAIL_APP_PASSWORD:
        return {"success": False, "error": "GMAIL_APP_PASSWORD not set in .env — see setup guide"}

    # ── Build email ────────────────────────────────────────────────────
    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"]    = f"{config.YOUR_NAME} <{config.GMAIL_ADDRESS}>"
    msg["To"]      = to_address
    msg["Reply-To"] = config.GMAIL_ADDRESS

    # Plain text fallback
    text_part = MIMEText(body, "plain", "utf-8")
    msg.attach(text_part)

    # HTML version — renders nicely in Gmail, Outlook, mobile
    html_body = (
        body
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace("\n\n", "</p><p>")
        .replace("\n", "<br>")
    )

    # Extract links and make them clickable
    import re
    html_body = re.sub(
        r"(https?://[^\s<]+)",
        r'<a href="\1" style="color:#1a73e8;">\1</a>',
        html_body,
    )

    html_part = MIMEText(
        f"""<!DOCTYPE html>
<html>
<body style="font-family:Arial,Helvetica,sans-serif;font-size:15px;line-height:1.7;
             color:#222;max-width:600px;margin:0 auto;padding:24px 16px;">
  <p>{html_body}</p>
  <br>
  <hr style="border:none;border-top:1px solid #eee;margin:24px 0;">
  <p style="font-size:12px;color:#999;line-height:1.5;">
    {config.YOUR_NAME} &nbsp;&middot;&nbsp; {config.YOUR_BUSINESS}<br>
    📞 {config.YOUR_PHONE} &nbsp;&middot;&nbsp; ✉ {config.GMAIL_ADDRESS}
  </p>
</body>
</html>""",
        "html",
        "utf-8",
    )
    msg.attach(html_part)

    # ── Send ───────────────────────────────────────────────────────────
    try:
        # Running sync SMTP operations in a thread pool prevents blocking the async event loop
        import asyncio
        loop = asyncio.get_running_loop()

        def _send():
            with smtplib.SMTP(_SMTP_HOST, _SMTP_PORT, timeout=15) as server:
                server.ehlo()
                server.starttls()
                server.ehlo()
                server.login(config.GMAIL_ADDRESS, config.GMAIL_APP_PASSWORD)
                server.sendmail(config.GMAIL_ADDRESS, [to_address], msg.as_string())

        await loop.run_in_executor(None, _send)

        logger.info(f"[Gmail] ✓ Sent to {to_address} — subject: {subject[:40]}")
        return {"success": True, "to": to_address}

    except smtplib.SMTPRecipientsRefused:
        logger.warning(f"[Gmail] Recipient refused: {to_address}")
        return {"success": False, "error": "Recipient email rejected by server — address may not exist"}

    except smtplib.SMTPAuthenticationError:
        logger.error("[Gmail] Auth failed — check GMAIL_APP_PASSWORD in .env")
        return {"success": False, "error": "Gmail authentication failed — re-generate App Password"}

    except smtplib.SMTPException as e:
        logger.error(f"[Gmail] SMTP error for {to_address}: {e}")
        return {"success": False, "error": f"SMTP error: {e}"}

    except Exception as e:
        logger.error(f"[Gmail] Unexpected error for {to_address}: {e}")
        return {"success": False, "error": str(e)}
