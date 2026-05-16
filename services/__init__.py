"""
Service modules — each handles one external API or scraping task.

All services use:
  • rate_limiter.py — to stay inside free tiers
  • retry.py       — to survive transient failures
"""
