"""
Google Maps Places API — replaces Outscraper (paid).

Free tier: $200/month credit ≈ 6,000 Place Details calls.
Safe budget: ≤ 200 calls/day to never exceed credit.

What we extract per business:
  address, phone, website, rating, review_count, types, photos_url
"""

import logging
from typing import Optional

import googlemaps

from config import config
from utils.rate_limiter import google_maps_limiter
from utils.retry import retry_on_failure

logger = logging.getLogger(__name__)

_client: Optional[googlemaps.Client] = None


def _get_client() -> googlemaps.Client:
    global _client
    if _client is None:
        if not config.GOOGLE_MAPS_API_KEY:
            raise ValueError("GOOGLE_MAPS_API_KEY is not set in .env")
        _client = googlemaps.Client(key=config.GOOGLE_MAPS_API_KEY)
    return _client


@retry_on_failure(max_retries=3, base_delay=2.0)
def enrich_business_from_maps(name: str, location: str, category: str) -> dict:
    """
    Search for a business on Google Maps and return enriched data.

    Args:
        name:     Business name  (e.g. "Sri Lakshmi Restaurant")
        location: City / area    (e.g. "Hyderabad, Telangana")
        category: Business type  (e.g. "restaurant")

    Returns:
        dict with address, phone, website, rating, review_count, types, maps_url
        All missing fields default to "Not found".
    """
    result = {
        "address": "Not found",
        "phone": "Not found",
        "website": "Not found",
        "rating": "Not found",
        "review_count": "Not found",
        "types": "Not found",
        "maps_url": "Not found",
        "maps_place_id": "Not found",
    }

    try:
        # Respect rate limit BEFORE calling API
        google_maps_limiter.wait()

        client = _get_client()
        query = f"{name} {category} {location}"
        logger.info(f"[Maps] Searching: {query!r}")

        # --- Step 1: Text Search → get place_id ---
        search_response = client.find_place(
            input=query,
            input_type="textquery",
            fields=["place_id", "name", "formatted_address"],
        )

        candidates = search_response.get("candidates", [])
        if not candidates:
            logger.warning(f"[Maps] No results for: {query!r}")
            return result

        place_id = candidates[0]["place_id"]
        result["maps_place_id"] = place_id
        result["maps_url"] = f"https://maps.google.com/?cid={place_id}"

        # --- Step 2: Place Details → enrich with all fields ---
        google_maps_limiter.wait()
        details_response = client.place(
            place_id=place_id,
            fields=[
                "formatted_address",
                "formatted_phone_number",
                "international_phone_number",
                "website",
                "rating",
                "user_ratings_total",
                "types",
            ],
        )

        place = details_response.get("result", {})

        result["address"] = place.get("formatted_address", "Not found")
        result["phone"] = (
            place.get("international_phone_number")
            or place.get("formatted_phone_number")
            or "Not found"
        )
        result["website"] = place.get("website", "Not found")
        result["rating"] = str(place.get("rating", "Not found"))
        result["review_count"] = str(place.get("user_ratings_total", "Not found"))
        result["types"] = ", ".join(place.get("types", []))

        logger.info(f"[Maps] Enriched: {name} → {result['address']}")
        return result

    except Exception as e:
        logger.error(f"[Maps] Failed for {name!r}: {e}")
        raise  # Let retry decorator handle it
