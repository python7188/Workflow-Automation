"""
Rate Limiting Module
Implements a Sliding Window Log using Redis Sorted Sets to strictly enforce
API quotas down to the millisecond without burst vulnerabilities or memory leaks.
"""

import time
import asyncio
import logging
from redis.asyncio import Redis
from config import config

logger = logging.getLogger(__name__)

class RedisRateLimiter:
    """Distributed Sliding Window Log using Redis Sorted Sets."""
    
    def __init__(self, redis_url: str):
        self.redis = Redis.from_url(redis_url, decode_responses=True)

    async def _check_and_increment(self, key: str, window_seconds: int, max_requests: int) -> bool:
        """
        Atomically checks if a request is allowed within the sliding window.
        If allowed, records the request.
        Uses a pipeline to guarantee atomicity and sets TTL to prevent memory leaks.
        """
        now = time.time()
        window_start = now - window_seconds
        
        async with self.redis.pipeline(transaction=True) as pipe:
            # 1. Remove older entries
            pipe.zremrangebyscore(key, 0, window_start)
            # 2. Count requests in the current window
            pipe.zcard(key)
            # 3. Add the current request
            pipe.zadd(key, {str(now): now})
            # 4. Set TTL to window size to prevent memory leaks
            pipe.expire(key, window_seconds)
            
            results = await pipe.execute()
            
        current_count = results[1]
        
        if current_count >= max_requests:
            # Revert the increment since we're blocked
            await self.redis.zrem(key, str(now))
            return False
            
        return True

    async def wait_for_capacity(self, key: str, window_seconds: int, max_requests: int, delay_if_blocked: float = 1.0):
        """Blocks until capacity is available in the sliding window."""
        while not await self._check_and_increment(key, window_seconds, max_requests):
            logger.debug(f"Rate limit hit for {key}. Waiting {delay_if_blocked}s...")
            await asyncio.sleep(delay_if_blocked)

    async def check_daily_limit(self, key: str, max_daily: int) -> bool:
        """
        Simpler fixed-window counter for daily quotas (since burst isn't an issue over a day).
        Key should include the current date string (e.g. 'limit:maps:2023-10-25').
        """
        current = await self.redis.get(key)
        if current and int(current) >= max_daily:
            return False
        return True

    async def increment_daily(self, key: str, ttl_seconds: int = 86400):
        """Increments a daily counter and sets a 24-hour TTL."""
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.incr(key)
            pipe.expire(key, ttl_seconds)
            await pipe.execute()

# Global singleton instance
rate_limiter = RedisRateLimiter(config.REDIS_URL)

async def check_global_limits(service_type: str) -> bool:
    """Helper to check high-level daily quotas before attempting work."""
    import datetime
    today = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
    
    if service_type == "maps":
        return await rate_limiter.check_daily_limit(f"daily:maps:{today}", config.GOOGLE_MAPS_DAILY_LIMIT)
    # Add other daily limits here if needed
    return True

class RateLimitExceeded(Exception):
    """Raised when daily quota is exhausted."""
    pass

