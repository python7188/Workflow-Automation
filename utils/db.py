"""
Database Module — asyncpg connection pool to PostgreSQL (via PgBouncer).

CRITICAL Infrastructure Requirements:
  1. DATABASE_URL must point to PgBouncer in transaction-pooling mode.
  2. PgBouncer pgbouncer.ini MUST contain:
       ignore_startup_parameters = extra_float_digits
  3. statement_cache_size=0 is mandatory to prevent asyncpg prepared statement
     conflicts with PgBouncer's transaction-mode connection multiplexing.
"""

import json
import logging
import asyncpg
from typing import Optional

logger = logging.getLogger(__name__)

# Module-level pool reference — initialized by the FastAPI lifespan
_pool: Optional[asyncpg.Pool] = None


async def create_pool(database_url: str, min_size: int, max_size: int) -> asyncpg.Pool:
    """
    Creates the asyncpg connection pool. Must be called once during ASGI lifespan.
    statement_cache_size=0 is REQUIRED for PgBouncer transaction-mode compatibility.
    """
    global _pool
    _pool = await asyncpg.create_pool(
        database_url,
        min_size=min_size,
        max_size=max_size,
        statement_cache_size=0,   # PgBouncer transaction-mode requires this
    )
    logger.info(f"[DB] asyncpg pool created (min={min_size}, max={max_size})")
    return _pool


async def close_pool():
    """Closes the pool gracefully on ASGI shutdown."""
    global _pool
    if _pool:
        await _pool.close()
        logger.info("[DB] asyncpg pool closed.")


def get_pool() -> asyncpg.Pool:
    """Returns the active pool. Raises if called before create_pool()."""
    if _pool is None:
        raise RuntimeError("Database pool is not initialized. Call create_pool() in the lifespan.")
    return _pool


async def init_schema():
    """
    Creates required tables if they don't exist.
    idempotency_log: Durable 90-day guard against duplicate outreach.
    dead_letter_queue: Terminal failures quarantined for forensic analysis and replay.
    """
    async with get_pool().acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS idempotency_log (
                id          BIGSERIAL PRIMARY KEY,
                campaign_id TEXT      NOT NULL,
                email       TEXT      NOT NULL,
                created_at  TIMESTAMPTZ DEFAULT NOW(),
                UNIQUE (campaign_id, email)
            );
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS dead_letter_queue (
                id           BIGSERIAL PRIMARY KEY,
                job_type     TEXT      NOT NULL,
                payload      JSONB     NOT NULL,
                error_reason TEXT      NOT NULL,
                status       TEXT      NOT NULL DEFAULT 'FAILED',
                created_at   TIMESTAMPTZ DEFAULT NOW()
            );
        """)
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_dlq_status
            ON dead_letter_queue (status);
        """)
    logger.info("[DB] Schema initialized successfully.")


# ── Idempotency ────────────────────────────────────────────────────────

async def is_duplicate_lead(email: str, campaign_id: str) -> bool:
    """
    Atomically checks and records a lead.
    Returns True (duplicate) if the lead was already processed.
    Returns False (new) and records the entry if it is novel.
    Fail-safe: returns True on any DB error to prevent spam.
    """
    try:
        async with get_pool().acquire() as conn:
            result = await conn.execute(
                """
                INSERT INTO idempotency_log (campaign_id, email)
                VALUES ($1, $2)
                ON CONFLICT (campaign_id, email) DO NOTHING
                """,
                campaign_id, email.lower()
            )
            # "INSERT 0 0" means it conflicted (duplicate), "INSERT 0 1" means inserted (new)
            return result == "INSERT 0 0"
    except Exception as e:
        logger.error(f"[DB] Idempotency check failed for {email}: {e}")
        return True  # Fail-safe: treat as duplicate to prevent spam


async def remove_from_idempotency_log(email: str, campaign_id: str):
    """Reverts an idempotency entry if the outreach API call fails."""
    try:
        async with get_pool().acquire() as conn:
            await conn.execute(
                "DELETE FROM idempotency_log WHERE campaign_id = $1 AND email = $2",
                campaign_id, email.lower()
            )
    except Exception as e:
        logger.error(f"[DB] Failed to remove idempotency for {email}: {e}")


# ── Dead Letter Queue ──────────────────────────────────────────────────

async def add_to_dlq(job_type: str, payload: dict, error_reason: str):
    """Writes a terminally failed job to the DLQ for forensic analysis and replay."""
    try:
        async with get_pool().acquire() as conn:
            await conn.execute(
                """
                INSERT INTO dead_letter_queue (job_type, payload, error_reason, status)
                VALUES ($1, $2, $3, 'FAILED')
                """,
                job_type, json.dumps(payload), error_reason
            )
        logger.warning(f"[DLQ] Persisted terminal failure: job_type={job_type}")
    except Exception as e:
        logger.critical(f"[DLQ] CRITICAL: Failed to write to DLQ — data may be lost: {e}")


async def fetch_and_requeue_dlq(
    channel,
    exchange,
    limit: int = 100,
) -> int:
    """
    Transactional DLQ replay:
      1. BEGIN transaction
      2. SELECT ... FOR UPDATE SKIP LOCKED (row-level lock, concurrent-safe)
      3. Publish each message to RabbitMQ exchange
      4. On success → UPDATE status to 'RESOLVED'
      5. COMMIT (or ROLLBACK automatically if RabbitMQ publish fails)

    Returns count of successfully replayed records.
    """
    import aio_pika

    replayed = 0
    async with get_pool().acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                """
                SELECT id, job_type, payload, error_reason
                FROM dead_letter_queue
                WHERE status = 'FAILED'
                ORDER BY created_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
                """,
                limit
            )

            if not rows:
                return 0

            ids_to_resolve = []
            for row in rows:
                try:
                    message_body = json.dumps({
                        "job_type": row["job_type"],
                        "payload": row["payload"],
                    }).encode()

                    await exchange.publish(
                        aio_pika.Message(
                            body=message_body,
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        ),
                        routing_key=row["job_type"],
                    )
                    ids_to_resolve.append(row["id"])
                    replayed += 1
                except Exception as e:
                    # If we fail to publish this specific message, skip it (don't lock forever)
                    logger.error(f"[DLQ] Failed to re-publish record id={row['id']}: {e}")
                    # Transaction will still commit for the successfully published ones

            if ids_to_resolve:
                await conn.execute(
                    "UPDATE dead_letter_queue SET status = 'RESOLVED' WHERE id = ANY($1)",
                    ids_to_resolve
                )

    logger.info(f"[DLQ] Replayed {replayed}/{len(rows)} records.")
    return replayed
