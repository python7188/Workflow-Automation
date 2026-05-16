"""
FastAPI Application — enterprise async pipeline with RabbitMQ ingestion.

Architecture:
  • Endpoints immediately publish to RabbitMQ and return 202 Accepted.
  • No backpressure (429): RabbitMQ disk-backed queue absorbs any volume.
  • asyncpg pool connects via PgBouncer for horizontal scaling safety.
  • Both pools use tenacity with wait_exponential_jitter for startup resilience.
  • /admin/replay-dlq replays DLQ records via transactional FOR UPDATE SKIP LOCKED.

POST /batch-enrich    → Publishes to RabbitMQ 'enrich' queue
POST /batch-analyze   → Publishes to RabbitMQ 'analyze' queue
POST /batch-messages  → Publishes to RabbitMQ 'messages' queue
POST /batch-outreach  → Publishes to RabbitMQ 'outreach' queue
POST /admin/replay-dlq → Transactional DLQ replay (paginated, lock-safe)
GET  /health           → Infrastructure health status
"""

import json
import logging
import traceback
from contextlib import asynccontextmanager
from typing import Any

import aio_pika
from fastapi import Depends, FastAPI, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel, Field
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential_jitter,
    before_sleep_log,
)

from config import config
import utils.db as db

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# ── RabbitMQ Queue Names ───────────────────────────────────────────────

QUEUE_ENRICH   = "enrich"
QUEUE_ANALYZE  = "analyze"
QUEUE_MESSAGES = "messages"
QUEUE_OUTREACH = "outreach"
DLX_EXCHANGE   = "dlx-exchange"
DLX_QUEUE      = "poison-pill-queue"

# ── Resilient Startup Helpers ──────────────────────────────────────────

@retry(
    wait=wait_exponential_jitter(initial=1, max=10),
    stop=stop_after_attempt(10),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)
async def _connect_rabbitmq() -> aio_pika.RobustConnection:
    """Connects to RabbitMQ with jittered exponential backoff."""
    logger.info("[Startup] Attempting RabbitMQ connection...")
    return await aio_pika.connect_robust(config.RABBITMQ_URL)


@retry(
    wait=wait_exponential_jitter(initial=1, max=10),
    stop=stop_after_attempt(10),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)
async def _connect_postgres():
    """Creates asyncpg pool via PgBouncer with jittered exponential backoff."""
    logger.info("[Startup] Attempting PostgreSQL/PgBouncer connection...")
    await db.create_pool(
        database_url=config.DATABASE_URL,
        min_size=config.DB_POOL_MIN_SIZE,
        max_size=config.DB_POOL_MAX_SIZE,
    )


# ── ASGI Lifespan ──────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Manages the lifecycle of RabbitMQ and PostgreSQL connections.
    Both connections use tenacity with wait_exponential_jitter to safely
    absorb transient infrastructure unavailability during rolling deployments
    without triggering K8s crash-loop backoffs.
    """
    # --- Startup ---
    await _connect_postgres()
    await db.init_schema()
    logger.info("[Startup] PostgreSQL schema initialized.")

    rmq_conn = await _connect_rabbitmq()
    channel = await rmq_conn.channel()

    # Declare the Dead Letter Exchange first (quorum queues route to this on x-delivery-limit)
    dlx = await channel.declare_exchange(DLX_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)
    dlx_q = await channel.declare_queue(DLX_QUEUE, durable=True)
    await dlx_q.bind(dlx, routing_key=DLX_QUEUE)

    # Declare all work queues as Quorum Queues with delivery limit + DLX routing
    # NOTE: Requires a minimum 3-node RabbitMQ cluster for Raft consensus.
    quorum_args = {
        "x-queue-type": "quorum",
        "x-delivery-limit": 3,
        "x-dead-letter-exchange": DLX_EXCHANGE,
    }
    for queue_name in [QUEUE_ENRICH, QUEUE_ANALYZE, QUEUE_MESSAGES, QUEUE_OUTREACH]:
        await channel.declare_queue(queue_name, durable=True, arguments=quorum_args)

    # Default exchange for direct routing-key publishing
    exchange = channel.default_exchange

    app.state.rmq_conn    = rmq_conn
    app.state.rmq_channel = channel
    app.state.exchange    = exchange
    app.state.dlx_exchange = dlx

    logger.info("[Startup] RabbitMQ quorum queues declared. System ready.")

    yield

    # --- Shutdown ---
    await rmq_conn.close()
    await db.close_pool()
    logger.info("[Shutdown] Connections closed cleanly.")


# ── App Factory ────────────────────────────────────────────────────────

app = FastAPI(
    title="Lead-Finder Automation API",
    description="Enterprise: RabbitMQ + PostgreSQL + Async Scraping + Gemini AI",
    version="3.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

security = HTTPBearer()


def verify_token(credentials: HTTPAuthorizationCredentials = Depends(security)):
    if credentials.credentials != config.API_BEARER_TOKEN:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return credentials.credentials


# ── Pydantic Models ────────────────────────────────────────────────────

class BusinessInput(BaseModel):
    business_name: str
    location: str
    category: str = "business"
    row_number: int = 0


class BatchEnrichRequest(BaseModel):
    businesses: list[BusinessInput]
    max_batch: int = Field(default=10, ge=1, le=50)


class BatchRequest(BaseModel):
    businesses: list[dict]
    max_batch: int = Field(default=10, ge=1, le=50)


class DLQReplayRequest(BaseModel):
    limit: int = Field(default=100, ge=1, le=500, description="Max records to replay per call")


# ── Exception Handler ──────────────────────────────────────────────────

@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error(f"Unhandled exception: {traceback.format_exc()}")
    return JSONResponse(status_code=500, content={"error": str(exc)})


# ── Publishing Helper ──────────────────────────────────────────────────

async def _publish(routing_key: str, payload: dict) -> None:
    """Publishes a durable message to the default RabbitMQ exchange."""
    await app.state.exchange.publish(
        aio_pika.Message(
            body=json.dumps(payload).encode(),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        ),
        routing_key=routing_key,
    )


# ── Routes ─────────────────────────────────────────────────────────────

@app.get("/health", tags=["Infrastructure"])
async def health_check() -> dict:
    return {
        "status": "ok",
        "queue": "rabbitmq",
        "database": "postgresql-via-pgbouncer",
        "version": "3.0.0",
    }


@app.post("/batch-enrich", status_code=status.HTTP_202_ACCEPTED, tags=["Pipeline"])
async def batch_enrich(
    request: BatchEnrichRequest,
    token: str = Depends(verify_token),
) -> dict:
    """Publishes enrichment job to RabbitMQ. Returns 202 immediately."""
    businesses = [b.model_dump() for b in request.businesses[: request.max_batch]]
    await _publish(QUEUE_ENRICH, {"businesses": businesses})
    return {"status": "accepted", "queue": QUEUE_ENRICH, "count": len(businesses)}


@app.post("/batch-analyze", status_code=status.HTTP_202_ACCEPTED, tags=["Pipeline"])
async def batch_analyze(
    request: BatchRequest,
    token: str = Depends(verify_token),
) -> dict:
    """Publishes analysis job to RabbitMQ. Returns 202 immediately."""
    businesses = request.businesses[: request.max_batch]
    await _publish(QUEUE_ANALYZE, {"businesses": businesses})
    return {"status": "accepted", "queue": QUEUE_ANALYZE, "count": len(businesses)}


@app.post("/batch-messages", status_code=status.HTTP_202_ACCEPTED, tags=["Pipeline"])
async def batch_messages(
    request: BatchRequest,
    token: str = Depends(verify_token),
) -> dict:
    """Publishes message generation job to RabbitMQ. Returns 202 immediately."""
    businesses = request.businesses[: request.max_batch]
    await _publish(QUEUE_MESSAGES, {"businesses": businesses})
    return {"status": "accepted", "queue": QUEUE_MESSAGES, "count": len(businesses)}


@app.post("/batch-outreach", status_code=status.HTTP_202_ACCEPTED, tags=["Pipeline"])
async def batch_outreach(
    request: BatchRequest,
    token: str = Depends(verify_token),
) -> dict:
    """Publishes outreach job to RabbitMQ. Returns 202 immediately."""
    businesses = request.businesses[: request.max_batch]
    await _publish(QUEUE_OUTREACH, {"businesses": businesses})
    return {"status": "accepted", "queue": QUEUE_OUTREACH, "count": len(businesses)}


@app.post("/admin/replay-dlq", tags=["Admin"])
async def replay_dlq(
    request: DLQReplayRequest,
    token: str = Depends(verify_token),
) -> dict:
    """
    Transactional DLQ replay — processes records in strict chunks.

    Safety guarantees:
      • SELECT FOR UPDATE SKIP LOCKED: concurrent calls process unique rows only.
      • RabbitMQ publish precedes UPDATE to RESOLVED: failed publishes roll back
        the transaction, leaving records safely in FAILED state.
      • Never deletes records until RabbitMQ has durably accepted them.
    """
    replayed = await db.fetch_and_requeue_dlq(
        channel=app.state.rmq_channel,
        exchange=app.state.exchange,
        limit=request.limit,
    )
    return {
        "status": "ok",
        "replayed": replayed,
        "limit": request.limit,
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host=config.API_HOST, port=config.API_PORT, reload=False)
