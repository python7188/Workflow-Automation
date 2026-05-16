# Infrastructure Configuration Guide

This document covers the mandatory server-side configuration for all external
infrastructure dependencies. The application will fail to boot without these.

---

## 1. PgBouncer (`pgbouncer.ini`)

**Purpose**: Multiplexes asyncpg connections from all pods into a small number
of actual PostgreSQL connections. Prevents `FATAL: too many clients` on scale-out.

**Mode**: MUST be `transaction` (not `session`).

**Critical Setting**:
asyncpg sends `extra_float_digits` as a startup parameter during the connection
handshake. PgBouncer rejects unknown startup parameters by default and crashes
the application immediately on boot.

```ini
[pgbouncer]
listen_addr = *
listen_port = 5432
auth_type   = md5
auth_file   = /etc/pgbouncer/userlist.txt

pool_mode   = transaction         ; MUST be transaction for asyncpg
max_client_conn = 1000            ; Total incoming app connections
default_pool_size = 20            ; Actual connections to PostgreSQL

; MANDATORY — prevents asyncpg handshake rejection
ignore_startup_parameters = extra_float_digits

listen_backlog = 512              ; Queues connection burst during pod rollouts
                                  ; This absorbs the thundering herd at infra level
                                  ; instead of application-level sleep hacks
```

---

## 2. RabbitMQ Cluster

**Requirement**: Minimum **3-node cluster** (Raft consensus requires quorum).

A single-node RabbitMQ instance will suffer severe I/O degradation when running
quorum queues and defeats the high-availability purpose entirely.

**Verify with**:
```bash
rabbitmq-diagnostics cluster_status
# Must show 3 running nodes
```

**Queue Configuration** (declared automatically by `main.py` and `worker.py`):
```python
arguments = {
    "x-queue-type":          "quorum",    # Raft-based HA
    "x-delivery-limit":      3,           # Poison pill protection
    "x-dead-letter-exchange": "dlx-exchange",  # Routes poisoned msgs to quarantine
}
```

**Dead Letter Exchange** (also auto-declared):
- Exchange: `dlx-exchange` (type: `direct`, durable: `true`)
- Queue:    `poison-pill-queue` (durable: `true`)
- Binding:  `dlx-exchange` → `poison-pill-queue` (routing_key: `poison-pill-queue`)

Inspect poisoned payloads via the RabbitMQ Management UI:
`http://your-rmq-host:15672/#/queues/%2F/poison-pill-queue`

---

## 3. Required Environment Variables (`.env`)

```dotenv
# Security
API_BEARER_TOKEN=your-secret-token

# Database (point to PgBouncer, NOT direct PostgreSQL)
DATABASE_URL=postgresql://user:pass@pgbouncer-host:5432/leadfinder
DB_POOL_MIN_SIZE=1
DB_POOL_MAX_SIZE=50   # = floor(PGBOUNCER_MAX_CLIENT_CONN / total_pods)

# Message Queue
RABBITMQ_URL=amqp://user:pass@rabbitmq-host:5672/

# Proxy — MUST use socks5h:// for remote DNS resolution
# socks5:// leaks datacenter IP via local DNS; socks5h:// resolves on proxy
PROXY_URL=socks5h://user:pass@residential-proxy-host:1080

# Redis (rate limiting only)
REDIS_URL=redis://localhost:6379

# Callbacks
N8N_CALLBACK_URL=https://your-n8n-instance/webhook/your-hook-id

# Gemini
GEMINI_API_KEY=your-gemini-key

# Google Maps
GOOGLE_MAPS_API_KEY=your-maps-key
GOOGLE_SHEET_ID=your-sheet-id

# Outreach Platform
OUTREACH_PLATFORM_API_KEY=your-smartlead-key
OUTREACH_CAMPAIGN_ID=your-campaign-id
```

---

## 4. Running the Stack

```bash
# Start the FastAPI ingestion server
uvicorn main:app --host 0.0.0.0 --port 8000 --workers 4

# Start one or more worker processes (scale horizontally for throughput)
python worker.py

# Replay DLQ (paginated — run repeatedly until count = 0)
curl -X POST https://your-api/admin/replay-dlq \
  -H "Authorization: Bearer your-secret-token" \
  -H "Content-Type: application/json" \
  -d '{"limit": 100}'
```

---

## 5. Scaling Formula

Your pods connect to **PgBouncer**, not PostgreSQL directly. PgBouncer
multiplexes thousands of incoming connections down to `default_pool_size`
real PostgreSQL connections. Therefore, your pod pool size must be
calculated against PgBouncer's **front-end** capacity (`max_client_conn`),
not PostgreSQL's **back-end** limit (`max_connections`).

```
DB_POOL_MAX_SIZE = floor(PGBOUNCER_MAX_CLIENT_CONN / total_pods)

Example:
  PgBouncer max_client_conn  = 1000
  PgBouncer default_pool_size = 20   (actual PG connections — PgBouncer manages this)
  FastAPI pods  = 10
  Worker pods   = 10
  Total pods    = 20
  Max pool size = floor(1000 / 20) = 50

Set DB_POOL_MAX_SIZE=50 in .env
```

> **WARNING**: Never calculate against `PG max_connections` — that castrates
> PgBouncer by leaving 90%+ of its client slots empty while your pods starve.
