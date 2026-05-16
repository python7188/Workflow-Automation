"""
Tests for the Lead-Finder API endpoints (v3.0 — RabbitMQ async architecture).

These tests mock the RabbitMQ and PostgreSQL connections so we can validate
the API contract (202 response shape, auth, validation) without live infra.

Run with: pytest tests/ -v
"""

import json
import pytest
from unittest.mock import AsyncMock, patch, MagicMock

from fastapi.testclient import TestClient


# ── Mock infrastructure BEFORE importing app ───────────────────────────

# We must patch the lifespan so it doesn't try to connect to real RabbitMQ/PG.
@pytest.fixture(autouse=True)
def mock_infra(monkeypatch):
    """Patches all infrastructure dependencies for fast unit testing."""
    # Env vars required by pydantic-settings
    monkeypatch.setenv("API_BEARER_TOKEN", "test-token-123")
    monkeypatch.setenv("DATABASE_URL", "postgresql://test@localhost/test")
    monkeypatch.setenv("RABBITMQ_URL", "amqp://guest:guest@localhost/")
    monkeypatch.setenv("GEMINI_API_KEY", "fake-key")
    monkeypatch.setenv("GOOGLE_MAPS_API_KEY", "fake-key")
    monkeypatch.setenv("GOOGLE_SHEET_ID", "fake-sheet")
    monkeypatch.setenv("N8N_CALLBACK_URL", "http://localhost:5678/webhook/test")
    monkeypatch.setenv("GMAIL_ADDRESS", "test@gmail.com")
    monkeypatch.setenv("GMAIL_APP_PASSWORD", "fake-app-password")


@pytest.fixture
def client(mock_infra):
    """Creates a TestClient with mocked lifespan (no real RabbitMQ/PG)."""
    # Create a mock exchange that records published messages
    mock_exchange = AsyncMock()

    # Patch the lifespan to inject mocked state
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def mock_lifespan(app):
        app.state.rmq_conn = AsyncMock()
        app.state.rmq_channel = AsyncMock()
        app.state.exchange = mock_exchange
        app.state.dlx_exchange = AsyncMock()
        yield

    import main
    main.app.router.lifespan_context = mock_lifespan
    with TestClient(main.app) as c:
        yield c


AUTH_HEADER = {"Authorization": "Bearer test-token-123"}
BAD_AUTH    = {"Authorization": "Bearer wrong-token"}


# ── Health ─────────────────────────────────────────────────────────────

def test_health_check(client):
    """Health endpoint returns 200 with infrastructure metadata."""
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert data["queue"] == "rabbitmq"
    assert data["database"] == "postgresql-via-pgbouncer"
    assert data["version"] == "3.0.0"


# ── Authentication ─────────────────────────────────────────────────────

def test_missing_auth_returns_403(client):
    """Endpoints without a Bearer token should return 403."""
    response = client.post("/batch-enrich", json={"businesses": []})
    assert response.status_code == 403


def test_invalid_auth_returns_401(client):
    """Endpoints with a wrong Bearer token should return 401."""
    response = client.post("/batch-enrich", json={"businesses": []}, headers=BAD_AUTH)
    assert response.status_code == 401


# ── Batch Enrich ───────────────────────────────────────────────────────

def test_batch_enrich_returns_202(client):
    """Valid enrich payload should return 202 Accepted with queue metadata."""
    response = client.post(
        "/batch-enrich",
        json={
            "businesses": [
                {"business_name": "Test Biz", "location": "Hyderabad"}
            ]
        },
        headers=AUTH_HEADER,
    )
    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "accepted"
    assert data["queue"] == "enrich"
    assert data["count"] == 1


def test_batch_enrich_empty(client):
    """Empty businesses list should still return 202 with count=0."""
    response = client.post(
        "/batch-enrich",
        json={"businesses": []},
        headers=AUTH_HEADER,
    )
    assert response.status_code == 202
    data = response.json()
    assert data["count"] == 0


def test_batch_enrich_respects_max_batch(client):
    """Should cap at max_batch even if more businesses are sent."""
    businesses = [
        {"business_name": f"Biz {i}", "location": "Test City"}
        for i in range(20)
    ]
    response = client.post(
        "/batch-enrich",
        json={"businesses": businesses, "max_batch": 5},
        headers=AUTH_HEADER,
    )
    assert response.status_code == 202
    assert response.json()["count"] == 5


# ── Batch Analyze ──────────────────────────────────────────────────────

def test_batch_analyze_returns_202(client):
    """Valid analyze payload should return 202."""
    response = client.post(
        "/batch-analyze",
        json={"businesses": [{"business_name": "Test"}]},
        headers=AUTH_HEADER,
    )
    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "accepted"
    assert data["queue"] == "analyze"


# ── Batch Messages ─────────────────────────────────────────────────────

def test_batch_messages_returns_202(client):
    """Valid messages payload should return 202."""
    response = client.post(
        "/batch-messages",
        json={"businesses": [{"business_name": "Test"}]},
        headers=AUTH_HEADER,
    )
    assert response.status_code == 202
    data = response.json()
    assert data["queue"] == "messages"


# ── Batch Outreach ─────────────────────────────────────────────────────

def test_batch_outreach_returns_202(client):
    """Valid outreach payload should return 202."""
    response = client.post(
        "/batch-outreach",
        json={"businesses": [{"business_name": "Test", "email": "t@test.com"}]},
        headers=AUTH_HEADER,
    )
    assert response.status_code == 202
    data = response.json()
    assert data["queue"] == "outreach"


# ── Admin DLQ Replay ───────────────────────────────────────────────────

def test_dlq_replay_returns_result(client):
    """DLQ replay should accept a limit parameter."""
    with patch("utils.db.fetch_and_requeue_dlq", new_callable=AsyncMock, return_value=0):
        response = client.post(
            "/admin/replay-dlq",
            json={"limit": 50},
            headers=AUTH_HEADER,
        )
        assert response.status_code == 200
        data = response.json()
        assert data["replayed"] == 0
        assert data["limit"] == 50


def test_dlq_replay_requires_auth(client):
    """DLQ replay is an admin route — must require auth."""
    response = client.post("/admin/replay-dlq", json={"limit": 10})
    assert response.status_code == 403


# ── Validation ─────────────────────────────────────────────────────────

def test_batch_enrich_rejects_invalid_schema(client):
    """Missing required fields should return 422."""
    response = client.post(
        "/batch-enrich",
        json={"wrong_field": "data"},
        headers=AUTH_HEADER,
    )
    assert response.status_code == 422
