"""
Tests for the Lead-Finder API endpoints.
Run with: pytest tests/ -v
"""

import pytest
from fastapi.testclient import TestClient

from main import app

client = TestClient(app)


def test_health_check():
    """Health endpoint should always respond."""
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert "status" in data
    assert "quota" in data


def test_batch_enrich_empty():
    """Empty batch should return empty results."""
    response = client.post("/batch-enrich", json={"businesses": []})
    assert response.status_code == 200
    data = response.json()
    assert data["summary"]["total"] == 0
    assert data["results"] == []


def test_batch_analyze_empty():
    """Empty batch should return empty results."""
    response = client.post("/batch-analyze", json={"businesses": []})
    assert response.status_code == 200
    data = response.json()
    assert data["summary"]["total"] == 0


def test_batch_messages_empty():
    """Empty batch should return empty results."""
    response = client.post("/batch-messages", json={"businesses": []})
    assert response.status_code == 200
    data = response.json()
    assert data["summary"]["total"] == 0


def test_batch_enrich_validation():
    """Should require business_name and location."""
    response = client.post("/batch-enrich", json={
        "businesses": [{"business_name": "Test", "location": "Hyderabad"}]
    })
    # Will fail at API call level but structure should be valid
    assert response.status_code == 200
    data = response.json()
    assert len(data["results"]) == 1
    assert data["results"][0]["business_name"] == "Test"


def test_send_email_no_address():
    """Sending to invalid address should return 400."""
    response = client.post("/send-email", json={
        "to_address": "Not found",
        "subject": "Test",
        "body": "Test body",
    })
    assert response.status_code == 400


def test_batch_enrich_schema():
    """Verify response schema has expected fields."""
    response = client.post("/batch-enrich", json={
        "businesses": [
            {"business_name": "Dummy", "location": "Test City", "category": "test"}
        ]
    })
    assert response.status_code == 200
    data = response.json()
    assert "results" in data
    assert "summary" in data
    assert "total" in data["summary"]
    assert "enriched" in data["summary"]
    assert "errors" in data["summary"]
