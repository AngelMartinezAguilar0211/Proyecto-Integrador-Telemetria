import time
import statistics
from datetime import datetime, timezone
import pytest

def test_health_check_happy_path(client):
    """
    Verifies the health check endpoint returns 200 and correct structure.
    """
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "healthy"
    assert data["databases"]["sqlite"] == "connected"
    assert data["databases"]["duckdb"] == "connected"
    assert "connections_active" in data
    assert "cache" in data

def test_health_sla_latency_p95(client):
    """
    Verifies that the p95 latency of the health endpoint is under 50ms (SLA check).
    Uses statistics.quantiles for precise p95 calculation.
    """
    latencies = []
    for _ in range(50):
        start = time.perf_counter()
        response = client.get("/health")
        assert response.status_code == 200
        duration_ms = (time.perf_counter() - start) * 1000
        latencies.append(duration_ms)
        
    p95 = statistics.quantiles(latencies, n=100)[94]
    print(f"Health endpoint p95 latency: {p95:.4f} ms")
    assert p95 < 50.0, f"SLA breach: p95 latency is {p95:.2f}ms (SLA: < 50ms)"

def test_active_rooms_happy_path_and_caching(client):
    """
    Tests GET /analytics/active-rooms and verifies caching is functioning.
    """
    headers = {"X-Organization-ID": "ORG-01"}
    
    # 1. First request (cold)
    response1 = client.get("/analytics/active-rooms", headers=headers)
    assert response1.status_code == 200
    data1 = response1.json()
    assert "active_rooms" in data1
    assert len(data1["active_rooms"]) == 1
    assert data1["active_rooms"][0]["room_id"] == "room-01-org-01"
    assert data1["active_rooms"][0]["connection_state"] == "stable"
    
    # 2. Second request (warm) - should load from cache
    response2 = client.get("/analytics/active-rooms", headers=headers)
    assert response2.status_code == 200
    assert response2.json() == data1
    
    # Check cache hits via health metrics
    health_resp = client.get("/health")
    cache_metrics = health_resp.json()["cache"]
    assert cache_metrics["hits"] >= 1

def test_room_history_happy_path(client):
    """
    Tests GET /rooms/{room_id}/history with correct organization authorization.
    """
    headers = {"X-Organization-ID": "ORG-01"}
    response = client.get("/rooms/room-01-org-01/history", headers=headers)
    assert response.status_code == 200
    data = response.json()
    assert data["room_id"] == "room-01-org-01"
    assert data["org_id"] == "ORG-01"
    assert len(data["history"]) == 1
    assert data["history"][0]["connection_state"] == "stable"

def test_monthly_usage_happy_path(client):
    """
    Tests GET /analytics/monthly-usage and verifies accurate billing aggregates from SQLite.
    """
    headers = {"X-Organization-ID": "ORG-01"}
    response = client.get("/analytics/monthly-usage", headers=headers)
    assert response.status_code == 200
    data = response.json()
    assert data["org_id"] == "ORG-01"
    assert len(data["usage"]) == 1
    assert data["usage"][0]["total_minutes"] == 60.0
    assert data["usage"][0]["total_rooms"] == 1
    assert data["usage"][0]["peak_participants"] == 10

def test_batch_ingestion_limits_and_validation(client):
    """
    Verifies POST /transactions/batch rejects requests exceeding the 500 records limit,
    and returns 422 for strict schema errors.
    """
    headers = {"X-Organization-ID": "ORG-01"}
    
    # 1. Test size limit (501 items)
    large_payload = [
        {
            "room_id": "06f77b42-8e2e-41f0-ac27-acd237892189",
            "org_id": "ORG-01",
            "timestamp": "2026-04-27T23:54:58Z",
            "participant_count": 5,
            "jitter_ms": 1.2,
            "packet_loss_pct": 0.0,
            "bitrate_kbps": 1000,
            "connection_state": "stable"
        }
    ] * 501
    
    response = client.post("/transactions/batch", json=large_payload, headers=headers)
    assert response.status_code == 400
    assert "exceeds maximum limit" in response.json()["detail"]

    # 2. Test schema validation check (participant_count negative -> 422)
    invalid_payload = [
        {
            "room_id": "06f77b42-8e2e-41f0-ac27-acd237892189",
            "org_id": "ORG-01",
            "timestamp": "2026-04-27T23:54:58Z",
            "participant_count": -5,  # Invalid
            "jitter_ms": 1.2,
            "packet_loss_pct": 0.0,
            "bitrate_kbps": 1000,
            "connection_state": "stable"
        }
    ]
    
    response = client.post("/transactions/batch", json=invalid_payload, headers=headers)
    assert response.status_code == 422
    assert "errors" in response.json()
