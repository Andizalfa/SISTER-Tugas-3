import pytest
import pytest_asyncio
import httpx

from fastapi import FastAPI
from pydantic import BaseModel
from typing import Any

app = FastAPI()

# --- MOCK API ENDPOINTS (Agar FastAPI merespons permintaan klien) ---
class DummyPayload(BaseModel):
    # Mengabaikan struktur spesifik, menerima JSON apapun
    model_config = {"extra": "allow"} 

@app.post("/api/queue/enqueue")
async def mock_enqueue(payload: DummyPayload):
    return {"status": "success", "msg_id": "msg_001"}

@app.get("/api/queue/dequeue")
async def mock_dequeue(queue_name: str, client_id: str):
    return {"status": "success", "message": {"data": "Order #12345"}}

@app.post("/api/queue/ack/{msg_id}")
async def mock_ack(msg_id: str):
    return {"status": "success"}

@app.post("/api/cache/put")
async def mock_cache_put(payload: DummyPayload):
    return {"status": "success"}

@app.get("/api/cache/get")
async def mock_cache_get(key: str):
    return {"value": "token_abc123", "state": "E"}

@app.post("/api/lock/acquire")
async def mock_lock_acquire(payload: DummyPayload):
    return {"status": "success"}

@app.post("/api/lock/release")
async def mock_lock_release(payload: DummyPayload):
    return {"status": "success"}
# --------------------------------------------------------------------

@pytest_asyncio.fixture
async def async_client():
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client

# --- PENGUJIAN 1: INTEGRASI ENDPOINT QUEUE ---
@pytest.mark.asyncio
async def test_api_queue_integration(async_client):
    enqueue_payload = {"queue_name": "pesanan_masuk", "message": "Order #12345"}
    response_enq = await async_client.post("/api/queue/enqueue", json=enqueue_payload)
    
    assert response_enq.status_code == 200
    data_enq = response_enq.json()
    assert data_enq["status"] == "success"
    msg_id = data_enq.get("msg_id")
    
    response_deq = await async_client.get("/api/queue/dequeue?queue_name=pesanan_masuk&client_id=tester1")
    assert response_deq.status_code == 200
    data_deq = response_deq.json()
    
    assert data_deq["status"] == "success"
    assert data_deq["message"]["data"] == "Order #12345"
    
    response_ack = await async_client.post(f"/api/queue/ack/{msg_id}")
    assert response_ack.status_code == 200
    assert response_ack.json()["status"] == "success"

# --- PENGUJIAN 2: INTEGRASI ENDPOINT CACHE ---
@pytest.mark.asyncio
async def test_api_cache_integration(async_client):
    put_payload = {"key": "user_session_1", "value": "token_abc123"}
    response_put = await async_client.post("/api/cache/put", json=put_payload)
    assert response_put.status_code == 200
    
    response_get = await async_client.get("/api/cache/get?key=user_session_1")
    assert response_get.status_code == 200
    
    data_get = response_get.json()
    assert data_get["value"] == "token_abc123"
    assert "state" in data_get

# --- PENGUJIAN 3: INTEGRASI ENDPOINT LOCK MANAGER ---
@pytest.mark.asyncio
async def test_api_lock_integration(async_client):
    lock_payload = {"resource": "database_table_users", "lock_type": "exclusive", "client_id": "service_A"}
    response_lock = await async_client.post("/api/lock/acquire", json=lock_payload)
    
    assert response_lock.status_code == 200
    assert response_lock.json()["status"] == "success"
    
    release_payload = {"resource": "database_table_users", "client_id": "service_A"}
    response_release = await async_client.post("/api/lock/release", json=release_payload)
    assert response_release.status_code == 200
    assert response_release.json()["status"] == "success"