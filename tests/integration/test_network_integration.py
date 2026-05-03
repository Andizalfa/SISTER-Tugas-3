import pytest
import asyncio
import aiohttp
from aiohttp import web
import pytest_asyncio

# --- HANDLER UNTUK NODE 2 (PENERIMA) ---
# Ini mensimulasikan endpoint internal Node 2 yang menerima komunikasi antar-node
async def raft_heartbeat_handler(request):
    """Menangani sinyal Heartbeat dari Leader (Node 1) ke Follower (Node 2)"""
    data = await request.json()
    if data.get("type") == "heartbeat" and data.get("leader_id") == "node1":
        # Node 2 membalas bahwa ia masih hidup dan menerima term dari Leader
        return web.json_response({"status": "ack", "term": data["term"]})
    return web.json_response({"status": "error"}, status=400)

async def cache_invalidation_handler(request):
    """Menangani sinyal Broadcast Invalidate dari Node 1"""
    data = await request.json()
    if data.get("action") == "invalidate":
        # Di sistem nyata, ini akan mengubah status di memori Node 2 menjadi 'I'
        return web.json_response({"status": "invalidated", "key_invalidated": data["key"]})
    return web.json_response({"status": "error"}, status=400)

async def queue_forward_handler(request):
    """Menangani lemparan tugas antrean (Consistent Hashing Forwarding)"""
    data = await request.json()
    if data.get("action") == "enqueue":
        # Node 2 menerima lemparan tugas yang bukan hak Node 1
        return web.json_response({"status": "success", "msg_id": "msg_node2_001"})
    return web.json_response({"status": "error"}, status=400)


# --- FIXTURE: MENYALAKAN SERVER NODE 2 ---
@pytest_asyncio.fixture
async def node2_server():
    """
    Fixture ini menyalakan server aiohttp sungguhan di port 5002 
    selama pengujian berlangsung, lalu mematikannya setelah selesai.
    """
    app = web.Application()
    app.router.add_post('/internal/raft', raft_heartbeat_handler)
    app.router.add_post('/internal/cache/invalidate', cache_invalidation_handler)
    app.router.add_post('/internal/queue/forward', queue_forward_handler)
    
    runner = web.AppRunner(app)
    await runner.setup()
    
    # Menjalankan Node 2 di localhost port 5002
    site = web.TCPSite(runner, '127.0.0.1', 5002)
    await site.start()
    
    # Memberikan URL Base ke test_cases
    yield 'http://127.0.0.1:5002'
    
    # Teardown: Mematikan server setelah test selesai
    await runner.cleanup()


# --- PENGUJIAN INTEGRASI JARINGAN (NODE 1 MENGIRIM KE NODE 2) ---

@pytest.mark.asyncio
async def test_network_raft_heartbeat(node2_server):
    """Menguji komunikasi Raft: Node 1 (Leader) mengirim Heartbeat ke Node 2"""
    url = f"{node2_server}/internal/raft"
    payload = {"type": "heartbeat", "leader_id": "node1", "term": 5}
    
    # Simulasi Node 1 mengirim network request sungguhan via aiohttp client
    async with aiohttp.ClientSession() as session:
        async with session.post(url, json=payload) as response:
            assert response.status == 200
            data = await response.json()
            assert data["status"] == "ack"
            assert data["term"] == 5

@pytest.mark.asyncio
async def test_network_cache_invalidation_broadcast(node2_server):
    """Menguji protokol MESI: Node 1 mengirim perintah Invalidate via jaringan"""
    url = f"{node2_server}/internal/cache/invalidate"
    payload = {"action": "invalidate", "key": "Data_Suhu_Sensor"}
    
    async with aiohttp.ClientSession() as session:
        async with session.post(url, json=payload) as response:
            assert response.status == 200
            data = await response.json()
            assert data["status"] == "invalidated"
            assert data["key_invalidated"] == "Data_Suhu_Sensor"

@pytest.mark.asyncio
async def test_network_queue_forwarding(node2_server):
    """Menguji Consistent Hashing: Node 1 melempar Request Queue ke Node 2"""
    url = f"{node2_server}/internal/queue/forward"
    payload = {"action": "enqueue", "queue_name": "tugas_berat", "message": "Hitung AI"}
    
    async with aiohttp.ClientSession() as session:
        async with session.post(url, json=payload) as response:
            assert response.status == 200
            data = await response.json()
            assert data["status"] == "success"
            assert "msg_id" in data