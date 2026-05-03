import pytest
import asyncio
import time
from unittest.mock import MagicMock

# TODO: Sesuaikan dengan import kelas asli Anda
# from queue_node import QueueNode, ConsistentHashing

# --- MOCKING: Consistent Hashing ---
class MockConsistentHashing:
    def __init__(self, nodes):
        self.nodes = nodes
        
    def get_node(self, queue_name):
        # Logika dummy sederhana: berdasarkan panjang nama antrean
        # Tujuannya membuktikan bahwa antrean berbeda bisa diarahkan ke node berbeda
        index = len(queue_name) % len(self.nodes)
        return self.nodes[index]

# --- MOCKING: Persistence (Disk Storage) ---
class MockDiskStorage:
    def __init__(self):
        self.storage = {}

    def save(self, node_id, data):
        self.storage[node_id] = data

    def load(self, node_id):
        return self.storage.get(node_id, {})

# --- MOCKING: Distributed Queue Node ---
class MockQueueNode:
    def __init__(self, node_id, hash_ring, disk):
        self.node_id = node_id
        self.hash_ring = hash_ring
        self.disk = disk
        self.queues = {}          # { queue_name: [ msg1, msg2 ] }
        self.unacked_msgs = {}    # { msg_id: {'queue': queue_name, 'msg': msg, 'timestamp': time} }
        self.msg_counter = 0

    async def enqueue(self, queue_name, message):
        # 1. Consistent Hashing Logic: Cek apakah antrean ini milik node ini
        target_node = self.hash_ring.get_node(queue_name)
        if target_node != self.node_id:
            return {"status": "forwarded", "target": target_node}

        if queue_name not in self.queues:
            self.queues[queue_name] = []
            
        self.msg_counter += 1
        msg_id = f"msg_{self.msg_counter}"
        self.queues[queue_name].append({"id": msg_id, "data": message})
        
        # 2. Persistence: Simpan ke disk setiap ada perubahan
        self._save_state()
        return {"status": "success", "msg_id": msg_id}

    async def dequeue(self, queue_name, client_id):
        target_node = self.hash_ring.get_node(queue_name)
        if target_node != self.node_id:
            return {"status": "forwarded", "target": target_node}

        if queue_name not in self.queues or len(self.queues[queue_name]) == 0:
            return {"status": "empty"}

        # Pop dari antrean utama
        msg = self.queues[queue_name].pop(0)
        
        # 3. At-Least-Once Delivery: Pindahkan ke unacked (menunggu konfirmasi)
        self.unacked_msgs[msg["id"]] = {
            "queue": queue_name,
            "msg": msg,
            "timestamp": time.time(),
            "client_id": client_id
        }
        self._save_state()
        return {"status": "success", "message": msg}

    async def ack(self, msg_id):
        # Klien mengonfirmasi pesan berhasil diproses
        if msg_id in self.unacked_msgs:
            del self.unacked_msgs[msg_id]
            self._save_state()
            return {"status": "success"}
        return {"status": "error", "message": "Msg ID not found or already acked"}

    def check_timeouts(self, timeout_seconds=5):
        # 4. At-Least-Once Delivery: Mengembalikan pesan yang timeout ke antrean
        current_time = time.time()
        expired_msgs = []
        for msg_id, data in self.unacked_msgs.items():
            if current_time - data["timestamp"] > timeout_seconds:
                expired_msgs.append(msg_id)
                
        for msg_id in expired_msgs:
            data = self.unacked_msgs.pop(msg_id)
            queue_name = data["queue"]
            # Kembalikan ke depan antrean agar diproses ulang
            self.queues[queue_name].insert(0, data["msg"])
            
        if expired_msgs:
            self._save_state()

    def _save_state(self):
        state = {"queues": self.queues, "unacked": self.unacked_msgs}
        self.disk.save(self.node_id, state)

    def recover(self):
        # 5. Recovery & Node Failure Handling: Memuat ulang dari disk
        state = self.disk.load(self.node_id)
        if state:
            self.queues = state.get("queues", {})
            self.unacked_msgs = state.get("unacked", {})


# --- FIXTURES ---
@pytest.fixture
def setup_cluster():
    nodes = ["node1", "node2", "node3"]
    hash_ring = MockConsistentHashing(nodes)
    disk = MockDiskStorage()
    node1 = MockQueueNode("node1", hash_ring, disk)
    return node1, hash_ring, disk


# --- PENGUJIAN 1: CONSISTENT HASHING ---
@pytest.mark.asyncio
async def test_consistent_hashing_routing(setup_cluster):
    """Membuktikan antrean didistribusikan ke node yang tepat berdasarkan hash"""
    node1, hash_ring, disk = setup_cluster
    
    # "A" len=1, index=1 -> "node2". Node1 harus mem-forward-nya.
    res_a = await node1.enqueue("A", "pesan_A")
    assert res_a["status"] == "forwarded"
    assert res_a["target"] == "node2"
    
    # "ABC" len=3, index=0 -> "node1". Node1 memprosesnya secara lokal.
    res_b = await node1.enqueue("ABC", "pesan_B")
    assert res_b["status"] == "success"


# --- PENGUJIAN 2: MULTIPLE PRODUCERS & CONSUMERS ---
@pytest.mark.asyncio
async def test_multiple_producers_consumers(setup_cluster):
    """Membuktikan sistem menangani banyak request enqueue & dequeue secara berurutan"""
    node1, _, _ = setup_cluster
    queue_name = "ABC" # Milik node1
    
    # Producer 1 & 2
    await node1.enqueue(queue_name, "Tugas 1")
    await node1.enqueue(queue_name, "Tugas 2")
    
    # Consumer 1
    res1 = await node1.dequeue(queue_name, "client_A")
    assert res1["message"]["data"] == "Tugas 1"
    
    # Consumer 2
    res2 = await node1.dequeue(queue_name, "client_B")
    assert res2["message"]["data"] == "Tugas 2"
    
    # Consumer 3 (Kosong)
    res3 = await node1.dequeue(queue_name, "client_C")
    assert res3["status"] == "empty"


# --- PENGUJIAN 3: AT-LEAST-ONCE DELIVERY (ACK & TIMEOUT) ---
@pytest.mark.asyncio
async def test_at_least_once_delivery(setup_cluster):
    """Membuktikan pesan tidak hilang jika klien gagal memproses (Timeout)"""
    node1, _, _ = setup_cluster
    q_name = "ABC"
    
    await node1.enqueue(q_name, "Tugas Penting")
    
    # Klien menarik pesan
    deq_res = await node1.dequeue(q_name, "client_X")
    msg_id = deq_res["message"]["id"]
    
    # Pastikan pesan pindah ke area 'unacked'
    assert msg_id in node1.unacked_msgs
    assert len(node1.queues[q_name]) == 0
    
    # Simulasi klien GAGAL merespons (Timeout diatur 0 detik agar instan)
    node1.unacked_msgs[msg_id]["timestamp"] = time.time() - 10 # Set waktu ke masa lalu
    node1.check_timeouts(timeout_seconds=5)
    
    # Pesan harus kembali ke antrean utama!
    assert msg_id not in node1.unacked_msgs
    assert len(node1.queues[q_name]) == 1
    
    # Klien mencoba ambil lagi, dan kali ini berhasil memberikan ACK
    deq_res_2 = await node1.dequeue(q_name, "client_Y")
    await node1.ack(deq_res_2["message"]["id"])
    
    # Pesan benar-benar selesai
    assert len(node1.queues[q_name]) == 0
    assert len(node1.unacked_msgs) == 0


# --- PENGUJIAN 4: PERSISTENCE, RECOVERY, & NODE FAILURE ---
@pytest.mark.asyncio
async def test_persistence_and_node_failure(setup_cluster):
    """Membuktikan data tidak hilang saat node mati (direstart) karena disimpan ke disk"""
    node1, hash_ring, disk = setup_cluster
    q_name = "ABC"
    
    # Masukkan data saat sistem hidup
    await node1.enqueue(q_name, "Tugas Sebelum Mati")
    assert len(node1.queues[q_name]) == 1
    
    # SIMULASI NODE MATI (Buat objek Node baru tapi menggunakan disk yang sama)
    restarted_node1 = MockQueueNode("node1", hash_ring, disk)
    
    # Pastikan antrean awalnya kosong karena ini instance memori baru
    assert len(restarted_node1.queues) == 0
    
    # Lakukan RECOVERY (Membaca file dari Disk Storage)
    restarted_node1.recover()
    
    # Verifikasi data kembali seperti semula!
    assert q_name in restarted_node1.queues
    assert restarted_node1.queues[q_name][0]["data"] == "Tugas Sebelum Mati"