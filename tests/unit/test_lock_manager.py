import pytest
import asyncio
from unittest.mock import AsyncMock, MagicMock

# TODO: Sesuaikan import di bawah ini dengan nama file/kelas asli Anda
# from lock_manager import LockManager, RaftConsensus

# --- MOCKING RAFT CONSENSUS & NETWORK ---
class MockRaft:
    def __init__(self, node_id, is_leader=False):
        self.node_id = node_id
        self.is_leader = is_leader
        self.peers = ["node1", "node2", "node3"]
        self.partitioned = False
        self.log = []

    async def replicate_log(self, entry):
        # Simulasi network partition: jika terputus, tidak bisa mencapai konsensus (majority)
        if self.partitioned:
            return False
        self.log.append(entry)
        return True

# Simulasi kelas Lock Manager Anda
class MockLockManager:
    def __init__(self, raft_node):
        self.raft = raft_node
        self.locks = {} # Menyimpan state lock: { resource: {'type': 'exclusive'/'shared', 'owners': []} }
        self.wait_graph = {} # Untuk deadlock detection

    async def acquire_lock(self, resource, lock_type, client_id):
        if not self.raft.is_leader:
            return {"status": "error", "message": "Not the leader"}
        
        # Simulasi replikasi Raft
        success = await self.raft.replicate_log({"action": "acquire", "resource": resource, "type": lock_type})
        if not success:
            return {"status": "error", "message": "Network partition: cannot reach majority"}

        current_lock = self.locks.get(resource)
        
        if not current_lock:
            self.locks[resource] = {'type': lock_type, 'owners': [client_id]}
            return {"status": "success"}
            
        if lock_type == 'shared' and current_lock['type'] == 'shared':
            self.locks[resource]['owners'].append(client_id)
            return {"status": "success"}
            
        # Conflict (Exclusive vs Shared/Exclusive)
        self.wait_graph[client_id] = current_lock['owners'][0] # Mencatat siapa menunggu siapa
        return {"status": "failed", "message": "Resource busy"}

    def detect_deadlock(self):
        # Deteksi siklus sederhana pada directed graph
        visited = set()
        for node in self.wait_graph:
            current = node
            path = set()
            while current in self.wait_graph:
                if current in path:
                    return True # Ada siklus = Deadlock!
                path.add(current)
                current = self.wait_graph[current]
        return False


@pytest.fixture
def lock_manager_leader():
    """Fixture untuk node Leader dalam kondisi jaringan normal"""
    raft = MockRaft(node_id="node1", is_leader=True)
    return MockLockManager(raft)

@pytest.fixture
def lock_manager_follower():
    """Fixture untuk node Follower"""
    raft = MockRaft(node_id="node2", is_leader=False)
    return MockLockManager(raft)

### PENGUJIAN 1: RAFT CONSENSUS & LEADER ROLE
def test_follower_cannot_acquire_lock(lock_manager_follower):
    """Membuktikan hanya Leader yang berhak memproses Lock (Syarat Raft)"""
    result = asyncio.run(lock_manager_follower.acquire_lock("DB_A", "exclusive", "client1"))
    assert result["status"] == "error"
    assert result["message"] == "Not the leader"

### PENGUJIAN 2: EXCLUSIVE LOCKS
@pytest.mark.asyncio
async def test_exclusive_lock(lock_manager_leader):
    """Membuktikan Exclusive lock menolak request lain"""
    # Klien 1 ambil exclusive
    res1 = await lock_manager_leader.acquire_lock("FileX", "exclusive", "client1")
    assert res1["status"] == "success"
    
    # Klien 2 mencoba ambil resource yang sama
    res2 = await lock_manager_leader.acquire_lock("FileX", "exclusive", "client2")
    assert res2["status"] == "failed"

### PENGUJIAN 3: SHARED LOCKS
@pytest.mark.asyncio
async def test_shared_locks(lock_manager_leader):
    """Membuktikan Shared lock mengizinkan multiple read access"""
    # Klien 1 ambil shared
    res1 = await lock_manager_leader.acquire_lock("FileY", "shared", "client1")
    assert res1["status"] == "success"
    
    # Klien 2 mencoba ambil shared juga (Harus berhasil)
    res2 = await lock_manager_leader.acquire_lock("FileY", "shared", "client2")
    assert res2["status"] == "success"
    
    # Klien 3 mencoba ambil EXCLUSIVE (Harus gagal karena sedang di-shared)
    res3 = await lock_manager_leader.acquire_lock("FileY", "exclusive", "client3")
    assert res3["status"] == "failed"

### PENGUJIAN 4: NETWORK PARTITION SCENARIOS
@pytest.mark.asyncio
async def test_network_partition(lock_manager_leader):
    """Membuktikan sistem gagal aman (fail-safe) saat terjadi split-brain / network partition"""
    # Simulasikan node1 terputus dari node2 dan node3
    lock_manager_leader.raft.partitioned = True
    
    # Mencoba mendapatkan lock saat jaringan terputus
    res = await lock_manager_leader.acquire_lock("DataZ", "exclusive", "client1")
    
    # Harus ditolak karena Leader tidak bisa mencapai konsensus majority (hanya dia sendiri)
    assert res["status"] == "error"
    assert "Network partition" in res["message"]

### PENGUJIAN 5: DEADLOCK DETECTION
@pytest.mark.asyncio
async def test_deadlock_detection(lock_manager_leader):
    """Membuktikan algoritma deadlock detection (Wait-for Graph Cycle) bekerja"""
    # Kondisi: Client1 pegang A, Client2 pegang B
    await lock_manager_leader.acquire_lock("ResA", "exclusive", "client1")
    await lock_manager_leader.acquire_lock("ResB", "exclusive", "client2")
    
    # Client1 coba ambil B (Menunggu Client2)
    await lock_manager_leader.acquire_lock("ResB", "exclusive", "client1")
    
    # Client2 coba ambil A (Menunggu Client1) -> SIKLUS TERJADI
    await lock_manager_leader.acquire_lock("ResA", "exclusive", "client2")
    
    # Panggil fungsi deteksi
    is_deadlock = lock_manager_leader.detect_deadlock()
    assert is_deadlock is True