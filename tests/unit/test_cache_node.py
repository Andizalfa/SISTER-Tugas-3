import pytest
import asyncio
from collections import OrderedDict

# TODO: Sesuaikan dengan import kelas asli Anda
# from cache_node import CacheNode, MESIProtocol

# --- MOCKING: Jaringan Antar Node ---
class MockNetwork:
    def __init__(self):
        self.nodes = {}

    def register(self, node):
        self.nodes[node.node_id] = node

    async def broadcast_invalidate(self, sender_id, key):
        for node_id, node in self.nodes.items():
            if node_id != sender_id:
                await node.receive_invalidate(key)

    async def peer_read(self, sender_id, key):
        for node_id, node in self.nodes.items():
            if node_id != sender_id and key in node.cache and node.cache[key]['state'] != 'I':
                return node.cache[key]['value']
        return None

# --- MOCKING: Distributed Cache Node (MESI & LRU) ---
class MockCacheNode:
    def __init__(self, node_id, network, capacity=3):
        self.node_id = node_id
        self.network = network
        self.capacity = capacity
        # Menggunakan OrderedDict untuk simulasi LRU (Least Recently Used)
        self.cache = OrderedDict() 
        self.metrics = {
            "hits": 0, "misses": 0, "evictions": 0,
            "invalidations_sent": 0, "invalidations_received": 0
        }
        self.network.register(self)

    async def get(self, key):
        if key in self.cache and self.cache[key]['state'] != 'I':
            self.metrics["hits"] += 1
            # Pindahkan ke akhir untuk menandakan baru saja diakses (LRU)
            self.cache.move_to_end(key)
            return self.cache[key]['value']
        
        self.metrics["misses"] += 1
        
        # Coba minta dari tetangga (Peer Read)
        peer_value = await self.network.peer_read(self.node_id, key)
        if peer_value:
            self._insert_to_cache(key, peer_value, 'S') # Shared
            return peer_value
            
        # Jika tetangga tidak punya, ambil dari Database dummy
        db_value = f"db_data_for_{key}"
        self._insert_to_cache(key, db_value, 'E') # Exclusive
        return db_value

    async def put(self, key, value):
        # Update Propagations & Invalidation
        self._insert_to_cache(key, value, 'M') # Modified
        self.metrics["invalidations_sent"] += 1
        await self.network.broadcast_invalidate(self.node_id, key)

    async def receive_invalidate(self, key):
        if key in self.cache:
            self.cache[key]['state'] = 'I' # Invalid
            self.metrics["invalidations_received"] += 1

    def _insert_to_cache(self, key, value, state):
        # Cache Replacement Policy (LRU)
        if key not in self.cache and len(self.cache) >= self.capacity:
            # Hapus item pertama (yang paling lama tidak diakses)
            self.cache.popitem(last=False)
            self.metrics["evictions"] += 1
            
        self.cache[key] = {'value': value, 'state': state}
        self.cache.move_to_end(key)


# --- FIXTURES ---
@pytest.fixture
def cache_cluster():
    network = MockNetwork()
    node1 = MockCacheNode("node1", network, capacity=3)
    node2 = MockCacheNode("node2", network, capacity=3)
    node3 = MockCacheNode("node3", network, capacity=3)
    return network, node1, node2, node3


# --- PENGUJIAN 1: MULTIPLE NODES & MESI (E & S STATES) ---
@pytest.mark.asyncio
async def test_mesi_exclusive_and_shared(cache_cluster):
    """Membuktikan status E (Exclusive) dan S (Shared) antar multiple nodes"""
    _, node1, node2, _ = cache_cluster
    
    # Node 1 memanggil data yang belum ada di cache manapun
    val1 = await node1.get("Produk_A")
    assert node1.cache["Produk_A"]['state'] == 'E'
    assert val1 == "db_data_for_Produk_A"
    
    # Node 2 memanggil data yang sama. Harus mengambil dari Node 1 (Peer Read)
    val2 = await node2.get("Produk_A")
    assert node2.cache["Produk_A"]['state'] == 'S'
    # Nilai harus sama membuktikan sharing berhasil
    assert val1 == val2 


# --- PENGUJIAN 2: UPDATE PROPAGATION & INVALIDATION (M & I STATES) ---
@pytest.mark.asyncio
async def test_mesi_modified_and_invalid(cache_cluster):
    """Membuktikan status M (Modified) akan memicu status I (Invalid) di node lain"""
    _, node1, node2, _ = cache_cluster
    
    # Keduanya memiliki data yang sama (Shared)
    await node1.get("Produk_B")
    await node2.get("Produk_B")
    
    # Node 1 melakukan UPDATE (Put)
    await node1.put("Produk_B", "harga_baru_99")
    
    assert node1.cache["Produk_B"]['state'] == 'M'
    assert node1.metrics["invalidations_sent"] == 1
    
    # Node 2 harus otomatis ditandai sebagai Invalid
    assert node2.cache["Produk_B"]['state'] == 'I'
    assert node2.metrics["invalidations_received"] == 1


# --- PENGUJIAN 3: CACHE REPLACEMENT POLICY (LRU) ---
@pytest.mark.asyncio
async def test_lru_replacement_policy(cache_cluster):
    """Membuktikan kebijakan LRU membuang data terlama saat kapasitas penuh"""
    _, node1, _, _ = cache_cluster
    
    # Isi cache sampai batas (Kapasitas = 3)
    await node1.put("K1", "V1")
    await node1.put("K2", "V2")
    await node1.put("K3", "V3")
    
    assert len(node1.cache) == 3
    assert "K1" in node1.cache
    
    # Masukkan data ke-4. "K1" adalah yang paling lama, harus terbuang (Evicted)
    await node1.put("K4", "V4")
    
    assert len(node1.cache) == 3
    assert "K1" not in node1.cache
    assert "K4" in node1.cache
    assert node1.metrics["evictions"] == 1


# --- PENGUJIAN 4: PERFORMANCE MONITORING & METRICS ---
@pytest.mark.asyncio
async def test_performance_metrics(cache_cluster):
    """Membuktikan semua metrik dicatat dengan benar"""
    _, node1, _, _ = cache_cluster
    
    # Miss: belum ada data
    await node1.get("Kunci_Baru")
    assert node1.metrics["misses"] == 1
    
    # Hit: data sudah ada
    await node1.get("Kunci_Baru")
    await node1.get("Kunci_Baru")
    assert node1.metrics["hits"] == 2