import asyncio
from collections import OrderedDict

class CacheEntry:
    def __init__(self, key, value, state='E'):
        self.key = key
        self.value = value
        self.state = state  # M (Modified), E (Exclusive), S (Shared), I (Invalid)

class CacheNode:
    def __init__(self, node_id, capacity=5):
        self.node_id = node_id
        self.capacity = capacity
        # Menggunakan OrderedDict untuk implementasi LRU (Least Recently Used)
        self.cache = OrderedDict()
        
        # C5: Performance monitoring & metrics collection
        self.metrics = {
            "hits": 0,
            "misses": 0,
            "evictions": 0,
            "invalidations_sent": 0,
            "invalidations_received": 0,
            "peer_reads_served": 0
        }
        self.messenger = None
        self.peers = []

    def set_network(self, messenger, peers):
        self.messenger = messenger
        self.peers = peers

    def _manage_capacity(self):
        if len(self.cache) >= self.capacity:
            self.cache.popitem(last=False)
            self.metrics["evictions"] += 1

    async def get(self, key):
        if key in self.cache and self.cache[key].state != 'I':
            # C4: LRU - Pindahkan item yang baru diakses ke akhir (dianggap paling baru digunakan)
            self.cache.move_to_end(key)
            self.metrics["hits"] += 1
            return {"status": "hit", "value": self.cache[key].value, "state": self.cache[key].state}
        
        self.metrics["misses"] += 1
        return {"status": "miss", "value": None}
    
    async def load(self, key, db_value):
        """Simulasi membaca data baru dari Database (Memicu E atau S)"""
        self._manage_capacity()
        
        found_in_peer = False
        peer_value = None

        # Tanya node lain: "Ada yang punya data ini nggak?"
        if self.messenger:
            for peer in self.peers:
                if peer != f"{self.node_id}:5000" and "localhost" not in peer:
                    resp = await self.messenger.send_get(peer, f"cache/peer_read?key={key}")
                    if resp and resp.get("status") == "found":
                        found_in_peer = True
                        peer_value = resp.get("value")
                        break

        if found_in_peer:
            # Jika teman punya, kita salin nilainya dan status kita jadi Shared (S)
            self.cache[key] = CacheEntry(key, peer_value, 'S')
            return {"status": "loaded", "state": "S (Shared)", "message": "Disalin dari node lain"}
        else:
            # Jika tidak ada yang punya, kita ambil dari DB dan pegang secara Exclusive (E)
            self.cache[key] = CacheEntry(key, db_value, 'E')
            return {"status": "loaded", "state": "E (Exclusive)", "message": "Baru dari DB"}

    async def put(self, key, value):
        if key in self.cache:
            # Update cache yang ada
            self.cache.move_to_end(key)
        else:
            # C4: Implementasi evakuasi (Replacement Policy LRU) jika kapasitas penuh
            if len(self.cache) >= self.capacity:
                self.cache.popitem(last=False) # Hapus item yang paling awal (Least Recently Used)
                self.metrics["evictions"] += 1
        
        # C1: MESI - Jika kita menulis data, status menjadi Modified (M)
        self.cache[key] = CacheEntry(key, value, 'M')
        
        # C3: Handle cache invalidation & update propagation
        if self.messenger:
            await self._broadcast_invalidate(key)
            
        return {"status": "success", "message": f"Kunci '{key}' disimpan dengan status Modified (M)"}

    async def handle_invalidate(self, key):
        """Merespons perintah invalidasi dari node lain."""
        if key in self.cache:
            # C1: MESI - Ubah status menjadi Invalid (I)
            self.cache[key].state = 'I'
            self.metrics["invalidations_received"] += 1
            return True
        return False
    
    async def handle_peer_read(self, key):
        """Merespons pertanyaan dari node lain"""
        if key in self.cache and self.cache[key].state != 'I':
            # Jika kita punya datanya dan node lain mau baca, status kita turun menjadi Shared (S)
            self.cache[key].state = 'S'
            self.metrics["peer_reads_served"] += 1
            return {"status": "found", "value": self.cache[key].value}
        return {"status": "not_found"}

    async def _broadcast_invalidate(self, key):
        """Mengirimkan sinyal invalidasi ke semua node (C2 & C3)."""
        self.metrics["invalidations_sent"] += 1
        for peer in self.peers:
            # Kirim ke node lain, jangan kirim ke diri sendiri
            if peer != f"{self.node_id}:5000" and "localhost" not in peer:
                # Fire and forget (Asynchronous update propagation)
                asyncio.create_task(
                    self.messenger.send_message(peer, "cache/invalidate", {"key": key})
                )

    def get_metrics(self):
        return {
            "node_id": self.node_id,
            "kapasitas": f"{len(self.cache)}/{self.capacity}",
            "metrics": self.metrics,
            "isi_cache": {k: f"{v.value} (Status: {v.state})" for k, v in self.cache.items()}
        }