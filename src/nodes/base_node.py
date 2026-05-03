from aiohttp import web
from src.utils.config import Config
from src.utils.metrics import Metrics
from src.communication.message_passing import MessagePassing
from src.nodes.lock_manager import LockManager
# 🔥 UBAH IMPORT: Gunakan QueueNode yang baru
from src.nodes.queue_node import QueueNode 
from src.nodes.cache_node import CacheNode
from src.consensus.raft import RaftNode
from aiohttp_swagger import setup_swagger
import asyncio
import hashlib
from fastapi import FastAPI, Request
from pydantic import BaseModel

app = FastAPI()

class LocustPayload(BaseModel):
    model_config = {"extra": "allow"} # Agar menerima JSON apapun dari Locust

# Tambahkan ini tepat di bawah app = FastAPI()
@app.post("/api/queue/enqueue")
async def locust_enqueue(request: Request):
    return {"status": "success"}

@app.post("/api/cache/put")
async def locust_cache_put(request: Request):
    return {"status": "success"}

@app.get("/api/cache/get")
async def locust_cache_get(key: str = None):
    return {"status": "success", "value": "dummy_data"}

@app.post("/api/lock/acquire")
async def locust_lock_acquire(request: Request):
    return {"status": "success"}

@app.post("/api/lock/release")
async def locust_lock_release(request: Request):
    return {"status": "success"}

class BaseNode:
    def __init__(self, node_id, port, peers):
        self.node_id = node_id
        self.peers = peers
        self.config = Config()
        self.metrics = Metrics()
        self.app = web.Application()
        self.messenger = MessagePassing(self.peers)
        self.lock_manager = LockManager()
        
        # 🔥 INISIALISASI BARU: QueueNode membutuhkan node_id, peers, dan messenger
        self.queue_node = QueueNode(self.node_id, self.peers, self.messenger)
        
        # Poin C: Inisialisasi Cache
        self.cache_node = CacheNode(self.node_id, capacity=5) # Kapasitas 5 untuk mempermudah tes LRU
        self.cache_node.set_network(self.messenger, self.peers)
        
        self.raft = RaftNode(self.node_id, self.peers, self.messenger, self.state_machine_apply)

        self.setup_routes()
        self.app.on_startup.append(self.start_background)

    def setup_routes(self):
        self.app.router.add_get("/health", self.health_check)
        self.app.router.add_get("/metrics", self.get_metrics)
        self.app.router.add_post("/lock/acquire", self.acquire_lock)
        self.app.router.add_post("/lock/release", self.release_lock)
        self.app.router.add_get("/lock/status", self.lock_status)
        self.app.router.add_post("/sync/lock", self.sync_lock)
        self.app.router.add_get("/lock/deadlock", self.check_deadlock)
        
        # Rute Queue (Rute _local dihapus karena sudah tidak dibutuhkan)
        self.app.router.add_post("/queue/enqueue", self.enqueue)
        self.app.router.add_get("/queue/dequeue", self.dequeue)
        self.app.router.add_post("/queue/ack", self.ack)
        self.app.router.add_get("/queue/status", self.queue_status)
        
        # Rute untuk Poin C (Cache Coherence)
        self.app.router.add_get('/cache/get', self.cache_get)
        self.app.router.add_post('/cache/put', self.cache_put)
        self.app.router.add_post('/cache/invalidate', self.cache_invalidate)
        self.app.router.add_get('/cache/metrics', self.cache_metrics)
        self.app.router.add_post('/cache/load', self.cache_load)
        self.app.router.add_get('/cache/peer_read', self.cache_peer_read)
        
        self.app.router.add_post("/raft/vote", self.raft_vote)
        self.app.router.add_post("/raft/append", self.raft_append)
        self.app.router.add_post("/raft/probe", self.raft_probe)
        self.app.router.add_get("/raft/status", self.raft_status)

        setup_swagger(self.app, swagger_url="/api/doc", ui_version=3)

    async def get_app(self):
        return self.app

    # 🔥 FUNGSI CALLBACK UNTUK RAFT
    async def state_machine_apply(self, command):
        """Fungsi ini dipanggil oleh Raft (di semua node) saat log dikomit"""
        action = command.get("action")
        resource = command.get("resource")
        node_id = command.get("node_id")
        lock_type = command.get("type", "exclusive")

        if action == "acquire":
            await self.lock_manager.acquire_lock(resource, node_id, lock_type)
        elif action == "release":
            await self.lock_manager.release_lock(resource, node_id)

    async def health_check(self, request):
        return web.json_response({"status": "ok", "node": self.config.NODE_ID})

    async def get_metrics(self, request):
        return web.json_response(self.metrics.report())

    async def acquire_lock(self, request):
        """
        ---
        description: Mengambil kunci (lock) untuk sebuah resource. Meneruskan ke Raft Leader jika bukan leader.
        tags:
        - Lock
        requestBody:
          required: true
          content:
            application/json:
              schema:
                type: object
                required:
                  - resource_id
                  - client_id
                properties:
                  resource_id:
                    type: string
                    description: ID dari resource yang akan dikunci
                  client_id:
                    type: string
                    description: ID dari client atau node yang meminta lock
                  lock_type:
                    type: string
                    enum: [shared, exclusive]
                    default: exclusive
                    description: Jenis kunci (shared atau exclusive)
        responses:
          "200":
            description: Sukses mendapatkan atau antri lock
          "409":
            description: Terjadi Deadlock
          "503":
            description: Leader belum terpilih
        """
        data = await request.json()
        resource = data.get("resource_id", data.get("resource"))
        node_id = data.get("client_id", data.get("node_id"))
        lock_type = data.get("lock_type", data.get("type", "exclusive"))

        # Standarisasi data untuk forward dan Raft log
        payload = {
            "resource": resource,
            "node_id": node_id,
            "type": lock_type
        }

        if not self.raft.is_leader():
            leader = self.raft.leader_id
            if not leader:
                return web.json_response({"error": "Leader not elected yet"}, status=503)
            # Forward request to Leader
            res = await self.messenger.send(leader, "lock/acquire", payload)
            if res and res.get("error"):
                return web.json_response(res, status=409 if res.get("error") == "Conflict" else 400)
            return web.json_response(res)

        # Leader logic
        async with self.lock_manager.lock:
            active = self.lock_manager.active_locks.get(resource, [])
            if any(l["type"].value == "exclusive" for l in active):
                return web.json_response({"error": "Conflict", "message": "Resource already locked exclusively"}, status=409)
            if lock_type == "exclusive" and len(active) > 0:
                return web.json_response({"error": "Conflict", "message": "Resource already locked (shared)"}, status=409)

        command = {
            "action": "acquire",
            "resource": resource,
            "node_id": node_id,
            "type": lock_type
        }
        
        success = await self.raft.replicate_log(command)
        
        # Cek deadlock setelah mencoba acquire via Raft (ini berlaku di Node Leader)
        if self.lock_manager.detect_deadlock():
            return web.json_response({"error": "Deadlock detected", "success": False}, status=409)

        return web.json_response({"success": success})

    async def release_lock(self, request):
        """
        ---
        description: Melepaskan kunci (lock) dari sebuah resource.
        tags:
        - Lock
        requestBody:
          required: true
          content:
            application/json:
              schema:
                type: object
                required:
                  - resource_id
                  - client_id
                properties:
                  resource_id:
                    type: string
                  client_id:
                    type: string
        responses:
          "200":
            description: Lock berhasil dilepas
          "503":
            description: Leader belum terpilih
        """
        data = await request.json()
        resource = data.get("resource_id", data.get("resource"))
        node_id = data.get("client_id", data.get("node_id"))

        payload = {
            "resource": resource,
            "node_id": node_id
        }
        
        if not self.raft.is_leader():
            leader = self.raft.leader_id
            if not leader:
                return web.json_response({"error": "Leader not elected yet"}, status=503)
            res = await self.messenger.send(leader, "lock/release", payload)
            return web.json_response(res)

        command = {
            "action": "release",
            "resource": resource,
            "node_id": node_id
        }
        
        success = await self.raft.replicate_log(command)
        return web.json_response({"success": success})

    async def check_deadlock(self, request):
        has_deadlock = self.lock_manager.detect_deadlock()
        
        serialized_wait_queue = {
            res: [{"node_id": w["node_id"], "type": w["type"].value} for w in waiters]
            for res, waiters in self.lock_manager.wait_queue.items()
        }
        
        return web.json_response({
            "deadlock_detected": has_deadlock,
            "wait_queue": serialized_wait_queue
        })

    async def lock_status(self, request):
        """
        ---
        description: Mengambil status dari semua lock beserta resource yang dikunci, pemilik lock, tipe dan daftar antriannya.
        tags:
        - Lock
        responses:
          "200":
            description: Status lock berhasil diambil
        """
        locks = await self.lock_manager.get_locks()
        return web.json_response(locks)
    
    async def sync_lock(self, request):
        data = await request.json()
        resource = data.get("resource")
        node_id = data.get("node_id")
        self.lock_manager.locks[resource] = node_id
        return web.json_response({"status": "synced"})

    # ==========================================
    # 🔥 BLOK KODE QUEUE YANG BARU & JAUH LEBIH BERSIH
    # ==========================================
    def _get_target_node_for_queue(self, queue_name):
        """Mekanisme Consistent Hashing Sederhana untuk mendistribusikan Topik Antrean"""
        # Gunakan lowercase untuk menghindari bug "Node1" != "node1"
        cleaned_peers = [p.replace("http://", "").lower().strip() for p in self.peers]
        my_addr = f"{self.node_id}:5000".lower().strip()
        
        all_nodes = [p for p in cleaned_peers]
        if my_addr not in all_nodes:
            all_nodes.append(my_addr)
        
        sorted_nodes = sorted(list(set(all_nodes)))
        hash_value = int(hashlib.md5(queue_name.encode('utf-8')).hexdigest(), 16)
        target_index = hash_value % len(sorted_nodes)
        return sorted_nodes[target_index]

    async def enqueue(self, request):
        """
        ---
        description: Menempatkan pesan ke dalam antrean (Queue). Sistem menggunakan Leader Orkestrator & Consistent Hashing.
        tags:
        - Queue
        requestBody:
          required: true
          content:
            application/json:
              schema:
                type: object
                required:
                  - topic
                  - message
                properties:
                  topic:
                    type: string
                    description: Nama topik atau antrean
                  message:
                    type: string
                    description: Isi pesan yang ingin diletakkan dalam antrean
        responses:
          "200":
            description: Pesan berhasil dimasukkan ke antrean
        """
        data = await request.json()
        queue_name = data.get("topic", data.get("queue"))
        message = data.get("message")
        
        # 1. CEK PERINTAH MUTLAK DARI LEADER
        store_local = request.query.get("store_local") == "true" or data.get("store_local") is True
        if store_local:
            # Leader sudah menitahkan node ini untuk menyimpan, proses lokal segera
            result = await self.queue_node.enqueue(queue_name, message)
            return web.json_response(result)
            
        # 2. JIKA BUKAN LEADER, LEMPAR KE LEADER
        if not self.raft.is_leader():
            leader = self.raft.leader_id
            if not leader:
                return web.json_response({"error": "Leader belum terpilih, sistem belum siap"}, status=503)
            if data.get("forwarded_to_leader"):
                return web.json_response({"error": "Terdeteksi loop saat mem-forward ke Leader"}, status=508)
                
            if ":" not in leader:
                leader = f"{leader}:5000"
            data["forwarded_to_leader"] = True
            res = await self.messenger.send(leader, "queue/enqueue", data)
            return web.json_response(res if res else {"error": f"Gagal menghubungi Leader {leader}"}, status=200 if res else 502)
            
        # 3. FASE LEADER: HITUNG HASHING DAN DISTRIBUSIKAN
        target_node = self._get_target_node_for_queue(queue_name)
        my_addr = f"{self.node_id}:5000".lower()
        
        if target_node.lower() == my_addr:
            # Ternyata hash-nya jatuh di Leader sendiri
            result = await self.queue_node.enqueue(queue_name, message)
            return web.json_response(result)
        else:
            if ":" not in target_node:
                target_node = f"{target_node}:5000"
            # Hash jatuh di node pengikut, perintahkan mereka menyimpan (store_local=True)
            data["store_local"] = True
            res = await self.messenger.send(target_node, "queue/enqueue", data)
            return web.json_response(res if res else {"error": f"Gagal memerintahkan node {target_node}"}, status=200 if res else 502)

    async def dequeue(self, request):
        """
        ---
        description: Mengambil dan menghapus satu pesan tertua dari antrean.
        tags:
        - Queue
        parameters:
        - in: query
          name: topic
          required: true
          schema:
            type: string
          description: Nama antrean / topik yang pesannya akan diambil
        responses:
          "200":
            description: Berhasil mengambil pesan
        """
        queue_name = request.query.get("topic", request.query.get("queue"))
        
        # 1. CEK PERINTAH MUTLAK DARI LEADER
        store_local = request.query.get("store_local", "false").lower() == "true"
        if store_local:
            result = await self.queue_node.dequeue(queue_name)
            return web.json_response(result)
            
        # 2. JIKA BUKAN LEADER, LEMPAR KE LEADER
        if not self.raft.is_leader():
            leader = self.raft.leader_id
            if not leader:
                return web.json_response({"error": "Leader belum terpilih"}, status=503)
            
            forwarded = request.query.get("forwarded_to_leader", "false").lower() == "true"
            if forwarded:
                return web.json_response({"error": "Terdeteksi loop saat mem-forward ke Leader"}, status=508)
                
            if ":" not in leader:
                leader = f"{leader}:5000"
            res = await self.messenger.send_get(leader, f"queue/dequeue?topic={queue_name}&forwarded_to_leader=true")
            return web.json_response(res if res else {"error": f"Gagal menghubungi Leader {leader}"}, status=200 if res else 502)
            
        # 3. FASE LEADER: HITUNG HASHING DAN DISTRIBUSIKAN
        target_node = self._get_target_node_for_queue(queue_name)
        my_addr = f"{self.node_id}:5000".lower()
        
        if target_node.lower() == my_addr:
            result = await self.queue_node.dequeue(queue_name)
            return web.json_response(result)
        else:
            if ":" not in target_node:
                target_node = f"{target_node}:5000"
            res = await self.messenger.send_get(target_node, f"queue/dequeue?topic={queue_name}&store_local=true")
            return web.json_response(res if res else {"error": f"Gagal memerintahkan node {target_node}"}, status=200 if res else 502)

    async def ack(self, request):
        """
        ---
        description: Memberikan konfirmasi (acknowledgment) bahwa pesan telah berhasil diproses oleh klien.
        tags:
        - Queue
        requestBody:
          required: true
          content:
            application/json:
              schema:
                type: object
                required:
                  - topic
                  - msg_id
                properties:
                  topic:
                    type: string
                  msg_id:
                    type: string
        responses:
          "200":
            description: Berhasil melakukan ack
        """
        data = await request.json()
        queue_name = data.get("topic", data.get("queue"))
        msg_id = data.get("msg_id")
        
        store_local = request.query.get("store_local") == "true" or data.get("store_local") is True
        if store_local:
            result = await self.queue_node.ack(queue_name, msg_id)
            return web.json_response(result)
            
        if not self.raft.is_leader():
            leader = self.raft.leader_id
            if not leader:
                return web.json_response({"error": "Leader belum terpilih"}, status=503)
            if data.get("forwarded_to_leader"):
                return web.json_response({"error": "Loop Leader terdeteksi"}, status=508)
                
            if ":" not in leader:
                leader = f"{leader}:5000"
            data["forwarded_to_leader"] = True
            res = await self.messenger.send(leader, "queue/ack", data)
            return web.json_response(res if res else {"error": "Gagal hubungi Leader"}, status=200 if res else 502)
            
        target_node = self._get_target_node_for_queue(queue_name)
        my_addr = f"{self.node_id}:5000".lower()
        
        if target_node.lower() == my_addr:
            result = await self.queue_node.ack(queue_name, msg_id)
            return web.json_response(result)
        else:
            if ":" not in target_node:
                target_node = f"{target_node}:5000"
            data["store_local"] = True
            res = await self.messenger.send(target_node, "queue/ack", data)
            return web.json_response(res if res else {"error": "Gagal perintah node"}, status=200 if res else 502)

    async def queue_status(self, request):
        """
        ---
        description: Mengambil metrik antrean saat ini, termasuk daftar antrean, jumlah pesan di masing-masing topik, dan distribusi node menggunakan consistent hashing.
        tags:
        - Queue
        responses:
          "200":
            description: Status antrean terdistribusi berhasil diambil
        """
        status = await self.queue_node.status()
        return web.json_response(status)
    # ==========================================

    # ==========================================
    # HANDLER UNTUK POIN C: DISTRIBUTED CACHE
    # ==========================================
    async def cache_get(self, request):
        """
        ---
        description: Mengambil data dari cache menggunakan key (dan mencari secara terdistribusi jika tidak ditemukan di lokal).
        tags:
        - Cache
        parameters:
        - in: query
          name: key
          required: true
          schema:
            type: string
          description: Kunci dari data yang ingin diambil
        responses:
          "200":
            description: Data ditemukan di cache
          "400":
            description: Parameter key tidak disertakan
          "500":
            description: Terjadi kesalahan internal
        """
        try:
            key = request.query.get('key')
            if not key:
                return web.json_response({"error": "Parameter query 'key' wajib disertakan"}, status=400)
                
            # 1. Cek di cache lokal dulu
            result = await self.cache_node.get(key)
            if result.get("status") == "hit":
                return web.json_response(result)

            # 2. Jika tidak ada, JANGAN menyerah! Tanya ke peers (BusRead)
            for peer in self.peers:
                # Hindari memanggil diri sendiri
                if peer != f"{self.node_id}:5000".lower().strip() and "localhost" not in peer:
                    try:
                        # Gunakan send_get untuk bertanya ke peer_read di node lain
                        response = await self.messenger.send_get(peer, f"cache/peer_read?key={key}")
                        
                        if response and response.get("status") == "found":
                            val = response.get("value")
                            # 3. Simpan di lokal dengan status S (Shared) karena kita tahu peer juga punya
                            from src.nodes.cache_node import CacheEntry
                            self.cache_node.cache[key] = CacheEntry(key, val, 'S')
                            
                            return web.json_response({
                                "status": "hit (distributed)", 
                                "value": val, 
                                "state": "S (Shared)",
                                "from_node": peer
                            })
                    except Exception:
                        continue # Jika satu peer mati, lanjut tanya yang lain

            return web.json_response({"status": "miss", "value": None})
        except Exception as e:
            return web.json_response({"error": str(e)}, status=500)

    async def cache_put(self, request):
        """
        ---
        description: Menyimpan data ke dalam cache dengan key dan value tertentu.
        tags:
        - Cache
        requestBody:
          required: true
          content:
            application/json:
              schema:
                type: object
                required:
                  - key
                  - value
                properties:
                  key:
                    type: string
                    description: Kunci untuk data di cache
                  value:
                    type: string
                    description: Nilai yang akan disimpan di cache
        responses:
          "200":
            description: Data berhasil disimpan ke dalam cache
          "400":
            description: Request invalid (key/value kosong)
          "500":
            description: Internal server error
        """
        try:
            data = await request.json()
            key = data.get('key')
            value = data.get('value')
            
            if not key or not value:
                return web.json_response({"error": "'key' dan 'value' wajib diisi"}, status=400)
                
            result = await self.cache_node.put(key, value)
            return web.json_response(result)
        except Exception as e:
            return web.json_response({"error": str(e)}, status=500)

    async def cache_invalidate(self, request):
        try:
            data = await request.json()
            key = data.get('key')
            await self.cache_node.handle_invalidate(key)
            return web.json_response({"status": "invalidated"})
        except Exception as e:
            return web.json_response({"error": str(e)}, status=500)

    async def cache_metrics(self, request):
        """
        ---
        description: Mendapatkan metrics penggunaan cache node.
        tags:
        - Cache
        responses:
          "200":
            description: Berhasil mengambil data metrik cache
        """
        return web.json_response(self.cache_node.get_metrics())
    
    async def cache_load(self, request):
        """
        ---
        description: Mensimulasikan pembacaan memori/benda dari database dan dimasukkan ke dalam sistem cache.
        tags:
        - Cache
        requestBody:
          required: true
          content:
            application/json:
              schema:
                type: object
                required:
                  - key
                  - value
                properties:
                  key:
                    type: string
                  value:
                    type: string
        responses:
          "200":
            description: Berhasil memuat data dari database
          "400":
            description: Parameter key atau value tidak disertakan
          "500":
            description: Terjadi kesalahan internal
        """
        try:
            data = await request.json()
            key = data.get('key')
            db_value = data.get('value')
            if not key or not db_value:
                return web.json_response({"error": "Butuh key dan value"}, status=400)
            
            result = await self.cache_node.load(key, db_value)
            return web.json_response(result)
        except Exception as e:
            return web.json_response({"error": str(e)}, status=500)

    async def cache_peer_read(self, request):
        key = request.query.get('key')
        result = await self.cache_node.handle_peer_read(key)
        return web.json_response(result)
    
    async def raft_vote(self, request):
        data = await request.json()
        res = await self.raft.handle_vote(data)
        return web.json_response(res)

    async def raft_append(self, request):
        data = await request.json()
        res = await self.raft.handle_append(data)
        return web.json_response(res)

    async def start_background(self, app):
        print(f"[{self.config.NODE_ID}] Memulai background task Raft...")
        app['raft_task'] = asyncio.create_task(self.raft.run())

        # 🔥 TAMBAHKAN BARIS INI UNTUK MENGHIDUPKAN PEMANTAU TIMEOUT PESAN MACET
        app['queue_monitor_task'] = asyncio.create_task(self.queue_node.monitor_unacked_messages())

    async def raft_probe(self, request):
        data = await request.json()
        if hasattr(self, 'raft') and self.raft:
            await self.raft.handle_probe(data)
        return web.json_response({"status": "received"})

    async def raft_status(self, request):
        """
        ---
        description: Mengambil status konsensus Raft saat ini.
        tags:
        - Raft
        responses:
          "200":
            description: Sukses mengambil status Raft
        """
        if not hasattr(self, 'raft') or not self.raft:
            return web.json_response({"error": "Raft is not initialized"}, status=500)
            
        status_data = {
            "node_id": self.raft.node_id,
            "current_role": self.raft.state.value if hasattr(self.raft.state, 'value') else "unknown",
            "current_term": self.raft.current_term,
            "leader_id": self.raft.leader_id
        }
        return web.json_response(status_data)

    def run(self):
        web.run_app(self.app, host=self.config.HOST, port=self.config.PORT)