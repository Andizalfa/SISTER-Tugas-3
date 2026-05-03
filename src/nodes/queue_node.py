import asyncio
import uuid
import json
import os
import time

# ==========================================
# 📦 DISTRIBUTED QUEUE NODE (PURE STORAGE MODULE)
# ==========================================
class QueueNode:
    def __init__(self, node_id, peers, messenger):
        self.node_id = node_id
        # peers dan messenger tidak lagi digunakan di sini karena routing 
        # sudah di-handle oleh Leader Orchestrator di base_node.py.
        # Parameter tetap dibiarkan agar tidak error saat inisialisasi di BaseNode.
        
        # State Antrean
        self.queues = {}     # Format: {"nama_queue": [{"msg_id": 1, "payload": "..."}, ...]}
        self.unacked = {}    # Format: {"msg_id": {"queue": "nama", "data": msg, "timestamp": waktu}}
        
        # Konfigurasi At-Least-Once Delivery
        self.ack_timeout = 10.0  # Waktu tunggu (detik) sebelum ditarik ulang
        
        # File Persistence
        self.storage_file = f"queue_data_{self.node_id}.json"
        self.load_from_disk()

    # --- PERSISTENCE LOGIC ---
    def save_to_disk(self):
        data = {
            "queues": self.queues,
            "unacked": self.unacked
        }
        with open(self.storage_file, "w") as f:
            json.dump(data, f)

    def load_from_disk(self):
        if os.path.exists(self.storage_file):
            try:
                with open(self.storage_file, "r") as f:
                    data = json.load(f)
                    self.queues = data.get("queues", {})
                    self.unacked = data.get("unacked", {})
                print(f"[{self.node_id}] 💾 Data antrean dipulihkan dari disk!")
            except Exception as e:
                print(f"[{self.node_id}] ⚠️ Gagal memuat data dari disk: {e}")

    # ==========================================
    # 📥 ENQUEUE (PRODUCER) - HANYA PROSES LOKAL
    # ==========================================
    async def enqueue(self, queue_name, message):
        msg_id = str(uuid.uuid4())
        msg_item = {"msg_id": msg_id, "payload": message}
        
        if queue_name not in self.queues:
            self.queues[queue_name] = []
            
        self.queues[queue_name].append(msg_item)
        self.save_to_disk()
        
        print(f"[{self.node_id}] 📥 Enqueue {msg_id} ke '{queue_name}' berhasil disimpan.")
        return {"status": "success", "msg_id": msg_id, "node_pemroses": self.node_id}

    # ==========================================
    # 📤 DEQUEUE (CONSUMER) - HANYA PROSES LOKAL
    # ==========================================
    async def dequeue(self, queue_name):
        if queue_name in self.queues and len(self.queues[queue_name]) > 0:
            msg_item = self.queues[queue_name].pop(0)
            
            # Catat sebagai unacked (At-Least-Once Delivery)
            self.unacked[msg_item["msg_id"]] = {
                "queue": queue_name,
                "data": msg_item,
                "timestamp": time.time()
            }
            self.save_to_disk()
            
            print(f"[{self.node_id}] 📤 Dequeue {msg_item['msg_id']} dari '{queue_name}' (Menunggu ACK)")
            return {"status": "success", "message": msg_item, "node_pemroses": self.node_id}
        
        return {"status": "empty", "message": None}

    # ==========================================
    # ✅ ACKNOWLEDGEMENT - HANYA PROSES LOKAL
    # ==========================================
    async def ack(self, queue_name, msg_id):
        if msg_id in self.unacked:
            del self.unacked[msg_id]
            self.save_to_disk()
            print(f"[{self.node_id}] ✅ ACK diterima untuk pesan {msg_id}")
            return {"status": "success", "node_pemroses": self.node_id}
            
        return {"status": "error", "reason": "Pesan tidak ditemukan atau sudah ditarik ulang (timeout)"}

    # ==========================================
    # 📊 STATUS
    # ==========================================
    async def status(self):
        return {
            "node_id": self.node_id,
            "jumlah_antrean": {q: len(msgs) for q, msgs in self.queues.items()},
            "menunggu_ack": len(self.unacked)
        }

    # ==========================================
    # ♻️ BACKGROUND TASK: REQUEUE TIMEOUT
    # ==========================================
    async def monitor_unacked_messages(self):
        while True:
            current_time = time.time()
            requeued = False
            
            for msg_id, info in list(self.unacked.items()):
                if current_time - info["timestamp"] > self.ack_timeout:
                    queue_name = info["queue"]
                    msg_item = info["data"]
                    
                    # Kembalikan ke antrean depan agar diproses ulang
                    if queue_name not in self.queues:
                        self.queues[queue_name] = []
                    self.queues[queue_name].insert(0, msg_item)
                    del self.unacked[msg_id]
                    requeued = True
                    
                    print(f"[{self.node_id}] ♻️ TIMEOUT! Mengembalikan {msg_id} ke antrean '{queue_name}'")
                    
            if requeued:
                self.save_to_disk()
                
            await asyncio.sleep(2)