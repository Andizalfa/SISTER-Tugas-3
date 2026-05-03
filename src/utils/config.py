# src/utils/config.py
import os
import hashlib

class Config:
    NODE_ID = os.getenv("NODE_ID", "node1")
    # 🔥 Ubah HOST menjadi 0.0.0.0 agar bisa diakses di dalam Docker
    HOST = os.getenv("HOST", "0.0.0.0") 
    PORT = int(os.getenv("PORT", 5000))

    # Daftar semua node akan diambil dari docker-compose
    PEERS = os.getenv(
        "PEERS",
        "node1:5000,node2:5000,node3:5000"
    ).split(",")

def get_node_for_task(task_id, peers):
    nodes = sorted(peers)
    hash_val = int(hashlib.md5(task_id.encode()).hexdigest(), 16)
    index = hash_val % len(nodes)
    return nodes[index]