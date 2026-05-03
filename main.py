import sys
import os
import asyncio
from aiohttp import web
from src.nodes.base_node import BaseNode

# Memastikan Python dapat membaca folder 'src' sebagai modul
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

async def start_app():
    try:
        # D4: Mengambil konfigurasi dari Environment Variables (.env)
        node_id = os.getenv("NODE_ID", "unknown_node")
        host = os.getenv("HOST", "0.0.0.0")
        port = int(os.getenv("PORT", "5000"))
        
        # D3: Support untuk scaling nodes secara dinamis
        # Mengambil daftar PEERS dari .env (contoh: "node1:5000,node2:5000")
        raw_peers = os.getenv("PEERS", "")
        all_peers_list = [p.strip() for p in raw_peers.split(",") if p.strip()]
        
        # Filter agar node tidak memasukkan dirinya sendiri ke daftar peers
        # Kita asumsikan alamat internal di docker adalah container_name:port
        my_address = f"{node_id}:{port}"
        peers = [p for p in all_peers_list if p != my_address]

        print(f"==========================================")
        print(f"🚀 Memulai node: {node_id}")
        print(f"🌐 Binding pada: {host}:{port}")
        print(f"🔗 Peers terdeteksi: {peers}")
        print(f"==========================================")
        
        # Inisialisasi BaseNode dengan data dinamis
        # Pastikan class BaseNode Anda di base_node.py menerima argumen ini
        node = BaseNode(node_id, port, peers)
        
        # Menjalankan server aiohttp secara async
        app = await node.get_app() # Pastikan ada fungsi ini di BaseNode untuk setup routes
        
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, host, port)
        await site.start()

        # Menjaga agar main loop tetap berjalan
        while True:
            await asyncio.sleep(3600)
            
    except KeyboardInterrupt:
        print(f"\n[!] Node {node_id} dimatikan secara manual.")
    except Exception as e:
        print(f"\n[X] Terjadi kesalahan fatal: {e}")
        raise e

if __name__ == "__main__":
    asyncio.run(start_app())