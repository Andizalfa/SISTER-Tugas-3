import aiohttp
import asyncio

class MessagePassing:
    def __init__(self, peers):
        self.peers = peers

    async def send(self, peer, endpoint, data):
        # 🔥 FIX 1: Tambahkan port 5000 secara otomatis jika tidak ada port
        if ":" not in peer:
            peer = f"{peer}:5000"
            
        url = f"http://{peer}/{endpoint}"
        
        # 🔥 FIX 2: Bungkus dengan try-except agar node tidak crash jika koneksi gagal
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=data) as resp:
                    return await resp.json()
        except Exception as e:
            print(f"⚠️ Gagal mengirim ke {url}: {e}")
            return None
        
    # =========================================================
    # 🔥 TAMBAHKAN FUNGSI INI SEBAGAI JEMBATAN UNTUK CACHE NODE
    # =========================================================
    async def send_message(self, target_url, endpoint, payload):
        """Meneruskan pemanggilan send_message ke fungsi send bawaan."""
        return await self.send(target_url, endpoint, payload)
        
    # 🔥 TAMBAHKAN FUNGSI INI DI DALAM KELAS MessagePassing
    async def send_get(self, target_url, endpoint):
        """Meneruskan HTTP GET request ke node lain."""
        # 1. Pastikan selalu ada 'http://' di depan URL
        if not target_url.startswith("http"):
            target_url = f"http://{target_url}"
            
        url = f"{target_url.rstrip('/')}/{endpoint.lstrip('/')}"
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as response:
                    return await response.json()
        except Exception as e:
            # 2. Gunakan getattr agar tidak crash jika self.node_id tidak ada
            n_id = getattr(self, 'node_id', 'Unknown')
            print(f"[{n_id}] ⚠️ Gagal meneruskan GET ke {url}: {e}")
            return {"error": str(e)}

    async def broadcast(self, endpoint, data):
        tasks = []
        for peer in self.peers:
            tasks.append(self.send(peer, endpoint, data))
        return await asyncio.gather(*tasks, return_exceptions=True)