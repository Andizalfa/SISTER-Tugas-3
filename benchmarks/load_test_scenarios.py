import asyncio
import httpx
import time
import statistics
from typing import List

# --- KONFIGURASI ---
BASE_URL = "http://127.0.0.1:8000"
TOTAL_REQUESTS = 100  # Jumlah request per skenario
CONCURRENT_CLIENTS = 10 # Jumlah client yang berjalan bersamaan

class BenchmarkSuite:
    def __init__(self):
        self.results = {}

    async def run_scenario(self, name: str, func):
        print(f"🚀 Menjalankan Skenario: {name}...")
        latencies = []
        start_time = time.perf_counter()

        async with httpx.AsyncClient(timeout=30.0) as client:
            tasks = [func(client) for _ in range(TOTAL_REQUESTS)]
            # Menjalankan dengan batas konkurensi agar tidak membebani OS berlebihan
            for i in range(0, len(tasks), CONCURRENT_CLIENTS):
                batch = tasks[i:i + CONCURRENT_CLIENTS]
                batch_results = await asyncio.gather(*batch)
                latencies.extend([r for r in batch_results if r is not None])

        end_time = time.perf_counter()
        total_duration = end_time - start_time
        
        if latencies:
            self.results[name] = {
                "total_time": total_duration,
                "avg": statistics.mean(latencies),
                "min": min(latencies),
                "max": max(latencies),
                "rps": len(latencies) / total_duration
            }
            print(f"✅ {name} Selesai.\n")
        else:
            print(f"❌ {name} Gagal mendapatkan data.\n")

    # --- FUNGSI TESTER ---

    async def test_consensus_replication(self, client: httpx.AsyncClient):
        """Simulasi penulisan data yang membutuhkan replikasi antar node"""
        start = time.perf_counter()
        try:
            resp = await client.post(f"{BASE_URL}/api/cache/put", json={"key": "bench", "value": "123"})
            if resp.status_code == 200:
                return time.perf_counter() - start
        except Exception:
            return None

    async def test_lock_contention(self, client: httpx.AsyncClient):
        """Simulasi perebutan lock oleh banyak client sekaligus"""
        start = time.perf_counter()
        try:
            # Mencoba acquire lalu langsung release
            resp = await client.post(f"{BASE_URL}/api/lock/acquire", json={
                "resource": "shared_resource", "client_id": "bench_client"
            })
            if resp.status_code == 200:
                return time.perf_counter() - start
        except Exception:
            return None

    async def test_queue_burst(self, client: httpx.AsyncClient):
        """Simulasi lonjakan pesan masuk ke antrean"""
        start = time.perf_counter()
        try:
            resp = await client.post(f"{BASE_URL}/api/queue/enqueue", json={
                "queue_name": "burst_test", "message": "payload"
            })
            if resp.status_code == 200:
                return time.perf_counter() - start
        except Exception:
            return None

    def print_report(self):
        print("="*60)
        print(f"{'LAPORAN HASIL BENCHMARK SISTEM TERDISTRIBUSI':^60}")
        print("="*60)
        print(f"{'Skenario':<25} | {'Avg (ms)':<10} | {'Min (ms)':<10} | {'RPS':<10}")
        print("-" * 60)
        for name, data in self.results.items():
            print(f"{name:<25} | {data['avg']*1000:<10.2f} | {data['min']*1000:<10.2f} | {data['rps']:<10.2f}")
        print("="*60)

async def main():
    bench = BenchmarkSuite()
    
    # Jalankan serangkaian tes
    await bench.run_scenario("Write Replication", bench.test_consensus_replication)
    await bench.run_scenario("Lock Contention", bench.test_lock_contention)
    await bench.run_scenario("Queue Burst", bench.test_queue_burst)
    
    # Tampilkan tabel hasil
    bench.print_report()

if __name__ == "__main__":
    asyncio.run(main())