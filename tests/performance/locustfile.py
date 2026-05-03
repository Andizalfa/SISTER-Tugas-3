from locust import HttpUser, task, between
import random
import string

def random_string(length=8):
    """Menghasilkan string acak untuk data payload"""
    return ''.join(random.choices(string.ascii_letters + string.digits, k=length))

class DistributedSystemLoadTest(HttpUser):
    # Waktu tunggu antar-request untuk setiap user (1 hingga 3 detik)
    wait_time = between(1, 3)

    @task(3) # Bobot 3: Task ini akan 3x lebih sering dipanggil daripada yang bobot 1
    def test_queue_enqueue(self):
        """Skenario: Klien secara massal mengirim data ke antrean"""
        payload = {
            "queue_name": "high_traffic_queue",
            "message": f"Order-{random_string(5)}"
        }
        # Gunakan API Gateway endpoint Anda
        with self.client.post("/api/queue/enqueue", json=payload, catch_response=True) as response:
            if response.status_code == 200:
                response.success()
            else:
                response.failure(f"Failed! Status Code: {response.status_code}")

    @task(2)
    def test_cache_put_and_get(self):
        """Skenario: Klien menyimpan data ke cache, lalu segera mengambilnya"""
        key = f"sensor_{random.randint(1, 100)}"
        value = random_string(10)
        
        # 1. Simpan ke Cache
        self.client.post("/api/cache/put", json={"key": key, "value": value})
        
        # 2. Ambil dari Cache
        self.client.get(f"/api/cache/get?key={key}", name="/api/cache/get")

    @task(1)
    def test_lock_acquire_release(self):
        """Skenario: Klien berebut Distributed Lock"""
        client_id = f"user_{random_string(4)}"
        payload = {
            "resource": "shared_db_table",
            "lock_type": "exclusive",
            "client_id": client_id
        }
        
        # Akuisisi lock
        response = self.client.post("/api/lock/acquire", json=payload)
        
        # Jika berhasil dapat lock, lepaskan kembali
        if response.status_code == 200 and response.json().get("status") == "success":
            self.client.post("/api/lock/release", json={"resource": "shared_db_table", "client_id": client_id})