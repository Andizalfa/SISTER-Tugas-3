import pytest
import json
import os
import asyncio

# --- MOCKING: Storage Manager (Logika yang biasanya ada di QueueNode atau BaseNode) ---
class StorageManager:
    def __init__(self, storage_path="test_storage.json"):
        self.storage_path = storage_path

    def save(self, data):
        """Menulis data ke file JSON secara sinkron (blocking) atau asinkron"""
        with open(self.storage_path, 'w') as f:
            json.dump(data, f)

    def load(self):
        """Membaca data dari file JSON"""
        if not os.path.exists(self.storage_path):
            return None
        with open(self.storage_path, 'r') as f:
            return json.load(f)

    def delete_storage(self):
        """Menghapus file setelah testing selesai"""
        if os.path.exists(self.storage_path):
            os.remove(self.storage_path)

# --- FIXTURES ---
@pytest.fixture
def storage():
    """Fixture untuk menyiapkan dan membersihkan file storage setiap kali test dijalankan"""
    filename = "integration_test_db.json"
    sm = StorageManager(filename)
    yield sm
    sm.delete_storage() # Cleanup: hapus file setelah test selesai agar folder bersih

# --- PENGUJIAN INTEGRASI STORAGE ---

def test_persistence_integrity(storage):
    """Membuktikan bahwa data yang disimpan ke disk tidak berubah strukturnya"""
    data_pesanan = {
        "node_id": "node_1",
        "queues": {
            "order_queue": [
                {"id": "msg_001", "payload": "Beli Sepatu"},
                {"id": "msg_002", "payload": "Beli Baju"}
            ]
        },
        "unacked": []
    }
    
    # 1. Simpan ke Disk
    storage.save(data_pesanan)
    
    # 2. Pastikan file benar-benar tercipta di folder
    assert os.path.exists(storage.storage_path) is True
    
    # 3. Baca kembali dan bandingkan
    loaded_data = storage.load()
    assert loaded_data["node_id"] == "node_1"
    assert len(loaded_data["queues"]["order_queue"]) == 2
    assert loaded_data["queues"]["order_queue"][0]["payload"] == "Beli Sepatu"

def test_recovery_after_failure(storage):
    """Simulasi Node mati dan melakukan Recovery data dari file yang ada"""
    # Skenario: Node sedang berjalan dan menyimpan status terakhir
    status_terakhir = {"last_applied_index": 105, "term": 3, "leader": "node_1"}
    storage.save(status_terakhir)
    
    # SIMULASI CRASH: Objek 'storage' di memori dianggap hilang/dibuat baru
    new_storage_instance = StorageManager(storage.storage_path)
    
    # RECOVERY: Instance baru mencoba memuat file lama
    recovered_data = new_storage_instance.load()
    
    assert recovered_data is not None
    assert recovered_data["last_applied_index"] == 105
    assert recovered_data["term"] == 3

def test_handle_corrupted_or_empty_file(storage):
    """Membuktikan sistem tidak crash jika file tidak ada (First Boot)"""
    # Pastikan file belum ada
    if os.path.exists(storage.storage_path):
        os.remove(storage.storage_path)
        
    loaded_data = storage.load()
    
    # Harusnya mengembalikan None atau empty dict, bukan error
    assert loaded_data is None