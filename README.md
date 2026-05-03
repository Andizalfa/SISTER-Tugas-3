# Distributed Sync System

**Distributed Sync System** adalah platform terdistribusi (*peer-to-peer*) buatan khusus (*custom-built*) yang dirancang untuk mengelola sinkronisasi data, antrean pesan, dan konkurensi di antara beberapa node tanpa bergantung pada infrastruktur eksternal seperti Redis, RabbitMQ, atau ZooKeeper. 

Proyek ini dibangun murni menggunakan Python secara *asynchronous* (`aiohttp`) dengan unjuk kerja tinggi dan dikemas rapi menggunakan Docker untuk kemudahan skala dan _deployment_.

---

## âœ¨ Fitur Utama

Sistem ini terdiri dari 4 pilar utama yang saling terintegrasi:

1. **Raft Consensus Module** (`src/consensus/raft.py`)
   - Algoritma pemilihan pemimpin (*Leader Election*) yang tahan uji (*fault-tolerant*).
   - Memastikan selalu ada satu Node *Leader* (Orchestrator) yang mengkoordinasikan aksi sentral (seperti pengelolaan antrean & *locks*).
   
2. **Distributed Cache (MESI & LRU)** (`src/nodes/cache_node.py`)
   - *In-memory cache* terdistribusi yang direplikasi antar *node*.
   - Menerapkan protokol koherensi **MESI** (Modified, Exclusive, Shared, Invalid) untuk konsistensi data.
   - Kebijakan pergantian *cache* menggunakan pola **LRU** (*Least Recently Used*).

3. **Distributed Queue** (`src/nodes/queue_node.py`)
   - *Message broker* dengan jaminan pengiriman **At-Least-Once**.
   - Menyimpan *state* data ke disk lokal (*persistence*) untuk bertahan dari kasus *node failure*.
   - Memiliki mekanisme *Timeout* yang otomatis mengembalikan pesan tak terbalas (un-acked) kembali ke antrean.

4. **Lock Manager & Deadlock Detection** (`src/nodes/lock_manager.py`)
   - Pengaturan *mutual exclusion* dengan model *Shared* dan *Exclusive locks*.
   - Pencegahan *Deadlock* otomatis berbasis grafik DFS (*Wait-For-Graph/Probe*).

---

## ðŸ› ï¸  Tech Stack

- **Bahasa:** Python 3.9+
- **Framework:** `aiohttp` (Asynchronous HTTP Web Server & Client)
- **Deployment:** Docker & Docker Compose
- **Testing & Benchmarks:** `pytest` (Unit/Integration) & `locust` (Performance Load Testing)

---

## ðŸ“‚ Struktur Repositori

```text
â”œâ”€â”€ benchmarks/             # Skenario pengujian beban sistem menggunakan Locust
â”œâ”€â”€ docker/                 # Berkas-berkas Docker (Dockerfile & docker-compose.yml)
â”œâ”€â”€ docs/                   # Dokumentasi teknis sistem
â”‚   â”œâ”€â”€ architecture.md     # Rincian diagram dan arsitektur sistem
â”‚   â””â”€â”€ deployment_guide.md # Panduan instalasi, log, dan scaling sistem
â”œâ”€â”€ src/                    # Source code utama
â”‚   â”œâ”€â”€ communication/      # P2P HTTP message passing
â”‚   â”œâ”€â”€ consensus/          # Mekanisme Raft
â”‚   â”œâ”€â”€ nodes/              # Implementasi Modul: Orchestrator, Queue, Cache, Lock
â”‚   â””â”€â”€ utils/              # Pengaturan config & pencatatan metrics
â”œâ”€â”€ tests/                  # Script automasi untuk Unit dan Integration Tests
â”œâ”€â”€ main.py                 # Titik masuk utama aplikasi (Entrypoint)
â””â”€â”€ requirements.txt        # Daftar dependensi Python
```

---

## ðŸš€ Memulai Cepat (Quick Start)

Untuk mencoba menjalankan jaringan lokal sistem ini di komputer Anda menggunakan **Docker**, cukup jalankan tahap singkat di bawah.

**1. Persiapkan Environment:**  
Buat/pastikan file `.env` sudah ada di *root folder* dengan setelan *peers*:
```ini
PEERS=node1:5000,node2:5000,node3:5000
```

**2. Jalankan Cluster dengan Docker Compose:**
```bash
docker-compose -f docker/docker-compose.yml up --build -d
```

**3. Pemantauan Logs:**
Melihat proses *Leader Election* antar 3 node secara langsung.
```bash
docker-compose -f docker/docker-compose.yml logs -f
```

Untuk petunjuk implementasi dan penjelasan yang lebih esensial, silakan merujuk pada:
- ðŸ“– **[Deployment Guide](docs/deployment_guide.md)** â€” Cara konfigurasi dan meng-scale/manajemen node.
- ðŸ§‘â€ ðŸ’» **[Architecture Document](docs/architecture.md)** â€” Cara kerja struktur mesin inti sistem.

---

## 🧪 Testing & Benchmarking

Jika Anda ingin menguji kekuatan skenario sistem terdistribusi ini secara lokal:
1. **Unit & Integration Test:** (Jalankan via host/shell lokal, bukan Docker)
   ```bash
   pytest tests/
   ```
2. **Performance Benchmarks:** (Simulasi antrean ribuan request ke Node)
   ```bash
   locust -f benchmarks/load_test_scenarios.py --host=http://localhost:5001
   ```