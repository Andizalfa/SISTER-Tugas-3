# Distributed Sync System - Architecture Document

## 1. Overview
Gagal mengelola data dan konkurensi di banyak sistem? **Distributed-Sync-System** adalah sistem terdistribusi kustom (*custom-built distributed system*) yang menangani antrean pesan (*queues*), sinkronisasi status (*cache*), mekanisme konsensus, serta pencegahan konkurensi data (*locks*). Sistem ini dirancang tahan uji dengan algoritma Raft (untuk konsensus pemimpin) dan dikemas ringan menggunakan Python `aiohttp` secara *asynchronous*.

Sistem dipecah menjadi *nodes*. Setiap *node* berfungsi secara setara tetapi berkoordinasi secara otomatis melalui jaringan *Peer-to-Peer* (P2P). Sistem ini kontainerisasinya menggunakan Docker yang sangat mudah di-scale.

---

## 2. Peta Komponen (Component Diagram)
Struktur logika dari satu instansi *node* dalam sistem:

```mermaid
graph TD;
    API[REST API - aiohttp] --> BaseNode[Base Node / Orchestrator];
    BaseNode --> |Consensus| Raft[Raft Consensus Module];
    BaseNode --> |Caching| Cache[Distributed Cache Module - MESI];
    BaseNode --> |Queueing| Queue[Distributed Queue Module];
    BaseNode --> |Locking| LockMgr[Lock Manager - Mutex/Deadlock Detector];
    BaseNode --> |P2P| Network[Message Passing / Communication];
    Network <--> |HTTP Requests| OtherNodes[Other Peers/Nodes];
```

Setiap node menjalankan `BaseNode` yang bertumpu pada sub-modul independen.

---

## 3. Penjelasan Sub-Sistem

### 3.1. Konsensus (Raft Algorithm)
File: `src/consensus/raft.py`
Karena kita memiliki sistem terdistribusi, kita memerlukan satu pemimpin sesekali (terutama untuk manajemen lock dan antrean terpusat secara logika). 
- **States:** Follower, Candidate, Leader.
- **Election:** Menggunakan fungsi `start_election()` di mana node meminta *votes* ke *peers*. Pemenangnya mendapatkan suara terbanyak (> 50%).
- **Fail-Over:** Memiliki sistem *heartbeat*. Jika Leader mati, Followers otomatis memulai ulang pemilu (Election).
- **Deadlock Probe:** Di Raft module ini juga sudah di-expand logic-nya (custom) yang bisa mendeteksi `wait-for` cycle melalui *Probe* message.

### 3.2. Distributed Cache (Protokol MESI & LRU)
File: `src/nodes/cache_node.py`
Sebagai ganti Redis, sistem menggunakan *custom in-memory cache*.
- **LRU (Least Recently Used):** Menggunakan bawaan `OrderedDict` pada Python agar saat kapasitas memori tersentuh, elemen *cache* yang paling jarang diakses akan dihilangkan otomatis.
- **MESI Protocol:** 
  - **M**odified: Node telah memodifikasi nilai baru.
  - **E**xclusive: Data baru di *load* dari DB dan diretas *exclusive* oleh suatu node.
  - **S**hared: Data diambil via P2P Read dari *peer* (disalin dari node lain yang punya).
  - **I**nvalid: Broadcast *"invalidate"* telah dikirim suatu node.

### 3.3. Distributed Queue (Message Broker)
File: `src/nodes/queue_node.py`
Manajemen broker sistem *At-Least-Once Delivery*.
- **Persistence:** Di-save lokal per node di disk (`queue_data_{node_id}.json`). Bisa di-recover kapan saja.
- **Logic:** Semua Enqueue dan Dequeue diarahkan (via Orchestrator) ke **Leader** (node Raft yang menang).
- **Ack/Requeue Timeout:** Jika node worker men-dequeue sebuah antrean tapi mati/gagal membalas `ACK` melewati `ack_timeout` (10 detik), leader akan mengembalikan pesan ke antrean depan agar tidak ada pesan tertelan.

### 3.4. Lock Manager (Mutual Exclusion)
File: `src/nodes/lock_manager.py`
Mengelola *Share* and *Exclusive* Lock atas antrean antrean operasi / data agar tidak bertabrakan.
- **Shared vs Exclusive:** Shared lock mengizinkan baca berkelompok, Exclusive block 1 akses modifikasi penuh.
- **Deadlock Detection (Wait-For-Graph / WFG):** Menganalisis apakah antrian sistem terkunci *(Deadlock)* menggunakan manipulasi graf `DFS` atas siklus "A menunggu B, B menunggu C, C menunggu A".

### 3.5. Komunikasi (Message Passing)
File: `src/communication/message_passing.py`
Tidak menggunakan RabbitMQ/Kafka, murni `aiohttp` requests (REST/RPC). Menghandle:
- HTTP `POST` untuk send broadcast (seperti vote, invalidate cache, dll).
- HTTP `GET` untuk peer read (baca cache peer lain).

---

## 4. Infrastruktur Pengerahan (Deployment Topology)
File: `docker/docker-compose.yml`

Sistem dirancang sebagai **Dockerized Microservices** dalam 1 Virtual Network (`sync_network`).
- Variabel lingkungan (Environment Vars) dialirkan `.env` mendefinisikan *Peers* yang saling mengenali (P2P Discovery statis berdasarkan identitas Docker Compose `node1`, `node2`, `node3`).
- Replikasi horizontalnya sangat tinggi. Tinggal menyalin blok `node` di docker-compose.yml lalu injeksi `NODE_ID` baru.

---

## 5. Flow of Operation (Contoh: Menulis Data)
Jika Client mengetuk Node 2 (`http://localhost:5002`) untuk mengantre (*Enqueue*) pesan pesanan e-commerce baru:
1. Client -> POST `/queue/enqueue` ke **Node 2**.
2. **Node 2** mengecek Konsensus: "Apakah saya Leader?".
3. Kebetulan **Node 1** adalah Raft Leader. Node 2 mengalihkan *(forward)* permintaan Enqueue ke **Node 1**.
4. **Node 1** (Queue) memasukkan data ke log dan persistensi disk.
5. **Node 1** mengembalikan ID pesan yang aman. **Node 2** memunculkannya ke Client. 
*(Semua ini terjadi di bawah permukaan HTTP Request-Response)*