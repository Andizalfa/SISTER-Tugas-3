# Deployment Guide - Distributed Sync System

Dokumen ini menjelaskan langkah-langkah secara mendetail untuk menjalankan dan menyebarkan (*deploy*) Distributed Sync System. Sistem ini telah dikonfigurasi menggunakan Docker dan Docker Compose, sehingga seluruh *environment* dapat berjalan dengan konsisten tanpa memperdulikan sistem operasi dasar pengguna.

---

## 1. Prasyarat (Prerequisites)

Sebelum melakukan *deployment*, pastikan lingkungan (*environment*) server atau mesin lokal Anda telah memenuhi spesifikasi berikut:
- **Docker** (versi 20.10.x atau terbaru)
- **Docker Compose** (versi 1.29.x atau versi v2 terbaru)
- Akses ke Terminal/Console (Bash, Zsh, atau PowerShell)
- Git (opsional, untuk *cloning repository*)

---

## 2. Langkah-langkah Deployment

### Langkah 2.1: Persiapan Repository
Buka terminal dan arahkan *working directory* ke root *folder* proyek.

```bash
cd Distributed-Sync-System
```

### Langkah 2.2: Setup Environment Variables
Sistem terdistribusi ini sangat bergantung pada berkas `.env` di direktori utama (root) untuk mengenali *peers* atau node tetangganya di dalam jaringan.
Buatlah file `.env` di root direktori (jika belum ada), dan pastikan isinya mencerminkan *node* yang akan dijalankan:

```ini
# .env file

# Daftar semua host dan port node dalam jaringan sinkronisasi (Gunakan container_name:port)
PEERS=node1:5000,node2:5000,node3:5000
```
> **Catatan:** `node1`, `node2`, `node3` merujuk langsung ke nama service (*container_name*) di dalam satu *network bridge* (`sync_network`) Docker.

### Langkah 2.3: Build & Run (Menjalankan Sistem)
Gunakan perintah `docker-compose` melalui file `docker/docker-compose.yml` untuk mem-build *image* dan menjalankan seluruh kontainer.

1. **Build images:** (Opsional jika baru pertama kali, otomatis dibuild saat up)
   ```bash
   docker-compose -f docker/docker-compose.yml build
   ```

2. **Jalankan sistem (Mode Background/Detached):**
   ```bash
   docker-compose -f docker/docker-compose.yml up -d
   ```

3. **Verifikasi Kontainer Aktif:**
   Pastikan ke-3 node (node1, node2, node3) berstatus `Up`.
   ```bash
   docker ps
   ```

Tabel akses *mapping* port lokal:
- `node1` dapat diakses di `http://localhost:5001`
- `node2` dapat diakses di `http://localhost:5002`
- `node3` dapat diakses di `http://localhost:5003`

---

## 3. Manajemen Log & Monitoring

Karena masing-masing node berkomunikasi secara P2P (melakukan pemilu Raft, *heartbeat*, propagasi Cache MESI), Anda sangat disarankan untuk memeriksa log guna memastikan sistem berjalan sehat.

- Melihat log semua node secara bersamaan (real-time):
  ```bash
  docker-compose -f docker/docker-compose.yml logs -f
  ```
- Melihat log dari *node spesifik* saja (misal `node1`):
  ```bash
  docker-compose -f docker/docker-compose.yml logs -f node1
  ```

---

## 4. Panduan Scaling (Menambah Node Baru)

Arsitektur aplikasi sudah dirancang agar dapat di-*scale* dengan intervensi seminimal mungkin. Jika Anda ingin menambah node ke-4 (`node4`):

**1. Modifikasi `.env`**
Tambahkan `node4:5000` ke variabel `PEERS`:
```ini
PEERS=node1:5000,node2:5000,node3:5000,node4:5000
```

**2. Modifikasi `docker/docker-compose.yml`**
Tambahkan blok *service* baru di bawah daftar `services`:
```yaml
  node4:
    <<: *node-common
    container_name: node4
    ports:
      - "5004:5000"
    environment:
      - NODE_ID=node4
```

**3. Restart Jaringan:**
Build & jalankan kembali kontainer agar konfigurasi terbaca ulang.
```bash
docker-compose -f docker/docker-compose.yml up -d
```
Sistem *Raft Consensus* akan secara otomatis memasukkan node ke-4 ini ke dalam radar dan mulai membagi operasi dengan node yang baru!

---

## 5. Menghentikan & Membersihkan Sistem (Tear Down)

Untuk memberhentikan secara bersih dan mematikan jaringan *bridge* P2P, jalankan:
```bash
docker-compose -f docker/docker-compose.yml down
```

> **Warning:** Node menyimpan state data untuk `Queue` melalui file disk (di-*mount*/tersimpan lokal seperti `queue_data_node1.json`). Jika ingin benar-benar mereset *state* antrean dari nol, hapus seluruh file yang berawalan `queue_data_*.json` pada direktori root, lalu up kembali.