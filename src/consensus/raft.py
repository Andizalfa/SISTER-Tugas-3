import asyncio
import random
import time
from enum import Enum

class State(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"

class RaftNode:
    def __init__(self, node_id, peers, messenger, apply_callback=None):
        self.node_id = node_id
        self.peers = peers
        self.messenger = messenger

        self.state = State.FOLLOWER
        self.current_term = 0
        self.voted_for = None

        # 🔥 log replication
        self.log = []
        self.commit_index = 0
        self.last_applied = 0
        self.apply_callback = apply_callback

        self.leader_id = None

        # timing
        self.last_heartbeat = time.time()
        self.election_timeout = random.uniform(2, 4)

        # --- DEADLOCK DETECTION STATE ---
        self.waiting_for = None  # Menyimpan ID dari node yang sedang ditunggu (misal: "node2")
        self.is_deadlocked = False


    # =========================
    # 🔁 MAIN LOOP
    # =========================
    async def run(self):
        while True:
            try:
                if self.state != State.LEADER:
                    # Jika sudah melewati batas waktu tanpa heartbeat dari leader
                    if time.time() - self.last_heartbeat > self.election_timeout:
                        print(f"[{self.node_id}] ⏳ Timeout! Memulai pemilihan untuk Term {self.current_term + 1}...")
                        await self.start_election()

                # Jeda agar loop lebih responsif
                await asyncio.sleep(0.05)
                
            except Exception as e:
                # 🔥 Tangkap error apapun agar tidak mati diam-diam!
                print(f"[{self.node_id}] 💥 ERROR DI RAFT RUN: {e}")
                await asyncio.sleep(2) # Jeda agar terminal tidak banjir jika error terus

    # =========================
    # 🗳️ ELECTION
    # =========================
    async def start_election(self):
        self.state = State.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        
        # Reset timer dan acak ulang
        self.last_heartbeat = time.time()
        self.election_timeout = random.uniform(2, 4)

        votes = 1
        tasks = []

        for peer in self.peers:
            if self.node_id in peer: 
                continue

            # Siapkan tugas pengiriman tanpa di-await dulu
            tasks.append(self.messenger.send(peer, "raft/vote", {
                "term": self.current_term,
                "candidate_id": self.node_id
            }))

        # Jalankan semua pengiriman vote secara serentak (paralel)
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Hitung suara yang didapat
            for res in results:
                if isinstance(res, dict) and res.get("vote_granted"):
                    votes += 1

        # Cek jika status berubah saat menunggu request jaringan
        if self.state != State.CANDIDATE:
            return

        if votes > len(self.peers) // 2:
            self.state = State.LEADER
            self.leader_id = self.node_id
            print(f"👑 {self.node_id} jadi LEADER untuk Term {self.current_term}!")

            asyncio.create_task(self.heartbeat())
        else:
            self.state = State.FOLLOWER
            self.election_timeout = random.uniform(2, 4)
            self.last_heartbeat = time.time()
            print(f"[{self.node_id}] ❌ Pemilihan gagal (split vote). Kembali jadi Follower.")

    # =========================
    # 💓 HEARTBEAT
    # =========================
    async def heartbeat(self):
        while self.state == State.LEADER:
            for peer in self.peers:
                # 🔥 FIX 2: Jangan kirim heartbeat ke diri sendiri
                if self.node_id in peer: 
                    continue

                # 🔥 FIX: Gunakan create_task agar pengiriman berjalan paralel 
                # dan tidak tertahan oleh node yang mati!
                asyncio.create_task(self.messenger.send(peer, "raft/append", {
                    "term": self.current_term,
                    "leader_id": self.node_id,
                    "entries": [],
                    "commit_index": self.commit_index
                }))

            await asyncio.sleep(1)

    # =========================
    # 📥 HANDLE VOTE
    # =========================
    async def handle_vote(self, data):
        term = data.get("term")
        candidate_id = data.get("candidate_id")

        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.state = State.FOLLOWER

        # Jika belum vote di term ini, atau kandidat yang sama meminta lagi
        if (self.voted_for is None or self.voted_for == candidate_id) and term >= self.current_term:
            self.voted_for = candidate_id
            
            # 🔥 FIX 4: Mereset timer karena kita baru saja memberikan vote
            # (kita memberikan kesempatan pada kandidat ini untuk memimpin)
            self.last_heartbeat = time.time()
            return {"vote_granted": True}

        return {"vote_granted": False}

    # =========================
    # 📥 HANDLE APPEND (HEARTBEAT + LOG)
    # =========================
    async def handle_append(self, data):
        term = data.get("term")
        if term >= self.current_term:
            self.current_term = term
            self.state = State.FOLLOWER
            self.leader_id = data.get("leader_id")
            
            # 🔥 RESET TIMER! Ini adalah bukti bahwa Leader valid masih hidup
            self.last_heartbeat = time.time()

            # 🔥 LOG REPLICATION (Sederhana)
            entries = data.get("entries", [])
            for entry in entries:
                if entry not in self.log:
                    self.log.append(entry)

            # 🔥 UPDATE COMMIT INDEX & APPLY
            leader_commit = data.get("commit_index", self.commit_index)
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log))
                await self.apply_logs()

            return {"success": True}
        return {"success": False}

    # =========================
    # 🔥 FUNGSI BARU: APPLY LOGS
    # =========================
    async def apply_logs(self):
        while self.last_applied < self.commit_index:
            entry = self.log[self.last_applied]
            if self.apply_callback and "command" in entry:
                await self.apply_callback(entry["command"])
            self.last_applied += 1

    # =========================
    # 📤 LEADER ADD LOG
    # =========================
    async def replicate_log(self, command):
        if self.state != State.LEADER:
            return False

        entry = {"term": self.current_term, "command": command}
        self.log.append(entry)
        success_count = 1
        tasks = []

        for peer in self.peers:
            if self.node_id in peer: 
                continue

            # Kumpulkan tugas pengiriman ke dalam list (tanpa await)
            tasks.append(self.messenger.send(peer, "raft/append", {
                "term": self.current_term,
                "leader_id": self.node_id,
                "entries": self.log,
                "commit_index": self.commit_index
            }))

        # 🔥 FIX: Jalankan pengiriman replikasi log secara paralel
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for res in results:
                if isinstance(res, dict) and res.get("success"):
                    success_count += 1

        # majority commit
        if success_count > len(self.peers) // 2:
            self.commit_index += 1
            await self.apply_logs() 
            return True

        return False
    
    # =========================
    # 🔍 DEADLOCK DETECTION
    # =========================
    async def request_resource(self, target_node_id):
        print(f"[{self.node_id}] ⏳ Terkunci! Menunggu resource dari {target_node_id}...")
        self.waiting_for = target_node_id
        
        # Kirim pesan Probe ke node yang ditunggu
        await self.send_probe(initiator=self.node_id, target=target_node_id)

    async def send_probe(self, initiator, target):
        for peer in self.peers:
            if target in peer: # Cari URL node target di daftar peers
                # Gunakan create_task agar tidak memblokir (fire-and-forget)
                asyncio.create_task(self.messenger.send(peer, "raft/probe", {
                    "initiator": initiator,
                    "sender": self.node_id,
                    "receiver": target
                }))

    async def handle_probe(self, data):
        initiator = data.get("initiator")
        sender = data.get("sender")

        # Jika inisiatornya adalah diri sendiri, berarti Probe telah memutar membentuk lingkaran!
        if initiator == self.node_id:
            print(f"[{self.node_id}] 💀 DEADLOCK TERDETEKSI! Siklus kembali dari {sender}.")
            self.is_deadlocked = True
            
            # TODO: Lakukan Resolusi Deadlock di sini (misal: lepaskan resource atau batalkan request)
            self.waiting_for = None 
            self.is_deadlocked = False
            
        # Jika bukan inisiator, tapi node ini juga sedang menunggu node lain...
        elif self.waiting_for is not None:
            print(f"[{self.node_id}] 🔄 Meneruskan probe dari {initiator} ke {self.waiting_for}...")
            # Teruskan Probe ke node yang sedang ditunggu oleh node ini
            await self.send_probe(initiator=initiator, target=self.waiting_for)

    def is_leader(self):
        return self.state == State.LEADER