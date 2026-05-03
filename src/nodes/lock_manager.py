import asyncio
from enum import Enum

class LockType(Enum):
    SHARED = "shared"
    EXCLUSIVE = "exclusive"

class LockManager:
    def __init__(self):
        # resource -> list of dict: {"node_id": id, "type": LockType}
        self.active_locks = {}
        # resource -> list of dict: {"node_id": id, "type": LockType}
        self.wait_queue = {}
        self.lock = asyncio.Lock()

    async def acquire_lock(self, resource, node_id, lock_type_str="exclusive"):
        lock_type = LockType(lock_type_str.lower())
        async with self.lock:
            if resource not in self.active_locks:
                self.active_locks[resource] = []
            if resource not in self.wait_queue:
                self.wait_queue[resource] = []

            # Cek apakah bisa langsung diberikan
            can_acquire = False
            current_locks = self.active_locks[resource]
            
            if not current_locks:
                can_acquire = True
            elif lock_type == LockType.SHARED:
                # Boleh Shared jika semua pemegang saat ini juga Shared
                can_acquire = all(l["type"] == LockType.SHARED for l in current_locks)

            if can_acquire:
                self.active_locks[resource].append({"node_id": node_id, "type": lock_type})
                return True
            else:
                # Masukkan ke antrean
                self.wait_queue[resource].append({"node_id": node_id, "type": lock_type})
                return False

    async def release_lock(self, resource, node_id):
        async with self.lock:
            if resource in self.active_locks:
                # Hapus node dari pemegang lock
                self.active_locks[resource] = [
                    l for l in self.active_locks[resource] if l["node_id"] != node_id
                ]
                
                # Jika resource kosong, bersihkan
                if not self.active_locks[resource]:
                    del self.active_locks[resource]
                    
                # Hapus juga dari antrean jika dia sedang menunggu
                if resource in self.wait_queue:
                    self.wait_queue[resource] = [
                        w for w in self.wait_queue[resource] if w["node_id"] != node_id
                    ]
                return True
            return False

    def detect_deadlock(self):
        """Mendeteksi cycle pada Wait-For Graph (WFG) menggunakan DFS."""
        wfg = {}
        # Bangun graf: Node A menunggu Node B
        for resource, waiters in self.wait_queue.items():
            holders = self.active_locks.get(resource, [])
            holder_ids = [h["node_id"] for h in holders]
            for waiter in waiters:
                waiter_id = waiter["node_id"]
                if waiter_id not in wfg:
                    wfg[waiter_id] = set()
                wfg[waiter_id].update(holder_ids)

        visited = set()
        rec_stack = set()

        def dfs(node):
            visited.add(node)
            rec_stack.add(node)
            for neighbor in wfg.get(node, []):
                if neighbor not in visited:
                    if dfs(neighbor):
                        return True
                elif neighbor in rec_stack:
                    return True
            rec_stack.remove(node)
            return False

        for node in wfg.keys():
            if node not in visited:
                if dfs(node):
                    return True
        return False

    async def get_locks(self):
        # Konversi enum ke string agar bisa di-serialize JSON
        return {
            res: [{"node_id": l["node_id"], "type": l["type"].value} for l in locks]
            for res, locks in self.active_locks.items()
        }