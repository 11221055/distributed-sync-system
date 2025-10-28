import time
import random
from typing import Dict

class PhiAccrualFailureDetector:
    # Simple phi accrual approximation for demo
    def __init__(self, suspicion_threshold: float = 8.0):
        self.last_heartbeat: Dict[str, float] = {}
        self.suspicion_threshold = suspicion_threshold

    def heartbeat(self, node_id: str):
        self.last_heartbeat[node_id] = time.time()

    def is_suspected(self, node_id: str) -> bool:
        last = self.last_heartbeat.get(node_id, 0)
        if not last:
            return True
        elapsed = time.time() - last
        # crude mapping; for demo only
        phi = elapsed / random.uniform(0.5, 2.0)
        return phi > self.suspicion_threshold