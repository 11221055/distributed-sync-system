# Educational Raft sketch used by Lock Manager
import asyncio, random, time
from typing import Dict, List, Optional

class LogEntry:
    def __init__(self, term: int, command: dict):
        self.term = term
        self.command = command

class RaftNode:
    def __init__(self, node_id: str, peers: List[str]):
        self.node_id = node_id
        self.peers = peers
        self.state = "follower"  # follower | candidate | leader
        self.current_term = 0
        self.voted_for: Optional[str] = None
        self.log: List[LogEntry] = []
        self.commit_index = -1
        self.last_applied = -1
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}
        self.leader_id: Optional[str] = None
        self._hb = time.time()

    async def run(self):
        while True:
            if self.state == "leader":
                await self._send_heartbeats()
                await asyncio.sleep(0.3)
            else:
                # follower/candidate election timeout
                tout = random.uniform(1.0, 2.0)
                if time.time() - self._hb > tout:
                    await self._start_election()
                await asyncio.sleep(0.1)

    async def _start_election(self):
        self.state = "candidate"
        self.current_term += 1
        self.voted_for = self.node_id
        votes = 1
        self._hb = time.time()
        # In this educational demo we optimistically become leader if no peers reachable
        # A real impl would send RequestVote RPCs and count votes.
        if len(self.peers) <= 1:
            self._become_leader()
            return
        # pseudo vote gathering (best-effort)
        # Assume majority votes after small delay (for demo/testing)
        await asyncio.sleep(random.uniform(0.05, 0.2))
        votes += max(0, len(self.peers)//2)  # simulate some votes
        if votes >= (len(self.peers)//2 + 1):
            self._become_leader()
        else:
            self.state = "follower"

    def _become_leader(self):
        self.state = "leader"
        self.leader_id = self.node_id
        for p in self.peers:
            self.next_index[p] = len(self.log)
            self.match_index[p] = -1

    async def _send_heartbeats(self):
        self._hb = time.time()
        # real impl would AppendEntries RPC. Here we just refresh timer.
        pass

    def append_command(self, cmd: dict):
        # Only leader should append
        if self.state != "leader":
            raise RuntimeError("Not leader")
        self.log.append(LogEntry(self.current_term, cmd))
        self.commit_index = len(self.log) - 1

    def is_leader(self):
        return self.state == "leader"

    def leader(self) -> Optional[str]:
        return self.leader_id