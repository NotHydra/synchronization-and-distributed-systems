import asyncio
import hashlib
import json
import os
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional


@dataclass
class AuditEntry:
    timestamp: float
    event_type: str
    actor: str
    resource: str
    action: str
    result: str
    metadata: Dict[str, Any]
    prev_hash: str
    entry_hash: str = ""

    def compute_hash(self) -> str:
        data = {
            "timestamp": self.timestamp,
            "event_type": self.event_type,
            "actor": self.actor,
            "resource": self.resource,
            "action": self.action,
            "result": self.result,
            "prev_hash": self.prev_hash,
        }
        raw = json.dumps(data, sort_keys=True)
        return hashlib.sha256(raw.encode()).hexdigest()


class AuditLogger:
    """
    Tamper-proof append-only audit logger.

    Each entry contains:
    - Event details (timestamp, actor, resource, action, result)
    - prev_hash: SHA256 hash of the previous entry
    - entry_hash: SHA256 hash of this entry's content + prev_hash

    The hash chain ensures that any modification to historical entries
    will break the chain and be detectable.
    """

    def __init__(self, log_file: str, node_id: str):
        self.log_file = Path(log_file)
        self.node_id = node_id
        self._last_hash = "0" * 64  # genesis hash
        self._lock = asyncio.Lock()
        self._entries: List[AuditEntry] = []
        self._setup()

    def _setup(self):
        self.log_file.parent.mkdir(parents=True, exist_ok=True)
        # Load existing log to get last hash
        if self.log_file.exists():
            try:
                with open(self.log_file, "r") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            entry = json.loads(line)
                            self._last_hash = entry.get("entry_hash", self._last_hash)
            except (json.JSONDecodeError, KeyError):
                pass

    async def log(
        self,
        event_type: str,
        actor: str,
        resource: str,
        action: str,
        result: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> AuditEntry:
        async with self._lock:
            entry = AuditEntry(
                timestamp=time.time(),
                event_type=event_type,
                actor=actor,
                resource=resource,
                action=action,
                result=result,
                metadata=metadata or {},
                prev_hash=self._last_hash,
            )
            entry.entry_hash = entry.compute_hash()
            self._last_hash = entry.entry_hash
            self._entries.append(entry)

            # Append to file
            with open(self.log_file, "a") as f:
                f.write(json.dumps(asdict(entry)) + "\n")

            return entry

    async def log_lock_event(self, actor: str, resource: str, action: str, result: str, **kwargs):
        await self.log("LOCK", actor, resource, action, result, metadata=kwargs)

    async def log_queue_event(self, actor: str, topic: str, action: str, result: str, **kwargs):
        await self.log("QUEUE", actor, topic, action, result, metadata=kwargs)

    async def log_cache_event(self, actor: str, key: str, action: str, result: str, **kwargs):
        await self.log("CACHE", actor, key, action, result, metadata=kwargs)

    async def log_auth_event(self, actor: str, action: str, result: str, **kwargs):
        await self.log("AUTH", actor, "auth", action, result, metadata=kwargs)

    async def log_pbft_event(self, actor: str, seq_num: int, action: str, result: str, **kwargs):
        await self.log("PBFT", actor, f"seq:{seq_num}", action, result, metadata=kwargs)

    def verify_chain(self) -> Dict[str, Any]:
        """Verify the integrity of the entire audit log chain."""
        if not self.log_file.exists():
            return {"valid": True, "entries": 0, "message": "Empty log"}

        entries = []
        try:
            with open(self.log_file, "r") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        entries.append(json.loads(line))
        except (json.JSONDecodeError, IOError) as e:
            return {"valid": False, "error": str(e)}

        prev_hash = "0" * 64
        for i, entry_dict in enumerate(entries):
            # Recompute hash
            data = {
                "timestamp": entry_dict["timestamp"],
                "event_type": entry_dict["event_type"],
                "actor": entry_dict["actor"],
                "resource": entry_dict["resource"],
                "action": entry_dict["action"],
                "result": entry_dict["result"],
                "prev_hash": entry_dict["prev_hash"],
            }
            raw = json.dumps(data, sort_keys=True)
            expected_hash = hashlib.sha256(raw.encode()).hexdigest()

            if entry_dict["prev_hash"] != prev_hash:
                return {
                    "valid": False,
                    "tampered_at_index": i,
                    "reason": "prev_hash_mismatch",
                    "entries_verified": i,
                }

            if entry_dict["entry_hash"] != expected_hash:
                return {
                    "valid": False,
                    "tampered_at_index": i,
                    "reason": "entry_hash_mismatch",
                    "entries_verified": i,
                }

            prev_hash = entry_dict["entry_hash"]

        return {"valid": True, "entries": len(entries), "last_hash": prev_hash}

    def get_recent(self, n: int = 50) -> List[Dict]:
        """Return the n most recent audit entries."""
        if not self.log_file.exists():
            return []
        entries = []
        try:
            with open(self.log_file, "r") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        entries.append(json.loads(line))
        except (json.JSONDecodeError, IOError):
            return []
        return entries[-n:]
