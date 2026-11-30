"""Append-only local JSON Lines event ledger."""
import json
import threading
import time
from pathlib import Path


class EventLedger:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()

    def append(self, event_type, payload):
        record = {
            "timestamp": time.time(),
            "event_type": event_type,
            "payload": payload,
        }
        with self.lock:
            with self.path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(record, ensure_ascii=False) + "\n")
        return record

    def recent(self, limit=20):
        if not self.path.exists():
            return []
        with self.lock:
            lines = self.path.read_text(encoding="utf-8").splitlines()[-limit:]
        result = []
        for line in reversed(lines):
            try:
                result.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return result
