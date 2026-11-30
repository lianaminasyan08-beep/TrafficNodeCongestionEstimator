"""Real peer-to-peer transport over TCP for LAN/local-network deployments.

Each process listens on its own port and can connect to configured peer endpoints.
Messages are newline-delimited JSON. This is a lightweight transport adapter,
not the libp2p protocol; see README for the libp2p integration boundary.
"""
from __future__ import annotations
import json, socket, threading, time
from typing import Callable

class TrafficNode:
    def __init__(self, node_id: str):
        self.node_id = node_id
        self.inbox = []
        self.lock = threading.Lock()

    def receive(self, message):
        with self.lock:
            self.inbox.append(message)
            self.inbox = self.inbox[-200:]

    def recent(self, limit=20):
        with self.lock:
            return list(reversed(self.inbox[-limit:]))

class P2PNetwork:
    def __init__(self, node, host="0.0.0.0", port=5101, peers=None, ledger=None):
        self.node = node
        self.host, self.port = host, int(port)
        self.peers = peers or []  # [{"id": "...", "host": "...", "port": 5102}]
        self.ledger = ledger
        self._server = None
        self._stop = threading.Event()
        self._threads = []
        self._connected = set()
        self._lock = threading.RLock()
        self._seen = set()

    def start(self):
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind((self.host, self.port))
        self._server.listen(16)
        self._server.settimeout(1.0)
        t = threading.Thread(target=self._accept_loop, daemon=True)
        t.start(); self._threads.append(t)
        for peer in self.peers:
            t = threading.Thread(target=self._connect_loop, args=(peer,), daemon=True)
            t.start(); self._threads.append(t)

    def _accept_loop(self):
        while not self._stop.is_set():
            try: conn, address = self._server.accept()
            except socket.timeout: continue
            except OSError: break
            t = threading.Thread(target=self._read_connection, args=(conn, address), daemon=True)
            t.start(); self._threads.append(t)

    def _connect_loop(self, peer):
        while not self._stop.is_set():
            try:
                sock = socket.create_connection((peer["host"], int(peer["port"])), timeout=2)
                with self._lock: self._connected.add(peer["id"])
                self._read_connection(sock, (peer["host"], peer["port"]), peer["id"])
            except OSError:
                with self._lock: self._connected.discard(peer["id"])
                self._stop.wait(3)

    def _read_connection(self, conn, address, peer_id=None):
        try:
            conn.settimeout(2)
            buffer = b""
            while not self._stop.is_set():
                try: chunk = conn.recv(65536)
                except socket.timeout: continue
                if not chunk: break
                buffer += chunk
                while b"\n" in buffer:
                    line, buffer = buffer.split(b"\n", 1)
                    try:
                        msg = json.loads(line.decode("utf-8"))
                        if msg.get("sender") == self.node.node_id: continue
                        msg["received_at"] = time.time()
                        if msg.get("sender"):
                            with self._lock:
                                self._connected.add(str(msg["sender"]))
                        self.node.receive(msg)
                        if self.ledger:
                            self.ledger.append("P2P_MESSAGE_RECEIVED", {
                                "sender": msg.get("sender", peer_id or str(address)),
                                "message_id": msg.get("message_id"),
                                "event_type": msg.get("type"),
                                "state": msg.get("state"),
                            })
                    except (ValueError, UnicodeDecodeError):
                        continue
        finally:
            try: conn.close()
            except OSError: pass
            if peer_id:
                with self._lock: self._connected.discard(peer_id)

    def broadcast(self, message):
        envelope = dict(message)
        envelope.setdefault("sender", self.node.node_id)
        envelope.setdefault("message_id", f'{self.node.node_id}-{time.time_ns()}')
        envelope.setdefault("sent_at", time.time())
        payload = (json.dumps(envelope, ensure_ascii=False) + "\n").encode("utf-8")
        delivered = []
        for peer in self.peers:
            try:
                with socket.create_connection((peer["host"], int(peer["port"])), timeout=1.5) as sock:
                    sock.sendall(payload)
                delivered.append(peer["id"])
                with self._lock: self._connected.add(peer["id"])
            except OSError:
                with self._lock: self._connected.discard(peer["id"])
        return delivered

    def peer_ids(self):
        with self._lock: return sorted(self._connected)

    def close(self):
        self._stop.set()
        if self._server:
            try: self._server.close()
            except OSError: pass
