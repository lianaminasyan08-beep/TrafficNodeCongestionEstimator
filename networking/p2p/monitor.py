"""Connection tracking, health checks and reconnection with exponential backoff."""
from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass

import trio

log = logging.getLogger("flowstate.p2p")
STABLE_AFTER = 5.0       # a connection this long-lived resets the backoff
FORGET_AFTER = 3600.0    # discovered (not bootstrap) peers offline this long are dropped
PING_FAILURES = 2
MAX_ADDRESSES = 8


@dataclass
class KnownPeer:
    addresses: list
    source: str
    failures: int = 0
    next_attempt: float = 0.0
    dialing: bool = False
    connected_since: float | None = None
    last_seen: float = 0.0


def backoff_delay(failures: int, base: float, maximum: float, jitter=None) -> float:
    jitter = random.random() if jitter is None else jitter
    delay = base * (2 ** min(max(failures - 1, 0), 20))
    return min(maximum, delay) * (1 + 0.2 * jitter)


class NetworkMonitor:
    def __init__(self, settings, peers, logger, discovery=None):
        self.settings, self.peers, self.logger, self.discovery = settings, peers, logger, discovery
        self.book = {}
        self.connected = set()
        self._ping_failures = {}     # covers inbound peers that are not in the address book
        self._pinging = set()

    def add_peer(self, peer_id, addresses, source):
        if peer_id == self.peers.host.get_id() or not self.peers.trusted(peer_id):
            return
        now = time.monotonic()
        known = self.book.get(peer_id)
        if known is None:
            if source != "bootstrap" and len(self.book) >= self.settings.max_peers:
                return
            # The higher Peer ID waits briefly, avoiding two simultaneous dials.
            delay = 1.0 if str(self.peers.host.get_id()) > str(peer_id) else 0.0
            self.book[peer_id] = KnownPeer(list(addresses), source, next_attempt=now + delay,
                                           last_seen=now)
            log.info("Discovered peer %s via %s", peer_id, source)
            return
        known.last_seen = now
        if known.source != "bootstrap" and source != "bootstrap":
            if list(addresses) != known.addresses:
                known.addresses, known.failures, known.next_attempt = list(addresses), 0, now
            return
        # Keep configured addresses and add others, e.g. after a neighbor's IP changed.
        added = [address for address in addresses if address not in known.addresses]
        if source == "bootstrap":
            known.source = "bootstrap"
        if added:
            merged = known.addresses + added
            if len(merged) > MAX_ADDRESSES:  # keep the first one and the newest
                merged = merged[:1] + merged[1 - MAX_ADDRESSES:]
            known.addresses, known.failures, known.next_attempt = merged, 0, now

    async def run(self, nursery, interval=0.2):
        next_ping = time.monotonic() + self.settings.ping_interval
        while True:
            if self.discovery is not None:
                for peer_id, addresses in self.discovery.drain():
                    self.add_peer(peer_id, addresses, "mdns")
            self._track_connections(nursery)
            self._dial_due(nursery)
            if time.monotonic() >= next_ping:
                next_ping = time.monotonic() + self.settings.ping_interval
                for peer_id in self.connected - self._pinging:
                    self._pinging.add(peer_id)
                    nursery.start_soon(self._check_health, peer_id)
            await trio.sleep(interval)

    def _track_connections(self, nursery):
        now = time.monotonic()
        current = set()
        for peer_id in self.peers.connected():
            if self.peers.trusted(peer_id):
                current.add(peer_id)
            else:
                self.logger.rejected(str(peer_id), "untrusted_connection")
                nursery.start_soon(self.peers.disconnect, peer_id)
        for peer_id in current - self.connected:
            known = self.book.get(peer_id)
            self._ping_failures.pop(peer_id, None)
            if known is not None:
                known.connected_since = now
            self.logger.record("PEER_CONNECTED", str(peer_id),
                               {"source": known.source if known else "inbound"})
        for peer_id in self.connected - current:
            known = self.book.get(peer_id)
            delay = 0.0
            if known is not None:
                stable = known.connected_since and now - known.connected_since >= STABLE_AFTER
                known.failures = 1 if stable else known.failures + 1
                delay = backoff_delay(known.failures, self.settings.backoff_base,
                                      self.settings.backoff_max)
                known.next_attempt, known.connected_since = now + delay, None
                known.last_seen = now
            self.logger.record("PEER_DISCONNECTED", str(peer_id),
                               {"will_reconnect": known is not None,
                                "retry_in_seconds": round(delay, 2)})
        self.connected = current

    def _dial_due(self, nursery):
        now = time.monotonic()
        for peer_id, known in list(self.book.items()):
            if peer_id in self.connected:
                known.last_seen = now
            elif known.source != "bootstrap" and now - known.last_seen > FORGET_AFTER:
                del self.book[peer_id]
            elif not known.dialing and now >= known.next_attempt:
                known.dialing = True
                nursery.start_soon(self._dial, peer_id, known)

    async def _dial(self, peer_id, known):
        try:
            await self.peers.connect(peer_id, known.addresses)
            known.next_attempt = time.monotonic() + self.settings.backoff_base
        except Exception as error:
            known.failures += 1
            delay = backoff_delay(known.failures, self.settings.backoff_base,
                                  self.settings.backoff_max)
            known.next_attempt = time.monotonic() + delay
            # Log the first failure and then only at powers of two.
            if known.failures & (known.failures - 1) == 0:
                self.logger.record("NETWORK_ERROR", str(peer_id), {
                    "operation": "dial", "error": type(error).__name__,
                    "attempt": known.failures, "retry_in_seconds": round(delay, 2)}, mirror=False)
                log.info("Cannot reach %s (attempt %d); retrying in %.1fs",
                         peer_id, known.failures, delay)
        finally:
            known.dialing = False

    async def _check_health(self, peer_id):
        try:
            await self.peers.ping(peer_id)
            self._ping_failures.pop(peer_id, None)
        except Exception as error:
            failures = self._ping_failures.get(peer_id, 0) + 1
            self._ping_failures[peer_id] = failures
            if failures >= PING_FAILURES:
                self._ping_failures.pop(peer_id, None)
                self.logger.record("NETWORK_ERROR", str(peer_id), {
                    "operation": "ping", "error": type(error).__name__})
                await self.peers.disconnect(peer_id)
        finally:
            self._pinging.discard(peer_id)

    def retry_state(self):
        return {str(peer_id): {"source": known.source, "failures": known.failures,
                               "connected": peer_id in self.connected}
                for peer_id, known in list(self.book.items())}
