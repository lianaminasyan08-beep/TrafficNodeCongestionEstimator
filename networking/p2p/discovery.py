"""Finding peers (mDNS and configured bootstrap addresses). No message handling here."""
from __future__ import annotations

import hashlib
import logging
import socket
from collections import deque

from multiaddr import Multiaddr

from libp2p.discovery.events.peerDiscovery import peerDiscovery
from libp2p.discovery.mdns.mdns import create_mdns_discovery
from libp2p.peer.peerinfo import info_from_p2p_addr

log = logging.getLogger("flowstate.p2p")


def local_ip() -> str:
    """LAN address of the default interface. Connecting a UDP socket sends nothing."""
    for target in ("10.255.255.255", "224.0.0.251"):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.connect((target, 9))
                address = probe.getsockname()[0]
            if address and address != "0.0.0.0":
                return address
        except OSError:
            continue
    return "127.0.0.1"


def parse_bootstrap(addresses):
    """Return ``(valid, invalid)``; valid entries are ``(peer_id, multiaddr list)``."""
    valid, invalid = [], []
    for text in addresses:
        try:
            info = info_from_p2p_addr(Multiaddr(text))
            if not info.addrs:
                raise ValueError("no transport address")
            valid.append((info.peer_id, list(info.addrs)))
        except Exception as error:
            invalid.append((text, str(error) or type(error).__name__))
    return valid, invalid


def network_fingerprint(network_id: str) -> str:
    # DNS-SD service labels are limited to 15 characters.
    return hashlib.sha256(network_id.encode()).hexdigest()[:10]


class MdnsDiscovery:
    """Wraps py-libp2p mDNS; found peers are queued for the network monitor."""

    def __init__(self, network_id: str):
        self.fingerprint = network_fingerprint(network_id)
        self.found = deque(maxlen=256)
        self._service = None

    def _on_peer(self, info):  # called from the zeroconf thread
        self.found.append((info.peer_id, list(info.addrs)))

    def start(self, swarm, port: int, advertise_addresses: list):
        """Must be called from inside the trio loop (library requirement)."""
        peerDiscovery.register_peer_discovered_handler(self._on_peer)
        try:
            self._service = create_mdns_discovery(
                swarm, port=port, listen_addrs=advertise_addresses,
                private_network_fingerprint=self.fingerprint)
            self._service.start()
        except Exception:
            self.stop()
            raise

    def drain(self):
        while self.found:
            yield self.found.popleft()

    def stop(self):
        peerDiscovery.unregister_peer_discovered_handler(self._on_peer)
        service, self._service = self._service, None
        if service is not None:
            try:
                service.stop()
            except Exception as error:
                log.warning("mDNS shutdown failed: %s", error)
