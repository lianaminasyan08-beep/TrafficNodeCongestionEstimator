"""libp2p host creation and connection handling."""
from __future__ import annotations

import logging

import trio
from multiaddr import Multiaddr

from libp2p import new_host
from libp2p.crypto.x25519 import create_new_key_pair as new_x25519_key_pair
from libp2p.host.ping import ID as PING_PROTOCOL
from libp2p.host.ping import perform_ping_roundtrip
from libp2p.network.config import ConnectionConfig
from libp2p.peer.peerinfo import PeerInfo
from libp2p.protocol_muxer.exceptions import MultiselectCommunicatorError
from libp2p.protocol_muxer.multiselect_communicator import MultiselectCommunicator
from libp2p.security.noise.transport import PROTOCOL_ID as NOISE_PROTOCOL
from libp2p.security.noise.transport import Transport as NoiseTransport

from networking.p2p.discovery import local_ip

log = logging.getLogger("flowstate.p2p")


def _harden_negotiation():
    """Treat invalid text from a peer as a failed negotiation.

    py-libp2p 0.8.3 lets it escape as ``UnicodeDecodeError``, which stops the
    whole host, even before the peer has been authenticated.
    """
    original = MultiselectCommunicator.read
    if getattr(original, "guarded", False):
        return

    async def read(self):
        try:
            return await original(self)
        except UnicodeDecodeError as error:
            raise MultiselectCommunicatorError("peer sent invalid text") from error

    read.guarded = True
    MultiselectCommunicator.read = read


class PeerManager:
    def __init__(self, settings, key_pair):
        self.settings = settings
        _harden_negotiation()
        limit = max(8, settings.max_peers * 2)
        self.host = new_host(
            key_pair=key_pair,
            # Noise only: py-libp2p would otherwise also offer plaintext.
            sec_opt={NOISE_PROTOCOL: NoiseTransport(
                key_pair, noise_privkey=new_x25519_key_pair().private_key)},
            connection_config=ConnectionConfig(
                # Reconnection is handled by NetworkMonitor, with our backoff.
                min_connections=0, low_watermark=0, high_watermark=limit, max_connections=limit,
                dial_timeout=settings.dial_timeout, dial_timeout_local=settings.dial_timeout),
        )
        self._guard_inbound_streams()

    def _guard_inbound_streams(self):
        """Contain any failure on a stream a peer opened to that stream."""
        network = self.host.get_network()
        handle = network.common_stream_handler

        async def guarded(stream):
            try:
                await handle(stream)
            except Exception as error:
                log.debug("Dropped a faulty inbound stream: %r", error)
                with trio.move_on_after(1):
                    try:
                        await stream.reset()
                    except Exception:
                        pass

        network.set_stream_handler(guarded)

    @property
    def peer_id(self) -> str:
        return str(self.host.get_id())

    def listen_addresses(self):
        return [Multiaddr(f"/ip4/{self.settings.host}/tcp/{self.settings.port}")]

    def bound_port(self) -> int:
        for address in self.host.get_transport_addrs():
            port = address.value_for_protocol("tcp")
            if port:
                return int(port)
        return self.settings.port

    def advertised_addresses(self) -> list:
        ip = self.settings.advertise_ip
        if not ip:
            ip = local_ip() if self.settings.host == "0.0.0.0" else self.settings.host
        return [f"/ip4/{ip}/tcp/{self.bound_port()}/p2p/{self.peer_id}"]

    def trusted(self, peer_id) -> bool:
        return not self.settings.trusted_peers or str(peer_id) in self.settings.trusted_peers

    def connected(self) -> set:
        network = self.host.get_network()
        result = set()
        for peer_id, connections in list(network.connections.items()):
            if any(not getattr(c, "is_closed", False) for c in connections):
                result.add(peer_id)
        return result

    async def connect(self, peer_id, addresses):
        """Try each known address in turn, each with its own time limit."""
        failure = OSError("no address to dial")
        for address in list(addresses):
            try:
                await self._dial(peer_id, address)
                return
            except Exception as error:
                failure = error
        raise failure

    async def _dial(self, peer_id, address):
        network = self.host.get_network()
        # py-libp2p 0.8.3 keeps its own failed-dial caches (up to 60 s) that
        # would override our reconnect schedule, so clear them before dialing.
        cache = getattr(network, "_negative_peer_cache", None)
        if cache is not None:
            cache.evict(str(peer_id))
        backoff = getattr(network, "dial_backoff", None)
        if backoff is not None:
            backoff.clear(peer_id)
        network.peerstore.clear_addrs(peer_id)
        with trio.fail_after(self.settings.dial_timeout):
            await self.host.connect(PeerInfo(peer_id, [address]))

    async def ping(self, peer_id):
        with trio.fail_after(self.settings.ping_timeout):
            stream = await self.host.new_stream(peer_id, [PING_PROTOCOL])
            try:
                await perform_ping_roundtrip(stream)
            finally:
                with trio.move_on_after(1):
                    await stream.close()

    async def disconnect(self, peer_id):
        try:
            with trio.move_on_after(3):
                await self.host.disconnect(peer_id)
        except Exception as error:  # must not take the network session down
            log.warning("Could not disconnect %s: %r", peer_id, error)
