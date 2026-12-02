"""Shared helpers for the libp2p tests and the multi-node simulation.

Everything here uses real libp2p nodes over real TCP sockets.
"""
from __future__ import annotations

import socket
import threading
import time
from unittest import mock

import trio
from multiaddr import Multiaddr

from libp2p.crypto.ed25519 import create_new_key_pair
from libp2p.peer.peerinfo import info_from_p2p_addr
from libp2p.pubsub.gossipsub import GossipSub
from libp2p.pubsub.pubsub import Pubsub
from libp2p.pubsub.pb import rpc_pb2
from libp2p.tools.anyio_service import background_trio_service
from libp2p.transport.exceptions import OpenConnectionError
from libp2p.transport.tcp.tcp import TCP
from libp2p.utils import encode_delim, encode_varint_prefixed

from networking.p2p.identity import peer_id_of
from networking.p2p.peer_manager import PeerManager
from networking.p2p.pubsub_manager import PROTOCOLS


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def wait_until(condition, timeout=20.0, interval=0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(interval)
    return bool(condition())


class CuttableLink:
    """TCP forwarder that can be cut and restored to simulate a network partition."""

    def __init__(self, target_port):
        self.target_port = target_port
        self.up = True
        self.frozen = False
        self._sockets = []
        self._lock = threading.Lock()
        self._server = socket.socket()
        self._server.bind(("127.0.0.1", 0))
        self._server.listen(16)
        self.port = self._server.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self._server.accept()
            except OSError:
                return
            if not self.up or self.frozen:
                client.close()
                continue
            try:
                upstream = socket.create_connection(("127.0.0.1", self.target_port), timeout=2)
                upstream.settimeout(None)
            except OSError:
                client.close()
                continue
            with self._lock:
                self._sockets += [client, upstream]
            for source, sink in ((client, upstream), (upstream, client)):
                threading.Thread(target=self._pump, args=(self, source, sink), daemon=True).start()

    @staticmethod
    def _pump(link, source, sink):
        try:
            while data := source.recv(65536):
                if not link.frozen:
                    sink.sendall(data)
        except OSError:
            pass
        for end in (source, sink):
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def cut(self):
        self.up = False
        with self._lock:
            sockets, self._sockets = self._sockets, []
        for item in sockets:
            try:
                item.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            item.close()

    def freeze(self):
        """Silently drop traffic while connections stay open (like a pulled cable)."""
        self.frozen = True

    def restore(self):
        if self.frozen:
            self.cut()          # a stream with dropped bytes cannot be resumed
            self.frozen = False
        self.up = True

    def close(self):
        self.cut()
        self._server.close()


def only_via(link):
    """Refuse every TCP dial except through ``link`` while the patch is active.

    libp2p's identify protocol teaches both nodes each other's real address, which
    would otherwise let either one walk around a simulated partition on one machine.
    """
    original = TCP.dial

    async def dial(transport, address, *args, **kwargs):
        if address.value_for_protocol("tcp") != str(link.port):
            raise OpenConnectionError(f"blocked by the simulated partition: {address}")
        return await original(transport, address, *args, **kwargs)

    return mock.patch.object(TCP, "dial", dial)


def send_raw(settings, target_address, publications, key_pair=None, linger=1.5):
    """Join as a separate libp2p peer and publish arbitrary bytes.

    ``publications`` is a function ``(key_pair, peer_id) -> [(topic, bytes)]`` so a
    test can sign messages with the identity that will send them.
    """
    key_pair = key_pair or create_new_key_pair()
    peer_id = peer_id_of(key_pair)

    async def run():
        manager = PeerManager(settings, key_pair)
        async with manager.host.run(listen_addrs=[Multiaddr("/ip4/127.0.0.1/tcp/0")]):
            router = GossipSub(PROTOCOLS, degree=4, degree_low=2, degree_high=8,
                               heartbeat_interval=1, eclipse_protection_enabled=False,
                               spam_protection_enabled=False)
            pubsub = Pubsub(manager.host, router, strict_signing=True)
            async with background_trio_service(pubsub), background_trio_service(router):
                await pubsub.wait_until_ready()
                items = publications(key_pair, peer_id)
                topics = sorted({topic for topic, _ in items})
                for topic in topics:
                    await pubsub.subscribe(topic)
                info = info_from_p2p_addr(Multiaddr(target_address))
                with trio.fail_after(10):
                    await manager.host.connect(info)
                    while not all(router.mesh.get(topic) for topic in topics):
                        await trio.sleep(0.1)
                await trio.sleep(0.3)
                for topic, payload in items:
                    await pubsub.publish(topic, payload)
                    await trio.sleep(0.05)
                await trio.sleep(linger)

    trio.run(run)
    return peer_id


def hostile_peer(settings, target_address, negotiation=None, rpcs=(), hold=0.3):
    """Connect with a throwaway identity and write raw bytes on a new stream.

    ``negotiation`` replaces the normal multistream lines (for malformed input);
    ``rpcs`` are GossipSub RPCs sent as soon as the stream exists, then the peer
    leaves without ever opening a stream of its own, as a hostile peer may.
    Returns the number of attempts that reached the point of writing.
    """
    from dataclasses import replace
    settings = replace(settings, trusted_peers=frozenset())   # the attacker trusts everyone
    key_pair = create_new_key_pair()
    written = []

    async def run():
        manager = PeerManager(settings, key_pair)
        async with manager.host.run(listen_addrs=[Multiaddr("/ip4/127.0.0.1/tcp/0")]):
            info = info_from_p2p_addr(Multiaddr(target_address))
            swarm = manager.host.get_network()
            manager.host.get_peerstore().add_addrs(info.peer_id, info.addrs, 60)
            with trio.move_on_after(6):
                async with trio.open_nursery() as nursery:
                    async def dial():
                        try:
                            await swarm.dial_peer(info.peer_id)
                        except Exception:
                            pass
                    nursery.start_soon(dial)
                    while not swarm.connections.get(info.peer_id):
                        await trio.sleep(0.001)
                    try:
                        stream = await swarm.connections[info.peer_id][0].muxed_conn.open_stream()
                        data = negotiation if negotiation is not None else (
                            encode_delim(b"/multistream/1.0.0") + encode_delim(b"/meshsub/1.1.0"))
                        data += b"".join(encode_varint_prefixed(r.SerializeToString())
                                         for r in rpcs)
                        await stream.write(data)
                        written.append(1)
                    except Exception:
                        pass
                    await trio.sleep(hold)
                    nursery.cancel_scope.cancel()

    trio.run(run)
    return len(written)


def grafting_rpc(topics):
    """Subscribe to and ask to join the mesh of each topic."""
    rpc = rpc_pb2.RPC()
    for topic in topics:
        rpc.subscriptions.add(subscribe=True, topicid=topic)
        rpc.control.graft.add(topicID=topic)
    return rpc


def peer_exchange_rpc(topic, count, port):
    """A PRUNE that offers signed peer records pointing at ``port`` on this machine."""
    from libp2p.peer.id import ID
    from libp2p.peer.peerstore import create_signed_peer_record
    rpc = rpc_pb2.RPC()
    prune = rpc.control.prune.add(topicID=topic)
    for _ in range(count):
        key_pair = create_new_key_pair()
        peer_id = ID.from_pubkey(key_pair.public_key)
        record = create_signed_peer_record(
            peer_id, [Multiaddr(f"/ip4/127.0.0.1/tcp/{port}")], key_pair.private_key)
        prune.peers.add(peerID=peer_id.to_bytes(), signedPeerRecord=record.marshal_envelope())
    return rpc
