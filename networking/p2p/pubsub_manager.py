"""GossipSub topics: subscribing, publishing and handing accepted messages onward."""
from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager

import trio

from libp2p.custom_types import TProtocol
from libp2p.peer.id import ID
from libp2p.pubsub.gossipsub import GossipSub
from libp2p.pubsub.pubsub import Pubsub
from libp2p.tools.anyio_service import background_trio_service

from networking.p2p.schema import EVENT_TOPICS
from networking.p2p.validator import Rejected

log = logging.getLogger("flowstate.p2p")
PROTOCOLS = [TProtocol("/meshsub/1.1.0"), TProtocol("/meshsub/1.0.0")]
UNREGISTERED_GRACE = 5.0  # seconds a connected peer may take to open its pubsub stream


class GuardedGossipSub(GossipSub):
    """GossipSub that limits what control messages from a peer can do."""

    topics_allowed = frozenset()
    _unregistered: dict = {}  # peer id -> first seen without a pubsub stream

    async def handle_graft(self, graft_msg, sender_peer_id):
        if graft_msg.topicID in self.topics_allowed:
            await super().handle_graft(graft_msg, sender_peer_id)

    async def handle_prune(self, prune_msg, sender_peer_id):
        if prune_msg.topicID in self.topics_allowed:
            # Peer exchange would let any peer make this node dial addresses it chose.
            del prune_msg.peers[:]
            await super().handle_prune(prune_msg, sender_peer_id)

    async def handle_ihave(self, ihave_msg, sender_peer_id):
        if ihave_msg.topicID in self.topics_allowed:
            await super().handle_ihave(ihave_msg, sender_peer_id)

    def mesh_heartbeat(self):
        self.drop_ghosts()
        return super().mesh_heartbeat()

    def drop_ghosts(self, now=None):
        """Forget peers that left, or never opened a stream we can send on.

        py-libp2p 0.8.3 only cleans up peers that completed registration, so
        others would occupy mesh places and crowd out real neighbors.
        """
        now = time.monotonic() if now is None else now
        pubsub = self.pubsub
        tracked = set(self.graft_flood_tracking)
        for table in (self.mesh, self.fanout, pubsub.peer_topics):
            for members in table.values():
                tracked.update(members)
        waiting = {}
        for peer_id in tracked - set(pubsub.peers):
            connected = pubsub._peer_is_connected(peer_id)
            since = self._unregistered.get(peer_id, now)
            if connected and now - since < UNREGISTERED_GRACE:
                waiting[peer_id] = since
                continue
            self.remove_peer(peer_id)
            if connected:
                waiting[peer_id] = since
            else:
                pubsub._forget_all_subscriptions(peer_id)
                for backoff in self.back_off.values():
                    backoff.pop(peer_id, None)
        self._unregistered = waiting


class GuardedPubsub(Pubsub):
    """Pubsub that enforces the trusted-peer list and survives malformed input."""

    trusted = frozenset()
    on_error = None

    def is_peer_blacklisted(self, peer_id) -> bool:
        if self.trusted and peer_id != self.my_id and str(peer_id) not in self.trusted:
            return True
        return super().is_peer_blacklisted(peer_id)

    async def push_msg(self, msg_forwarder, msg):
        if self.trusted and msg.from_id != self.my_id.to_bytes():
            origin = ID(msg.from_id)
            if str(origin) not in self.trusted:  # relayed on behalf of an unknown node
                self._report(origin, "untrusted_peer")
                return
        try:
            await super().push_msg(msg_forwarder, msg)
        except Exception as error:  # a hostile message must not stop the service
            self._report(msg_forwarder, "malformed_pubsub_message", error)

    async def stream_handler(self, stream):
        try:
            peer_id = stream.muxed_conn.peer_id
            if self.is_peer_blacklisted(peer_id):  # read nothing from untrusted peers
                self._report(peer_id, "untrusted_peer")
                with trio.move_on_after(1):
                    await stream.reset()
                return
            await super().stream_handler(stream)
        except Exception as error:
            self._report(stream.muxed_conn.peer_id, "pubsub_stream_error", error)
            with trio.move_on_after(1):
                await stream.reset()

    def _report(self, peer_id, reason, error=None):
        if self.on_error:
            self.on_error(str(peer_id), reason, error)


class PubSubManager:
    def __init__(self, settings, host, validator, consumer, logger, connected):
        self.settings, self.host = settings, host
        self.connected = connected  # callable returning peers with a live connection
        self.validator, self.consumer, self.logger = validator, consumer, logger
        self.router = GuardedGossipSub(
            PROTOCOLS, degree=4, degree_low=2, degree_high=8, heartbeat_interval=1,
            # These two assume internet-scale meshes with many distinct IPs; rate
            # limiting is done per originating peer in MessageValidator.
            eclipse_protection_enabled=False, spam_protection_enabled=False)
        self.topics = {key: settings.wire_topic(key) for key in settings.topics}
        self.router.topics_allowed = frozenset(self.topics.values())
        self.pubsub = GuardedPubsub(
            host, self.router, strict_signing=True,
            seen_ttl=int(settings.max_ttl) + 1, cache_size=4096,
            max_inbound_rpc_size=max(131072, settings.max_message_bytes * 8),
            allowed_topics=set(self.topics.values()))
        self.pubsub.trusted = settings.trusted_peers
        self.pubsub.on_error = lambda peer, reason, error: logger.rejected(
            peer, reason, {"error": type(error).__name__} if error else None)
        self._accepted = {}

    def _validate(self, forwarder, rpc_message) -> bool:
        """Topic validator: runs before a message is delivered or forwarded."""
        try:
            origin = str(ID(rpc_message.from_id))
            if rpc_message.from_id == self.host.get_id().to_bytes():
                return True
            if len(rpc_message.topicIDs) != 1:
                raise Rejected("multiple_topics")
            message = self.validator.validate(bytes(rpc_message.data),
                                              rpc_message.topicIDs[0], origin)
        except Rejected as error:
            self.logger.rejected(str(ID(rpc_message.from_id)), error.reason, {
                "detail": error.detail[:200], "forwarded_by": str(forwarder)})
            return False
        except Exception as error:
            log.warning("Message validation failed unexpectedly: %r", error)
            return False
        self._accepted[(rpc_message.from_id, rpc_message.seqno)] = message
        while len(self._accepted) > 1000:
            self._accepted.pop(next(iter(self._accepted)))
        return True

    async def _read(self, subscription):
        while True:
            rpc_message = await subscription.get()
            message = self._accepted.pop((rpc_message.from_id, rpc_message.seqno), None)
            if message is None:
                continue  # our own publication
            try:
                self.consumer.handle(message)
            except Exception:
                log.exception("Could not process a neighbor message")

    @asynccontextmanager
    async def running(self, nursery):
        async with background_trio_service(self.pubsub), background_trio_service(self.router):
            await self.pubsub.wait_until_ready()
            for topic in self.topics.values():
                self.pubsub.set_topic_validator(topic, self._validate, False)
                nursery.start_soon(self._read, await self.pubsub.subscribe(topic))
            yield self

    def has_neighbor(self, event_type) -> bool:
        """True once a connected peer is in the GossipSub mesh for this event's topic.

        The mesh can still list a peer for a moment after its connection dropped;
        publishing then would silently lose the message, so both are checked.
        """
        topic = self.topics[EVENT_TOPICS[event_type]]
        mesh = set(self.router.mesh.get(topic, ()))
        return bool(mesh and mesh & self.connected())

    async def publish(self, event_type, payload: bytes):
        await self.pubsub.publish(self.topics[EVENT_TOPICS[event_type]], payload)

    def mesh_size(self) -> dict:
        return {key: len(self.router.mesh.get(topic, ())) for key, topic in self.topics.items()}
