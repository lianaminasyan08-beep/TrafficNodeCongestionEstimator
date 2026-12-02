"""Admission checks applied to every neighbor message before it is used or forwarded."""
from __future__ import annotations

import time
from collections import OrderedDict

from networking.p2p import schema


class Rejected(Exception):
    def __init__(self, reason, detail=""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason, self.detail = reason, detail


class RateLimiter:
    """Token bucket per originating peer, with a bounded number of buckets."""

    def __init__(self, per_second, burst, max_peers=256, clock=time.monotonic):
        self.per_second, self.burst, self.max_peers, self.clock = per_second, burst, max_peers, clock
        self.buckets = OrderedDict()

    def allow(self, peer_id) -> bool:
        now = self.clock()
        tokens, updated = self.buckets.pop(peer_id, (float(self.burst), now))
        tokens = min(float(self.burst), tokens + (now - updated) * self.per_second)
        allowed = tokens >= 1.0
        self.buckets[peer_id] = (tokens - 1.0 if allowed else tokens, now)
        while len(self.buckets) > self.max_peers:
            self.buckets.popitem(last=False)
        return allowed


class MessageValidator:
    def __init__(self, settings, replay_store):
        self.settings, self.replay = settings, replay_store
        self.limiter = RateLimiter(settings.rate_per_second, settings.rate_burst)
        # Caps total signature-verification work even if many identities appear.
        self.total_limiter = RateLimiter(settings.rate_per_second * settings.max_peers,
                                         settings.rate_burst * settings.max_peers)

    def validate(self, raw: bytes, topic: str, origin_peer_id: str, now=None) -> dict:
        """Return the parsed message, or raise ``Rejected``.

        ``origin_peer_id`` is the author of the GossipSub message, whose
        signature libp2p has already verified.
        """
        settings = self.settings
        if len(raw) > settings.max_message_bytes:
            raise Rejected("too_large", f"{len(raw)} bytes")
        if settings.trusted_peers and origin_peer_id not in settings.trusted_peers:
            raise Rejected("untrusted_peer")
        if not self.limiter.allow(origin_peer_id) or not self.total_limiter.allow("all"):
            raise Rejected("rate_limited")
        try:
            message = schema.decode(raw)
            schema.check_schema(message)
        except schema.SchemaError as error:
            raise Rejected("invalid_schema", str(error)) from error
        if message["network_id"] != settings.network_id:
            raise Rejected("wrong_network")
        if topic != settings.wire_topic(schema.EVENT_TOPICS[message["event_type"]]):
            raise Rejected("wrong_topic", topic[:120])
        if message["sender_peer_id"] != origin_peer_id:
            raise Rejected("sender_mismatch")
        if not schema.verify_signature(message):
            raise Rejected("bad_signature")
        now = time.time() if now is None else now
        timestamp, expires = message["timestamp"], message["expires_at"]
        if not timestamp < expires <= timestamp + settings.max_ttl:
            raise Rejected("invalid_lifetime")
        if now >= expires:
            raise Rejected("expired")
        if timestamp > now + settings.clock_skew:
            raise Rejected("timestamp_in_future")
        try:
            outcome = self.replay.register(message["message_id"], origin_peer_id,
                                           message["sequence"], expires, now)
        except Exception as error:  # fail closed if replay protection is unavailable
            raise Rejected("replay_store_error", str(error)) from error
        if outcome != "new":
            raise Rejected({"full": "replay_store_full"}.get(outcome, outcome))
        return message
