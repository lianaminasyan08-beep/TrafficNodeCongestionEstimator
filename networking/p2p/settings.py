"""Configuration for the libp2p layer; every value can be set through the environment."""
from __future__ import annotations

import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

DEFAULT_TOPICS = {
    "state": "traffic/intersection/state",
    "congestion": "traffic/intersection/congestion",
    "events": "traffic/intersection/events",
    "rerouting": "traffic/intersection/rerouting",
    "status": "traffic/network/status",
}


@dataclass
class P2PSettings:
    node_id: str
    intersection_id: str
    identity_file: Path
    database_file: Path
    network_id: str = "flowstate-local"
    host: str = "0.0.0.0"
    port: int = 5101
    advertise_ip: str = ""
    topics: dict = field(default_factory=lambda: dict(DEFAULT_TOPICS))
    mdns: bool = True
    bootstrap: list = field(default_factory=list)
    trusted_peers: frozenset = frozenset()
    neighbors: frozenset = frozenset()
    approach_map: dict = field(default_factory=dict)
    severe_threshold: float = 80.0
    message_ttl: float = 60.0
    max_ttl: float = 300.0
    clock_skew: float = 30.0
    max_message_bytes: int = 8192
    rate_per_second: float = 5.0
    rate_burst: int = 20
    cooldown: float = 15.0
    status_interval: float = 15.0
    stale_after: float = 30.0
    queue_size: int = 100
    replay_capacity: int = 50000
    backoff_base: float = 1.0
    backoff_max: float = 30.0
    dial_timeout: float = 5.0
    ping_interval: float = 10.0
    ping_timeout: float = 5.0
    max_peers: int = 32
    density_delta: int = 5
    density_ratio: float = 1.5
    density_window: float = 30.0

    def __post_init__(self):
        self.identity_file = Path(self.identity_file)
        self.database_file = Path(self.database_file)
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", self.network_id):
            raise ValueError("P2P_NETWORK_ID must be 1-64 letters, digits, '.', '_' or '-'")
        for label, value in (("node id", self.node_id), ("intersection id", self.intersection_id)):
            if not 1 <= len(value) <= 64:
                raise ValueError(f"{label} must be 1-64 characters")
        if set(self.topics) != set(DEFAULT_TOPICS):
            raise ValueError(f"topics must define exactly: {sorted(DEFAULT_TOPICS)}")
        if len(set(self.topics.values())) != len(self.topics):
            raise ValueError("topic names must be different from each other")
        if not 0 < self.message_ttl <= self.max_ttl:
            raise ValueError("P2P_MESSAGE_TTL must be positive and no larger than P2P_MAX_TTL")
        for names, allowed, rule in (
                (("max_ttl", "rate_per_second", "status_interval", "stale_after",
                  "backoff_base", "dial_timeout", "ping_interval", "ping_timeout",
                  "density_window"), lambda v: v > 0, "greater than 0"),
                (("rate_burst", "queue_size", "max_peers", "replay_capacity", "density_delta",
                  "density_ratio"), lambda v: v >= 1, "at least 1"),
                (("clock_skew", "cooldown"), lambda v: v >= 0, "0 or more"),
                (("max_message_bytes",), lambda v: v >= 1024, "at least 1024"),
                (("port",), lambda v: 0 <= v <= 65535, "between 0 and 65535")):
            for name in names:
                value = getattr(self, name)
                if not (math.isfinite(value) and allowed(value)):
                    raise ValueError(f"P2P setting {name} must be {rule}, not {value}")
        if self.backoff_max < self.backoff_base:
            raise ValueError("P2P_BACKOFF_MAX must not be smaller than P2P_BACKOFF_BASE")

    def wire_topic(self, key: str) -> str:
        """Topic name on the network, namespaced so separate regions never mix."""
        return f"{self.network_id}/{self.topics[key]}"


def _items(raw: str) -> list:
    return [item.strip() for item in raw.split(",") if item.strip()]


def from_env(node_id: str, host: str, port: int, severe_threshold: float = 80.0,
             environ=None) -> P2PSettings:
    env = os.environ if environ is None else environ
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", node_id)[:64] or "node"
    data = BASE_DIR / "data" / "p2p"

    def number(name, default, cast=float):
        raw = env.get(name, "").strip()
        try:
            return cast(raw) if raw else default
        except ValueError:
            raise ValueError(f"{name} must be a number, not {raw!r}") from None

    approach = {}
    for item in _items(env.get("P2P_APPROACH_MAP", "")):
        neighbor, separator, lane = item.partition("=")
        if separator and neighbor.strip() and lane.strip():
            approach[neighbor.strip()] = lane.strip()
    topics = {key: env.get(f"P2P_TOPIC_{key.upper()}", "").strip() or value
              for key, value in DEFAULT_TOPICS.items()}
    return P2PSettings(
        node_id=node_id,
        intersection_id=env.get("P2P_INTERSECTION_ID", "").strip() or node_id,
        identity_file=env.get("P2P_IDENTITY_FILE", "").strip() or data / f"{safe}.key",
        database_file=env.get("P2P_DATABASE", "").strip() or data / f"{safe}.sqlite3",
        network_id=env.get("P2P_NETWORK_ID", "").strip() or "flowstate-local",
        host=host,
        port=int(port),
        advertise_ip=env.get("P2P_ADVERTISE_IP", "").strip(),
        topics=topics,
        mdns=env.get("P2P_MDNS", "1").strip().lower() not in ("0", "false", "no", "off"),
        bootstrap=_items(env.get("P2P_BOOTSTRAP", "")),
        trusted_peers=frozenset(_items(env.get("P2P_TRUSTED_PEERS", ""))),
        neighbors=frozenset(_items(env.get("P2P_NEIGHBORS", ""))),
        approach_map=approach,
        severe_threshold=severe_threshold,
        message_ttl=number("P2P_MESSAGE_TTL", 60.0),
        max_ttl=number("P2P_MAX_TTL", 300.0),
        clock_skew=number("P2P_CLOCK_SKEW", 30.0),
        max_message_bytes=number("P2P_MAX_MESSAGE_BYTES", 8192, int),
        rate_per_second=number("P2P_RATE_PER_SECOND", 5.0),
        rate_burst=number("P2P_RATE_BURST", 20, int),
        cooldown=number("P2P_COOLDOWN", 15.0),
        status_interval=number("P2P_STATUS_INTERVAL", 15.0),
        stale_after=number("P2P_STALE_AFTER", 30.0),
        queue_size=number("P2P_QUEUE_SIZE", 100, int),
        backoff_base=number("P2P_BACKOFF_BASE", 1.0),
        backoff_max=number("P2P_BACKOFF_MAX", 30.0),
        ping_interval=number("P2P_PING_INTERVAL", 10.0),
        ping_timeout=number("P2P_PING_TIMEOUT", 5.0),
        max_peers=number("P2P_MAX_PEERS", 32, int),
        density_delta=number("P2P_DENSITY_DELTA", 5, int),
        density_ratio=number("P2P_DENSITY_RATIO", 1.5),
    )
