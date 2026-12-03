"""Versioned, signed JSON message format for neighbor traffic events.

Messages carry aggregated metrics only. The schema is closed: unknown fields are
rejected, so there is no place to carry video data or a signal-control command.
"""
from __future__ import annotations

import base64
import json
import math
import uuid
from datetime import datetime, timezone

from libp2p.peer.id import ID

PROTOCOL_VERSION = "1.0"
SIGNING_PREFIX = b"flowstate-traffic-message-v1:"
MAX_LANES = 32
MAX_SEQUENCE = 2**63 - 1
STATES = ("Fluid", "Impeded", "Gridlocked", "Unknown")
ACTIONS = ("AVOID_ROUTE_TOWARD", "DIVERT_WITH_CAUTION", "HOLD_DIVERSION_LOCAL_CONGESTED",
           "NOTIFY_ONLY")

# Advisory hint for the receiving node. It is information only: nothing in the
# application maps it to a signal-control command.
RECOMMENDED_ACTIONS = ("NONE", "MONITOR", "REROUTE")

# event type -> topic key
EVENT_TOPICS = {
    "TRAFFIC_STATE_CHANGED": "congestion",
    "CONGESTION_THRESHOLD_EXCEEDED": "congestion",
    "VEHICLE_DENSITY_SURGE": "events",
    "EMERGENCY_VEHICLE_REPORTED": "events",
    "REROUTING_RECOMMENDATION": "rerouting",
    "NODE_STATUS": "status",
}


class SchemaError(ValueError):
    pass


def _text(limit):
    def check(value):
        return isinstance(value, str) and 0 < len(value) <= limit
    return check


def _number(low, high):
    def check(value):
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and low <= value <= high and math.isfinite(value))
    return check


def _integer(low, high):
    def check(value):
        return isinstance(value, int) and not isinstance(value, bool) and low <= value <= high
    return check


def _choice(options):
    def check(value):
        return isinstance(value, str) and value in options
    return check


def _iso_time(value):
    return isinstance(value, str) and iso_to_epoch(value) is not None


def iso_to_epoch(value):
    """Parse an ISO-8601 string with a UTC offset; None when it is not one."""
    if not isinstance(value, str) or len(value) > 40:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    try:
        return parsed.timestamp()
    except (OverflowError, OSError, ValueError):
        return None


def epoch_to_iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat(timespec="milliseconds")


DETAIL_FIELDS = {
    "TRAFFIC_STATE_CHANGED": {"previous_state": _choice(STATES)},
    "CONGESTION_THRESHOLD_EXCEEDED": {"threshold": _number(0, 100)},
    "VEHICLE_DENSITY_SURGE": {"vehicle_count": _integer(0, 100000),
                              "baseline_vehicle_count": _integer(0, 100000)},
    "EMERGENCY_VEHICLE_REPORTED": {"lane_id": _text(64), "source": _text(64),
                                   "active_seconds": _number(0, 3600)},
    "REROUTING_RECOMMENDATION": {"affected_intersection_id": _text(64),
                                 "source_message_id": _text(64),
                                 "action": _choice(ACTIONS), "reason": _text(400)},
    "NODE_STATUS": {"vehicle_count": _integer(0, 100000)},
}
LANE_FIELDS = {"vehicle_count": _integer(0, 100000), "occupancy": _number(0, 100),
               "score": _number(0, 100)}
ENVELOPE_FIELDS = {
    "message_id": _text(64),
    "protocol_version": _choice((PROTOCOL_VERSION,)),
    "network_id": _text(64),
    "sender_peer_id": _text(128),
    "node_id": _text(64),
    "intersection_id": _text(64),
    "timestamp": _number(0, 1e11),
    "timestamp_iso": _iso_time,
    "recommended_action": _choice(RECOMMENDED_ACTIONS),
    "sequence": _integer(1, MAX_SEQUENCE),
    "event_type": _choice(tuple(EVENT_TOPICS)),
    "traffic_state": _choice(STATES),
    "congestion_percent": _number(0, 100),
    "lanes": lambda value: isinstance(value, dict) and len(value) <= MAX_LANES,
    "expires_at": _number(0, 1e11),
    "details": lambda value: isinstance(value, dict),
    "signature": _text(200),
}


def _check_object(value, fields, where):
    if not isinstance(value, dict) or set(value) != set(fields):
        found = sorted(value) if isinstance(value, dict) else type(value).__name__
        raise SchemaError(f"{where}: fields do not match the schema (got {str(found)[:200]})")
    for name, check in fields.items():
        if not check(value[name]):
            raise SchemaError(f"{where}.{name}: invalid value")


def check_schema(message):
    _check_object(message, ENVELOPE_FIELDS, "message")
    if abs(iso_to_epoch(message["timestamp_iso"]) - message["timestamp"]) > 1.0:
        raise SchemaError("message.timestamp_iso: does not match timestamp")
    for lane_id, lane in message["lanes"].items():
        if not 0 < len(lane_id) <= 64:
            raise SchemaError("lanes: invalid lane id")
        _check_object(lane, LANE_FIELDS, "lane")
    _check_object(message["details"], DETAIL_FIELDS[message["event_type"]], "details")


def _reject_constant(name):
    raise SchemaError(f"non-finite number: {name}")


def _unique_keys(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise SchemaError("duplicate JSON key")
    return result


def decode(raw: bytes) -> dict:
    try:
        return json.loads(raw.decode("utf-8"), parse_constant=_reject_constant,
                          object_pairs_hook=_unique_keys)
    except SchemaError:
        raise
    except (ValueError, UnicodeDecodeError, RecursionError) as error:
        raise SchemaError(f"not valid JSON: {type(error).__name__}") from error


def canonical(message: dict) -> bytes:
    """Deterministic bytes of every field except the signature."""
    body = {key: value for key, value in message.items() if key != "signature"}
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def encode(message: dict) -> bytes:
    return json.dumps(message, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def build_message(draft: dict, *, network_id, peer_id, node_id, intersection_id, sequence,
                  private_key) -> dict:
    """Complete an unsigned draft from the publisher and sign it with the node key."""
    message = {
        "message_id": uuid.uuid4().hex,
        "protocol_version": PROTOCOL_VERSION,
        "network_id": network_id,
        "sender_peer_id": peer_id,
        "node_id": node_id,
        "intersection_id": intersection_id,
        "sequence": sequence,
        "timestamp_iso": epoch_to_iso(draft["timestamp"]),
        **{key: draft[key] for key in ("event_type", "timestamp", "expires_at", "traffic_state",
                                       "congestion_percent", "lanes", "details",
                                       "recommended_action")},
    }
    return sign(message, private_key)


def sign(message: dict, private_key) -> dict:
    signature = private_key.sign(SIGNING_PREFIX + canonical(message))
    return {**message, "signature": base64.b64encode(signature).decode("ascii")}


def verify_signature(message: dict) -> bool:
    """Check the signature against the public key embedded in the sender Peer ID."""
    try:
        public_key = ID.from_string(message["sender_peer_id"]).extract_public_key()
        if public_key is None:
            return False
        signature = base64.b64decode(message["signature"], validate=True)
        return bool(public_key.verify(SIGNING_PREFIX + canonical(message), signature))
    except Exception:
        return False
