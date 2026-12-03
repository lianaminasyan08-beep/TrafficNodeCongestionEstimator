"""Turns outputs of the existing traffic modules into network event drafts.

No detection, classification or inference happens here: states, scores and lane
measurements are copied from the existing pipeline. Calls are cheap and never
block on the network; drafts wait in a bounded queue for the network thread.
"""
from __future__ import annotations

import threading
import time
from collections import deque


def _clamp(value, low=0.0, high=100.0):
    try:
        value = float(value)
    except (TypeError, ValueError):
        return low
    return low if value != value else max(low, min(high, value))


class TrafficEventPublisher:
    def __init__(self, settings, clock=time.time):
        self.settings, self.clock = settings, clock
        self.lock = threading.RLock()
        self.queue = deque()
        self.dropped = 0
        self.metrics = {"traffic_state": "Unknown", "congestion_percent": 0.0, "lanes": {}}
        self.vehicle_count = 0
        self.decision = {}
        self._observed_at = None
        self._published_state = "Unknown"
        self._above = False
        self._last_sent = {}
        self._deferred = {}
        self._counts = deque()

    # -- inputs from the existing application --------------------------------
    def observe(self, snapshot, congestion, decision=None):
        """Record the latest local measurements (called once per processed frame)."""
        with self.lock:
            scores = congestion.get("context", {}).get("lane_scores", {})
            lanes = {}
            for lane_id, lane in list(snapshot.get("lanes", {}).items())[:32]:
                lanes[str(lane_id)[:64]] = {
                    "vehicle_count": int(max(0, lane.get("vehicle_count", 0))),
                    "occupancy": round(_clamp(lane.get("occupancy", 0)), 2),
                    "score": round(_clamp(scores.get(lane_id, 0)), 2),
                }
            self.metrics = {
                "traffic_state": congestion.get("state", "Unknown"),
                "congestion_percent": round(_clamp(congestion.get("score", 0)), 2),
                "lanes": lanes,
            }
            self.vehicle_count = int(max(0, snapshot.get("vehicle_count", 0)))
            self.decision = dict(decision or {})
            self._observed_at = self.clock()
            if self.metrics["congestion_percent"] < self.settings.severe_threshold:
                self._above = False
                self._deferred.pop("congestion", None)
            self._check_density()

    def current_metrics(self):
        """Latest local measurements, or None if there are none or they are old."""
        with self.lock:
            if (self._observed_at is None
                    or self.clock() - self._observed_at > self.settings.stale_after):
                return None
            return dict(self.metrics)

    def on_local_event(self, event) -> bool:
        """Handle an event the application already broadcasts. True if queued."""
        kind = event.get("type")
        with self.lock:
            if kind == "TRAFFIC_STATE_CHANGED":
                return self._state_event(event)
            if kind == "EMERGENCY_VEHICLE_REPORTED":
                details = {"lane_id": str(event.get("lane_id", "unknown"))[:64],
                           "source": str(event.get("source", "unknown"))[:64],
                           "active_seconds": _clamp(event.get("active_seconds", 0), 0, 3600)}
                return self._send(self._draft(kind, details), ("emergency", details["lane_id"]))
            return False

    def rerouting(self, recommendation) -> bool:
        details = {key: recommendation[key] for key in
                   ("affected_intersection_id", "source_message_id", "action", "reason")}
        key = ("rerouting", details["affected_intersection_id"], details["action"])
        with self.lock:
            return self._send(self._draft("REROUTING_RECOMMENDATION", details), key)

    def status_draft(self):
        with self.lock:
            current = self.current_metrics() is not None
            draft = self._draft("NODE_STATUS",
                                {"vehicle_count": self.vehicle_count if current else 0})
            if not current:  # never present old measurements as the present state
                draft.update({"traffic_state": "Unknown", "congestion_percent": 0.0,
                              "lanes": {}})
            return draft

    # -- event rules ----------------------------------------------------------
    def _state_event(self, event):
        state = event.get("state", self.metrics["traffic_state"])
        score = round(_clamp(event.get("score", self.metrics["congestion_percent"])), 2)
        self.metrics = {**self.metrics, "traffic_state": state, "congestion_percent": score}
        if self._observed_at is None:
            self._observed_at = self.clock()
        queued = False
        if state != self._published_state:
            draft = self._draft("TRAFFIC_STATE_CHANGED",
                                {"previous_state": self._published_state})
            if self._send(draft, ("state", state)):
                self._published_state = state
                self._deferred.pop("state", None)
                queued = True
            else:
                self._deferred["state"] = state
        else:
            self._deferred.pop("state", None)
        if score >= self.settings.severe_threshold and not self._above:
            self._above = True
            queued = self._congestion_event() or queued
        elif score < self.settings.severe_threshold:
            self._above = False
        return queued

    def _congestion_event(self):
        draft = self._draft("CONGESTION_THRESHOLD_EXCEEDED",
                            {"threshold": float(self.settings.severe_threshold)})
        if self._send(draft, ("congestion",)):
            self._deferred.pop("congestion", None)
            return True
        self._deferred["congestion"] = True
        return False

    def flush_deferred(self):
        """Send changes held back by a cooldown if they are still true."""
        with self.lock:
            if self._deferred and self.current_metrics() is None:
                self._deferred.clear()
            state = self._deferred.get("state")
            if state is not None:
                if state != self.metrics["traffic_state"] or state == self._published_state:
                    self._deferred.pop("state")
                elif self._ready(("state", state)):
                    self._state_event({"state": state})
            if self._deferred.get("congestion") and self._ready(("congestion",)):
                self._congestion_event()

    def _check_density(self):
        now, count = self.clock(), self.vehicle_count
        while self._counts and now - self._counts[0][0] > self.settings.density_window:
            self._counts.popleft()
        if self._counts:
            baseline = min(value for _, value in self._counts)
            if (count - baseline >= self.settings.density_delta
                    and count >= baseline * self.settings.density_ratio):
                self._send(self._draft("VEHICLE_DENSITY_SURGE", {
                    "vehicle_count": count, "baseline_vehicle_count": baseline}), ("density",))
        self._counts.append((now, count))
        while len(self._counts) > 2000:
            self._counts.popleft()

    # -- queue ----------------------------------------------------------------
    def _draft(self, event_type, details):
        now = self.clock()
        metrics = self.current_metrics() or {
            "traffic_state": "Unknown", "congestion_percent": 0.0, "lanes": {}}
        return {"event_type": event_type, "timestamp": now,
                "expires_at": now + self.settings.message_ttl, "details": details,
                "recommended_action": self._recommended_action(event_type, details, metrics),
                **metrics}

    def _recommended_action(self, event_type, details, metrics):
        """Advisory hint for neighbors, derived from values the pipeline already produced.

        It is never a command: receivers only record it and feed it to the
        advisory layer; no code path leads from it to the signal controller.
        """
        if event_type == "REROUTING_RECOMMENDATION":
            return {"AVOID_ROUTE_TOWARD": "REROUTE", "DIVERT_WITH_CAUTION": "REROUTE",
                    "HOLD_DIVERSION_LOCAL_CONGESTED": "MONITOR"}.get(details.get("action"), "NONE")
        state, score = metrics["traffic_state"], metrics["congestion_percent"]
        if state == "Gridlocked" or (state != "Unknown"
                                     and score >= self.settings.severe_threshold):
            return "REROUTE"
        return "MONITOR" if state == "Impeded" else "NONE"

    def _ready(self, key):
        return self.clock() - self._last_sent.get(key, float("-inf")) >= self.settings.cooldown

    def _send(self, draft, cooldown_key):
        if not self._ready(cooldown_key):
            return False
        self._last_sent[cooldown_key] = draft["timestamp"]
        if len(self._last_sent) > 500:
            self._last_sent = {k: v for k, v in self._last_sent.items()
                               if self.clock() - v < self.settings.cooldown}
        if len(self.queue) >= self.settings.queue_size:
            self.queue.popleft()
            self.dropped += 1
        self.queue.append(draft)
        return True

    def take(self, can_send):
        """Remove and return queued drafts whose topic currently has a neighbor."""
        now = self.clock()
        with self.lock:
            ready, waiting = [], deque()
            for draft in self.queue:
                if draft["expires_at"] <= now:
                    self.dropped += 1
                elif can_send(draft["event_type"]):
                    ready.append(draft)
                else:
                    waiting.append(draft)
            self.queue = waiting
            return ready

    def requeue(self, draft):
        with self.lock:
            if len(self.queue) < self.settings.queue_size:
                self.queue.appendleft(draft)
            else:
                self.dropped += 1
