"""Processes neighbor messages that already passed validation."""
from __future__ import annotations

import threading
import time

REPORT_EVENTS = ("TRAFFIC_STATE_CHANGED", "CONGESTION_THRESHOLD_EXCEEDED")
MAX_NEIGHBORS = 256


class TrafficEventConsumer:
    def __init__(self, settings, logger, advisor, publisher, node=None, clock=time.time,
                 echo=None):
        self.settings, self.logger, self.advisor = settings, logger, advisor
        self.publisher, self.node, self.clock = publisher, node, clock
        self.echo = echo             # optional callable(str): shows received events
        self.lock = threading.RLock()
        self.neighbors = {}          # intersection id -> latest report
        self.recommendations = {}    # intersection id -> active recommendation
        self.names = {}              # peer id -> node id
        self._newest = {}            # peer id -> (timestamp, sequence, expiry) of newest report
        self._logged_actions = {}    # intersection id -> last advice written to the log
        self.received = 0

    def relevant(self, message) -> bool:
        return not self.settings.neighbors or message["intersection_id"] in self.settings.neighbors

    def handle(self, message):
        sender, kind = message["sender_peer_id"], message["event_type"]
        relevant = self.relevant(message)
        summary = {"message_id": message["message_id"], "event_type": kind,
                   "intersection_id": message["intersection_id"], "sender": message["node_id"],
                   "state": message["traffic_state"], "score": message["congestion_percent"],
                   "recommended_action": message["recommended_action"],
                   "event_time": message["timestamp_iso"], "relevant": relevant}
        with self.lock:
            self.received += 1
            self.names.pop(sender, None)  # most recently heard peers are kept
            self.names[sender] = message["node_id"]
            while len(self.names) > MAX_NEIGHBORS:
                self.names.pop(next(iter(self.names)))
        # Periodic status goes to SQLite only, so it does not bury real events.
        self.logger.record("MESSAGE_RECEIVED", sender, summary, mirror=kind != "NODE_STATUS")
        if kind != "NODE_STATUS":
            self._display(message, relevant)
        if self.node is not None and kind != "NODE_STATUS":
            # Same shape the existing dashboard inbox already uses.
            self.node.receive({**message, "type": kind, "sender": message["node_id"],
                               "state": message["traffic_state"],
                               "score": message["congestion_percent"],
                               "received_at": self.clock()})
        if not relevant or kind == "REROUTING_RECOMMENDATION":
            # Neighbor recommendations are recorded only: never answered or
            # re-published, which is what prevents event loops.
            return None
        if kind not in REPORT_EVENTS and kind != "NODE_STATUS":
            return None
        return self._update_neighbor(message)

    def _display(self, message, relevant):
        """Show an accepted event to the operator. Never lets a display error escape."""
        if self.echo is None:
            return
        try:
            self.echo(
                f"[P2P RECEIVED] {message['event_type']} from {message['node_id']} "
                f"(peer {message['sender_peer_id'][:16]}...): {message['traffic_state']} "
                f"{message['congestion_percent']}% recommended_action={message['recommended_action']} "
                f"at {message['timestamp_iso']}{'' if relevant else ' (not a configured neighbor)'}")
        except Exception:
            pass

    def _update_neighbor(self, message):
        sender, name = message["sender_peer_id"], message["intersection_id"]
        if message["traffic_state"] == "Unknown":
            return None
        notification = message["event_type"] in REPORT_EVENTS
        report = message
        with self.lock:
            self._purge()
            order = (message["timestamp"], message["sequence"])
            newest = self._newest.get(sender)
            if newest and newest[2] > self.clock() and order <= newest[:2]:
                # Overtaken by a later report. Still announce it if it was severe and
                # so is the later one; never let it replace that newer information.
                current = self.neighbors.get(name)
                if not (notification and current and current["sender_peer_id"] == sender
                        and self.advisor.is_severe(message)
                        and self.advisor.is_severe(current)):
                    return None
                report = {**message, **{key: current[key] for key in (
                    "traffic_state", "congestion_percent", "expires_at", "lanes")}}
            else:
                if name not in self.neighbors and len(self.neighbors) >= MAX_NEIGHBORS:
                    return None
                if len(self._newest) >= MAX_NEIGHBORS and sender not in self._newest:
                    self._newest.pop(next(iter(self._newest)))
                self._newest[sender] = (*order, message["expires_at"])
                self.neighbors[name] = {key: message[key] for key in (
                    "sender_peer_id", "node_id", "traffic_state", "congestion_percent",
                    "timestamp", "expires_at", "lanes")}
                if not self.advisor.is_severe(message):
                    self.recommendations.pop(name, None)
                    self._logged_actions.pop(name, None)
                    return None
        if notification:
            self.logger.record("CONGESTION_NOTIFICATION_RECEIVED", sender, {
                "message_id": message["message_id"], "intersection_id": name,
                "state": message["traffic_state"], "score": message["congestion_percent"]})
        local = self.publisher.current_metrics()
        recommendation = self.advisor.evaluate(
            report, local, self.publisher.decision if local else None)
        with self.lock:
            self.recommendations[name] = recommendation
            changed = recommendation["action"] != self._logged_actions.get(name)
            self._logged_actions[name] = recommendation["action"]
        if changed:  # repeated reports with the same advice are not logged again
            self.logger.record("REROUTING_RECOMMENDATION_GENERATED", sender, recommendation)
        if notification:
            self.publisher.rerouting(recommendation)  # the publisher applies its cooldown
        return recommendation

    def _purge(self):
        """Drop expired entries so they never block or outlive new neighbors."""
        now = self.clock()
        for table in (self.neighbors, self.recommendations):
            for name in [k for k, v in table.items() if v["expires_at"] <= now]:
                del table[name]
        for name in [k for k in self._logged_actions if k not in self.neighbors]:
            del self._logged_actions[name]

    def snapshot(self):
        with self.lock:
            self._purge()
            return {"neighbors": dict(self.neighbors),
                    "recommendations": list(self.recommendations.values()),
                    "messages_received": self.received}
