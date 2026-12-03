"""Message format, validation, publishing rules, coordination and storage (no sockets)."""
import ast
import json
import tempfile
import time
import unittest
from pathlib import Path

try:
    from libp2p.crypto.ed25519 import create_new_key_pair
    from networking.p2p import schema
    from networking.p2p.advisor import RerouteAdvisor
    from networking.p2p.consumer import TrafficEventConsumer
    from networking.p2p.identity import IdentityError, load_or_create_identity, peer_id_of
    from networking.p2p.monitor import backoff_delay
    from networking.p2p.publisher import TrafficEventPublisher
    from networking.p2p.settings import from_env
    from networking.p2p.storage import Database, NetworkLogger, ReplayStore, SequenceCounter
    from networking.p2p.validator import MessageValidator, Rejected
    AVAILABLE = True
except ImportError:
    AVAILABLE = False

from ledger.event_logger import EventLedger

ROOT = Path(__file__).resolve().parents[1]


class Clock:
    def __init__(self):
        self.now = 1_000_000.0

    def __call__(self):
        return self.now


def traffic(state="Gridlocked", score=92.0, vehicles=9):
    snapshot = {"vehicle_count": vehicles,
                "lanes": {"lane_1": {"vehicle_count": vehicles, "occupancy": score}}}
    congestion = {"state": state, "score": score,
                  "context": {"lane_scores": {"lane_1": score}}}
    return snapshot, congestion


@unittest.skipUnless(AVAILABLE, "libp2p is not installed")
class Base(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.dir = Path(self.temp.name)
        self.databases = []
        self.addCleanup(lambda: [d.close() for d in self.databases])

    def settings(self, **env):
        values = {"P2P_IDENTITY_FILE": str(self.dir / "id.key"),
                  "P2P_DATABASE": str(self.dir / "net.sqlite3"),
                  **{key: str(value) for key, value in env.items()}}
        return from_env("intersection_B", "127.0.0.1", 0, 80.0, values)

    def database(self, name="net.sqlite3"):
        database = Database(self.dir / name)
        self.databases.append(database)
        return database

    def message(self, key, event_type="CONGESTION_THRESHOLD_EXCEEDED", sequence=1, now=None,
                state="Gridlocked", score=92.0, intersection="intersection_A", **changes):
        now = time.time() if now is None else now
        details = {"CONGESTION_THRESHOLD_EXCEEDED": {"threshold": 80.0},
                   "TRAFFIC_STATE_CHANGED": {"previous_state": "Impeded"},
                   "NODE_STATUS": {"vehicle_count": 3},
                   "REROUTING_RECOMMENDATION": {
                       "affected_intersection_id": "x", "source_message_id": "y",
                       "action": "NOTIFY_ONLY", "reason": "z"}}[event_type]
        draft = {"event_type": event_type, "timestamp": now, "expires_at": now + 60,
                 "details": details, "traffic_state": state, "congestion_percent": score,
                 "recommended_action": "REROUTE",
                 "lanes": {"lane_1": {"vehicle_count": 4, "occupancy": 90.0, "score": 93.0}}}
        built = schema.build_message(
            draft, network_id="flowstate-local", peer_id=peer_id_of(key), node_id=intersection,
            intersection_id=intersection, sequence=sequence, private_key=key.private_key)
        if changes:
            built = schema.sign({**built, **changes}, key.private_key)
        return built


class SchemaAndValidationTests(Base):
    def setUp(self):
        super().setUp()
        self.config = self.settings()
        self.key = create_new_key_pair()
        self.peer = peer_id_of(self.key)
        self.validator = MessageValidator(self.config, ReplayStore(self.database()))
        self.topic = self.config.wire_topic("congestion")

    def reason(self, message, topic=None, origin=None, now=None):
        raw = message if isinstance(message, bytes) else schema.encode(message)
        with self.assertRaises(Rejected) as caught:
            self.validator.validate(raw, topic or self.topic, origin or self.peer, now)
        return caught.exception.reason

    def test_valid_message_is_accepted_with_all_required_fields(self):
        message = self.message(self.key)
        accepted = self.validator.validate(schema.encode(message), self.topic, self.peer)
        for field in ("message_id", "protocol_version", "sender_peer_id", "node_id",
                      "intersection_id", "timestamp", "sequence", "event_type", "traffic_state",
                      "congestion_percent", "lanes", "expires_at", "signature",
                      "timestamp_iso", "recommended_action"):
            self.assertIn(field, accepted)

    def test_iso_time_and_recommended_action_are_validated(self):
        good = self.message(self.key)
        self.assertEqual(schema.iso_to_epoch(good["timestamp_iso"]) // 1, good["timestamp"] // 1)
        for changes in ({"timestamp_iso": "yesterday"},
                        {"timestamp_iso": "2026-12-02T10:00:00"},       # no UTC offset
                        {"timestamp_iso": "2020-01-01T00:00:00+00:00"},  # disagrees with timestamp
                        {"recommended_action": "OPEN_ALL_GREEN"},         # a command, not advice
                        {"recommended_action": None}):
            bad = schema.sign({**good, **changes}, self.key.private_key)
            self.assertEqual(self.reason(bad), "invalid_schema", changes)

    def test_recommended_action_follows_published_state(self):
        publisher = TrafficEventPublisher(self.config)
        for state, score, expected in (("Gridlocked", 86.5, "REROUTE"), ("Impeded", 50.0, "MONITOR"),
                                       ("Fluid", 10.0, "NONE"), ("Fluid", 85.0, "REROUTE")):
            publisher.metrics = {"traffic_state": state, "congestion_percent": score, "lanes": {}}
            publisher._observed_at = publisher.clock()
            self.assertEqual(publisher._draft("NODE_STATUS", {})["recommended_action"], expected)

    def test_default_congestion_topic_is_traffic_congestion(self):
        self.assertEqual(self.config.topics["congestion"], "traffic/congestion")
        self.assertEqual(self.topic, "flowstate-local/traffic/congestion")
        for kind in ("TRAFFIC_STATE_CHANGED", "CONGESTION_THRESHOLD_EXCEEDED"):
            self.assertEqual(self.config.topics[schema.EVENT_TOPICS[kind]], "traffic/congestion")
        message = self.message(self.key, event_type="TRAFFIC_STATE_CHANGED")
        self.assertEqual(self.validator.validate(schema.encode(message), self.topic, self.peer)
                         ["event_type"], "TRAFFIC_STATE_CHANGED")

    def test_duplicate_is_rejected(self):
        message = self.message(self.key)
        self.validator.validate(schema.encode(message), self.topic, self.peer)
        self.assertEqual(self.reason(message), "duplicate")

    def test_reused_sequence_is_rejected_as_replay(self):
        self.validator.validate(schema.encode(self.message(self.key)), self.topic, self.peer)
        self.assertEqual(self.reason(self.message(self.key)), "replay")

    def test_replay_protection_survives_restart(self):
        message = self.message(self.key)
        self.validator.validate(schema.encode(message), self.topic, self.peer)
        restarted = MessageValidator(self.config, ReplayStore(self.database()))
        with self.assertRaisesRegex(Rejected, "duplicate"):
            restarted.validate(schema.encode(message), self.topic, self.peer)

    def test_replay_store_is_bounded_and_fails_closed(self):
        store = ReplayStore(self.database("small.db"), capacity=2)
        later = time.time() + 60
        self.assertEqual(store.register("a", "p", 1, later), "new")
        self.assertEqual(store.register("b", "p", 2, later), "new")
        self.assertEqual(store.register("c", "p", 3, later), "full")
        self.assertEqual(store.register("c", "p", 3, later + 999, now=later + 600), "new")

    def test_expired_future_and_overlong_lifetimes(self):
        now = time.time()
        self.assertEqual(self.reason(self.message(self.key, now=now - 120)), "expired")
        self.assertEqual(self.reason(self.message(self.key, now=now + 120)),
                         "timestamp_in_future")
        self.assertEqual(self.reason(self.message(self.key, expires_at=now + 99999)),
                         "invalid_lifetime")
        self.assertEqual(self.reason(self.message(self.key, expires_at=now - 5)),
                         "invalid_lifetime")

    def test_tampering_breaks_the_signature(self):
        message = {**self.message(self.key), "congestion_percent": 12.0}
        self.assertEqual(self.reason(message), "bad_signature")

    def test_signature_from_another_key_is_rejected(self):
        message = schema.sign(self.message(self.key), create_new_key_pair().private_key)
        self.assertEqual(self.reason(message), "bad_signature")

    def test_sender_must_match_the_pubsub_origin(self):
        other = create_new_key_pair()
        self.assertEqual(self.reason(self.message(self.key), origin=peer_id_of(other)),
                         "sender_mismatch")

    def test_schema_violations(self):
        good = self.message(self.key)
        bad = [
            b"not json", b"[]", b"\xff\xfe", b"[" * 5000,
            b'{"message_id":"a","message_id":"b"}',
            schema.encode(good).replace(b'"congestion_percent":92.0',
                                        b'"congestion_percent":NaN'),
            {k: v for k, v in good.items() if k != "sequence"},
            {**good, "signal_command": "ALL_GREEN"},
            {**good, "protocol_version": "9.9"},
            {**good, "event_type": "SET_SIGNAL_PHASE"},
            {**good, "congestion_percent": 101},
            {**good, "sequence": True},
            {**good, "lanes": {"lane_1": {"frame": "base64video"}}},
            {**good, "details": {"threshold": 80.0, "green_seconds": 90}},
        ]
        for item in bad:
            with self.subTest(item=str(item)[:80]):
                self.assertEqual(self.reason(item), "invalid_schema")

    def test_size_network_and_topic(self):
        self.assertEqual(self.reason(b"x" * 9000), "too_large")
        self.assertEqual(self.reason(self.message(self.key, network_id="another-region")),
                         "wrong_network")
        self.assertEqual(self.reason(self.message(self.key),
                                     topic=self.config.wire_topic("events")), "wrong_topic")

    def test_per_peer_rate_limit_does_not_affect_other_peers(self):
        validator = MessageValidator(self.settings(P2P_RATE_BURST=3, P2P_RATE_PER_SECOND=0.001),
                                     ReplayStore(self.database("rate.db")))
        for number in range(1, 4):
            validator.validate(schema.encode(self.message(self.key, sequence=number)),
                               self.topic, self.peer)
        with self.assertRaisesRegex(Rejected, "rate_limited"):
            validator.validate(schema.encode(self.message(self.key, sequence=4)),
                               self.topic, self.peer)
        other = create_new_key_pair()
        validator.validate(schema.encode(self.message(other)), self.topic, peer_id_of(other))

    def test_trusted_peer_allowlist(self):
        validator = MessageValidator(self.settings(P2P_TRUSTED_PEERS="12D3KooWSomeoneElse"),
                                     ReplayStore(self.database("trust.db")))
        with self.assertRaisesRegex(Rejected, "untrusted_peer"):
            validator.validate(schema.encode(self.message(self.key)), self.topic, self.peer)


class PublisherTests(Base):
    def setUp(self):
        super().setUp()
        self.clock = Clock()
        self.publisher = TrafficEventPublisher(
            self.settings(P2P_COOLDOWN=10, P2P_QUEUE_SIZE=5), self.clock)

    def step(self, state, score, vehicles=9, broadcast=True):
        self.publisher.observe(*traffic(state, score, vehicles))
        if broadcast:
            self.publisher.on_local_event(
                {"type": "TRAFFIC_STATE_CHANGED", "state": state, "score": score})

    def sent(self):
        return [d["event_type"] for d in self.publisher.take(lambda _: True)]

    def test_state_change_and_threshold_use_existing_values(self):
        self.step("Impeded", 50.0)
        self.assertEqual(self.sent(), ["TRAFFIC_STATE_CHANGED"])
        self.clock.now += 20
        self.step("Gridlocked", 92.0)
        drafts = self.publisher.take(lambda _: True)
        self.assertEqual([d["event_type"] for d in drafts],
                         ["TRAFFIC_STATE_CHANGED", "CONGESTION_THRESHOLD_EXCEEDED"])
        self.assertEqual(drafts[0]["details"], {"previous_state": "Impeded"})
        self.assertEqual(drafts[0]["lanes"]["lane_1"]["score"], 92.0)

    def test_flapping_is_held_back_then_final_state_is_sent(self):
        self.step("Fluid", 20.0)
        self.step("Impeded", 40.0)
        self.assertEqual(len(self.sent()), 2)
        for _ in range(20):
            self.clock.now += 0.1
            self.step("Fluid", 20.0)
            self.step("Impeded", 40.0)
        self.step("Fluid", 20.0)
        self.assertEqual(self.sent(), [])
        self.clock.now += 11
        self.publisher.flush_deferred()
        drafts = self.publisher.take(lambda _: True)
        self.assertEqual([d["traffic_state"] for d in drafts], ["Fluid"])

    def test_density_surge_and_emergency(self):
        self.step("Fluid", 10.0, vehicles=3, broadcast=False)
        self.clock.now += 1
        self.step("Fluid", 20.0, vehicles=12, broadcast=False)
        self.assertEqual(self.sent(), ["VEHICLE_DENSITY_SURGE"])
        self.publisher.on_local_event({
            "type": "EMERGENCY_VEHICLE_REPORTED", "lane_id": "lane_2",
            "source": "dashboard_simulation", "active_seconds": 45})
        self.assertEqual(self.sent(), ["EMERGENCY_VEHICLE_REPORTED"])

    def test_old_measurements_are_not_advertised_as_current(self):
        self.assertEqual(self.publisher.status_draft()["traffic_state"], "Unknown")
        self.step("Gridlocked", 92.0, broadcast=False)
        self.assertEqual(self.publisher.status_draft()["traffic_state"], "Gridlocked")
        self.clock.now += 31
        stale = self.publisher.status_draft()
        self.assertEqual((stale["traffic_state"], stale["congestion_percent"], stale["lanes"]),
                         ("Unknown", 0.0, {}))
        self.assertIsNone(self.publisher.current_metrics())

    def test_queue_is_bounded_expires_and_waits_for_neighbors(self):
        for number in range(20):
            self.publisher.on_local_event({
                "type": "EMERGENCY_VEHICLE_REPORTED", "lane_id": f"lane_{number}"})
        self.assertEqual(len(self.publisher.queue), 5)
        self.assertEqual(self.publisher.take(lambda _: False), [])
        self.assertEqual(len(self.publisher.queue), 5)
        self.clock.now += 61
        self.assertEqual(self.publisher.take(lambda _: True), [])
        self.assertEqual(self.publisher.dropped, 20)


class CoordinationTests(Base):
    def setUp(self):
        super().setUp()
        self.config = self.settings(P2P_APPROACH_MAP="intersection_A=lane_1")
        self.publisher = TrafficEventPublisher(self.config)
        self.ledger = EventLedger(self.dir / "ledger.jsonl")
        self.logger = NetworkLogger(self.database(), self.ledger)
        self.consumer = TrafficEventConsumer(
            self.config, self.logger, RerouteAdvisor(self.config), self.publisher)
        self.key = create_new_key_pair()

    def recommend(self, state, score):
        self.publisher.observe(*traffic(state, score))
        return self.consumer.handle(self.message(self.key))

    def test_received_event_is_displayed_and_display_errors_are_contained(self):
        lines = []
        self.consumer.echo = lines.append
        self.consumer.handle(self.message(self.key))
        self.assertEqual(len(lines), 1)
        for expected in ("[P2P RECEIVED]", "CONGESTION_THRESHOLD_EXCEEDED", "Gridlocked",
                         "recommended_action=REROUTE", "intersection_A"):
            self.assertIn(expected, lines[0])
        self.consumer.handle(self.message(self.key, event_type="NODE_STATUS", sequence=2))
        self.assertEqual(len(lines), 1)  # periodic status is not announced

        def broken(_):
            raise OSError("stdout closed")
        self.consumer.echo = broken
        self.consumer.handle(self.message(self.key, sequence=3))  # must not raise

    def test_recommendation_depends_on_local_traffic(self):
        for state, score, action in (
                ("Fluid", 10.0, "AVOID_ROUTE_TOWARD"),
                ("Impeded", 50.0, "DIVERT_WITH_CAUTION"),
                ("Gridlocked", 91.0, "HOLD_DIVERSION_LOCAL_CONGESTED")):
            self.consumer._newest.clear()
            result = self.recommend(state, score)
            self.assertEqual(result["action"], action)
            self.assertEqual(result["approach_lane"], "lane_1")
            self.assertTrue(result["advisory_only"])

    def test_events_are_recorded_locally(self):
        self.recommend("Fluid", 10.0)
        types = {row["event_type"] for row in self.logger.events()}
        self.assertEqual(types, {"MESSAGE_RECEIVED", "CONGESTION_NOTIFICATION_RECEIVED",
                                 "REROUTING_RECOMMENDATION_GENERATED"})
        for row in self.logger.events():
            self.assertTrue(row["event_id"] and row["timestamp"] and row["peer_id"])
        self.assertIn("P2P_REROUTING_RECOMMENDATION_GENERATED",
                      [r["event_type"] for r in self.ledger.recent(20)])

    def test_recommendations_do_not_loop(self):
        self.publisher.observe(*traffic("Fluid", 10.0))
        for number in range(1, 6):
            self.consumer.handle(self.message(self.key, sequence=number))
        self.assertEqual(len(self.publisher.take(lambda _: True)), 1)  # cooldown
        self.consumer.handle(self.message(self.key, "REROUTING_RECOMMENDATION", sequence=9))
        self.assertEqual(self.publisher.take(lambda _: True), [])

    def test_unchanged_advice_is_logged_once(self):
        self.publisher.observe(*traffic("Fluid", 10.0))
        for number in range(1, 5):
            self.consumer.handle(self.message(self.key, "NODE_STATUS", number))
        self.assertEqual(len(self.logger.events("REROUTING_RECOMMENDATION_GENERATED")), 1)

    def test_older_report_cannot_revive_a_cleared_warning(self):
        now = time.time()
        self.consumer.handle(self.message(self.key, "NODE_STATUS", 5, now, "Fluid", 5.0))
        self.consumer.handle(self.message(self.key, sequence=6, now=now - 10))
        self.assertEqual(self.consumer.snapshot()["recommendations"], [])

    def test_recovery_clears_the_recommendation(self):
        now = time.time()
        self.consumer.handle(self.message(self.key, now=now - 1))
        self.assertEqual(len(self.consumer.snapshot()["recommendations"]), 1)
        self.consumer.handle(self.message(self.key, "TRAFFIC_STATE_CHANGED", 2, now,
                                          "Fluid", 8.0))
        self.assertEqual(self.consumer.snapshot()["recommendations"], [])

    def test_expired_neighbors_never_block_new_ones(self):
        clock = Clock()
        self.consumer.clock = clock
        self.publisher.clock = clock
        for index in range(300):
            key = create_new_key_pair()
            self.consumer.handle(self.message(key, "NODE_STATUS", 1, clock.now,
                                              intersection=f"fake{index}"))
        clock.now += 86400
        result = self.consumer.handle(self.message(self.key, now=clock.now,
                                                   intersection="real_one"))
        self.assertIsNotNone(result)
        self.assertIn("real_one", self.consumer.snapshot()["neighbors"])

    def test_event_queued_before_a_newer_status_still_notifies(self):
        now = time.time()
        self.consumer.handle(self.message(self.key, "NODE_STATUS", 7, now, "Gridlocked", 95.0))
        self.consumer.handle(self.message(self.key, "CONGESTION_THRESHOLD_EXCEEDED", 5, now - 5))
        self.assertEqual(len(self.logger.events("CONGESTION_NOTIFICATION_RECEIVED")), 1)
        self.assertEqual(self.consumer.snapshot()["neighbors"]["intersection_A"]["timestamp"], now)

    def test_non_neighbors_are_recorded_but_not_acted_on(self):
        self.config.neighbors = frozenset({"intersection_C"})
        self.assertIsNone(self.consumer.handle(self.message(self.key)))
        self.assertEqual([r["event_type"] for r in self.logger.events()], ["MESSAGE_RECEIVED"])

    def test_networking_code_cannot_reach_the_signal_controller(self):
        for path in (ROOT / "networking").rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if isinstance(node, (ast.Import, ast.ImportFrom)):
                    names = [getattr(node, "module", "") or ""] + [a.name for a in node.names]
                    self.assertFalse([n for n in names if n.startswith("automation")
                                      or n == "SignalController"], str(path))


class SettingsTests(Base):
    def test_unusable_values_are_rejected_at_startup(self):
        for name, value in (("P2P_QUEUE_SIZE", "0"), ("P2P_RATE_BURST", "0"),
                            ("P2P_STATUS_INTERVAL", "0"), ("P2P_BACKOFF_BASE", "nan"),
                            ("P2P_MAX_MESSAGE_BYTES", "10"),
                            ("P2P_COOLDOWN", "-1"), ("P2P_PING_INTERVAL", "abc")):
            with self.assertRaises(ValueError, msg=name):
                self.settings(**{name: value})

    def test_port_must_be_valid(self):
        with self.assertRaises(ValueError):
            from_env("n", "127.0.0.1", 70000, 80.0, {})

    def test_defaults_are_valid(self):
        self.assertEqual(self.settings().queue_size, 100)


class AddressBookTests(Base):
    class Peers:
        class host:
            @staticmethod
            def get_id():
                return "self"

        @staticmethod
        def trusted(_):
            return True

    def monitor(self):
        from networking.p2p.monitor import NetworkMonitor
        return NetworkMonitor(self.settings(), self.Peers(), NetworkLogger(self.database()))

    def test_bootstrap_peer_learns_additional_and_changed_addresses(self):
        monitor = self.monitor()
        monitor.add_peer("p", ["/ip4/10.0.0.1/tcp/5101"], "bootstrap")
        monitor.add_peer("p", ["/ip4/10.0.0.9/tcp/5101"], "mdns")
        monitor.add_peer("p", ["/ip4/10.0.0.9/tcp/5101"], "mdns")
        self.assertEqual(monitor.book["p"].addresses,
                         ["/ip4/10.0.0.1/tcp/5101", "/ip4/10.0.0.9/tcp/5101"])
        self.assertEqual(monitor.book["p"].source, "bootstrap")

    def test_address_list_stays_small(self):
        monitor = self.monitor()
        monitor.add_peer("p", ["/ip4/10.0.0.1/tcp/1"], "bootstrap")
        for index in range(2, 40):
            monitor.add_peer("p", [f"/ip4/10.0.0.{index}/tcp/1"], "mdns")
        self.assertLessEqual(len(monitor.book["p"].addresses), 8)
        self.assertEqual(monitor.book["p"].addresses[0], "/ip4/10.0.0.1/tcp/1")


class IdentityAndStorageTests(Base):
    def test_identity_persists_and_is_unique(self):
        first = peer_id_of(load_or_create_identity(self.dir / "a.key"))
        self.assertEqual(first, peer_id_of(load_or_create_identity(self.dir / "a.key")))
        self.assertNotEqual(first, peer_id_of(load_or_create_identity(self.dir / "b.key")))

    @unittest.skipUnless(hasattr(__import__("os"), "getuid"), "POSIX permissions")
    def test_identity_file_is_private(self):
        load_or_create_identity(self.dir / "a.key")
        self.assertEqual((self.dir / "a.key").stat().st_mode & 0o777, 0o600)

    def test_damaged_identity_is_not_replaced(self):
        (self.dir / "a.key").write_bytes(b"garbage")
        with self.assertRaises(IdentityError):
            load_or_create_identity(self.dir / "a.key")
        self.assertEqual((self.dir / "a.key").read_bytes(), b"garbage")

    def test_sequence_keeps_increasing_after_restart(self):
        first = SequenceCounter(self.database()).next()
        self.assertGreater(SequenceCounter(self.database()).next(), first)

    def test_rejection_logging_is_throttled(self):
        logger = NetworkLogger(self.database())
        for _ in range(100):
            logger.rejected("peer", "bad_signature")
        self.assertEqual(len(logger.events("MESSAGE_REJECTED")), 5)

    def test_logging_failure_does_not_raise(self):
        database = self.database()
        logger = NetworkLogger(database)
        database.close()
        logger.record("PEER_CONNECTED", "peer")

    def test_rejections_from_many_identities_are_capped(self):
        ledger = EventLedger(self.dir / "flood.jsonl")
        logger = NetworkLogger(self.database(), ledger)
        for index in range(5000):
            logger.rejected(f"peer{index}", "untrusted_peer")
        self.assertLessEqual(len(logger.events("MESSAGE_REJECTED", limit=10000)), 61)
        self.assertLess(len(ledger.recent(10000)), 150)

    def test_ledger_entries_are_rate_limited_but_database_keeps_all(self):
        ledger = EventLedger(self.dir / "burst.jsonl")
        logger = NetworkLogger(self.database(), ledger, ledger_burst=10, ledger_per_second=0.001)
        for index in range(50):
            logger.record("PEER_CONNECTED", f"peer{index}")
        self.assertEqual(len(ledger.recent(1000)), 10)
        self.assertEqual(len(logger.events("PEER_CONNECTED", limit=1000)), 50)

    def test_exponential_backoff_is_capped(self):
        delays = [backoff_delay(n, 1.0, 30.0, jitter=0) for n in range(1, 8)]
        self.assertEqual(delays, [1, 2, 4, 8, 16, 30, 30])


if __name__ == "__main__":
    unittest.main()
