"""Real libp2p nodes exchanging messages over TCP, plus failure handling."""
import json
import socket
import tempfile
import time
import unittest
from pathlib import Path

try:
    from libp2p.crypto.ed25519 import create_new_key_pair
    from networking.factory import DisabledNetwork, create_network
    from networking.p2p import schema
    from tests.p2p_harness import (CuttableLink, free_port, grafting_rpc, hostile_peer,
                                   only_via, peer_exchange_rpc, send_raw, wait_until)
    AVAILABLE = True
except ImportError:
    AVAILABLE = False

from ledger.event_logger import EventLedger
from networking.broadcaster import Broadcaster
from networking.p2p_node import P2PNetwork, TrafficNode

JAM = ({"vehicle_count": 14, "lanes": {"lane_1": {"vehicle_count": 14, "occupancy": 96}}},
       {"state": "Gridlocked", "score": 91.0, "context": {"lane_scores": {"lane_1": 96}}})


@unittest.skipUnless(AVAILABLE, "libp2p is not installed")
class Cluster(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.dir = Path(self.temp.name)
        self.nets = []
        self.network_id = f"test-{free_port()}"

    def tearDown(self):
        for net in self.nets:
            net.close()
        self.temp.cleanup()

    def node(self, name, port=None, **env):
        values = {
            "P2P_IDENTITY_FILE": str(self.dir / f"{name}.key"),
            "P2P_DATABASE": str(self.dir / f"{name}.sqlite3"),
            "P2P_NETWORK_ID": self.network_id, "P2P_MDNS": "0", "P2P_COOLDOWN": "0.5",
            "P2P_BACKOFF_BASE": "0.3", "P2P_BACKOFF_MAX": "1.5", "P2P_STATUS_INTERVAL": "1",
            "P2P_PING_INTERVAL": "1", "P2P_LOG_LEVEL": "CRITICAL",
            **{key: str(value) for key, value in env.items()}}
        inbox = TrafficNode(name)
        ledger = EventLedger(self.dir / f"{name}.jsonl")
        net = create_network(inbox, ledger, name, "127.0.0.1", port or free_port(), [], 80.0,
                             values)
        net.start()
        self.assertTrue(net.wait_until_ready(15), net.last_error)
        net.inbox, net.app_ledger = inbox, ledger
        self.nets.append(net)
        return net

    def line(self):
        """A <-> B <-> C: A and C have no direct connection."""
        port = free_port()
        b = self.node("intersection_B", port)
        a = self.node("intersection_A", P2P_BOOTSTRAP=b.addresses[0])
        c = self.node("intersection_C", P2P_BOOTSTRAP=b.addresses[0])
        self.assertMeshed(b, 2)
        self.assertMeshed(a, 1)
        self.assertMeshed(c, 1)
        return a, b, c

    def assertMeshed(self, net, count):
        self.assertTrue(wait_until(lambda: len(net.peer_ids()) == count and all(
            size >= count for size in net.status().get("mesh", {"x": 0}).values())),
            f"{net.settings.node_id}: {net.status()}")

    @staticmethod
    def jam(net):
        net.observe(*JAM, {"busiest_lane": "lane_1"})
        net.broadcast({"type": "TRAFFIC_STATE_CHANGED", "state": "Gridlocked", "score": 91.0})

    @staticmethod
    def got(net, kind, sender):
        return [m for m in net.inbox.recent(200)
                if m["type"] == kind and m["sender"] == sender]


class MessagingTests(Cluster):
    def test_congestion_reaches_neighbors_and_is_relayed(self):
        a, b, c = self.line()
        self.assertEqual(len({a.peer_id, b.peer_id, c.peer_id}), 3)
        self.assertNotIn(c.peer_id, a.status()["connected_peer_ids"])
        c.observe({"vehicle_count": 0, "lanes": {}}, {"state": "Fluid", "score": 3.0})
        self.jam(a)
        for receiver in (b, c):
            self.assertTrue(wait_until(lambda: self.got(
                receiver, "CONGESTION_THRESHOLD_EXCEEDED", "intersection_A")))
        time.sleep(1)
        for receiver in (b, c):  # delivered exactly once
            self.assertEqual(len(self.got(
                receiver, "CONGESTION_THRESHOLD_EXCEEDED", "intersection_A")), 1)
        actions = {r["action"] for r in c.status()["recommendations"]}
        self.assertEqual(actions, {"AVOID_ROUTE_TOWARD"})
        # C's advice travels back to A through B.
        self.assertTrue(wait_until(lambda: self.got(
            a, "REROUTING_RECOMMENDATION", "intersection_C")))
        for net, expected in ((a, "MESSAGE_PUBLISHED"), (b, "PEER_CONNECTED"),
                              (c, "CONGESTION_NOTIFICATION_RECEIVED"),
                              (c, "REROUTING_RECOMMENDATION_GENERATED")):
            self.assertTrue(net.logger.events(expected), expected)

    def test_no_event_storm(self):
        a, b, c = self.line()
        for net in (a, b, c):
            self.jam(net)
        time.sleep(4)
        counts = [net.status()["messages_published"] for net in (a, b, c)]
        events = [len([e for e in net.logger.events("MESSAGE_PUBLISHED")
                       if e["metadata"]["event_type"] != "NODE_STATUS"]) for net in (a, b, c)]
        # state + congestion + at most one recommendation per other congested node
        self.assertTrue(all(count <= 4 for count in events), (events, counts))

    def test_invalid_expired_and_duplicate_messages_are_rejected_over_the_network(self):
        b = self.node("intersection_B")
        settings = self.node_settings(b)

        def publications(key, peer_id):
            def make(sequence, age=0.0):
                now = time.time() - age
                draft = {"event_type": "CONGESTION_THRESHOLD_EXCEEDED", "timestamp": now,
                         "expires_at": now + 60, "details": {"threshold": 80.0},
                         "traffic_state": "Gridlocked", "congestion_percent": 95.0, "lanes": {},
                         "recommended_action": "REROUTE"}
                return schema.build_message(
                    draft, network_id=self.network_id, peer_id=peer_id, node_id="rogue",
                    intersection_id="rogue", sequence=sequence, private_key=key.private_key)
            topic = b.settings.wire_topic("congestion")
            good = make(1)
            return [(topic, schema.encode(good)),
                    (topic, schema.encode(good)),                          # duplicate
                    (topic, schema.encode(make(2, age=600))),              # expired
                    (topic, b'{"nonsense": true}'),                        # malformed
                    (topic, schema.encode({**make(3), "congestion_percent": 1.0})),
                    (topic, b"x" * 20000),                                 # oversized
                    (topic, schema.encode(make(4)))]                       # still served

        send_raw(settings, b.addresses[0], publications)
        self.assertTrue(wait_until(lambda: len(self.got(
            b, "CONGESTION_THRESHOLD_EXCEEDED", "rogue")) == 2), b.logger.events())
        reasons = {e["metadata"]["reason"] for e in b.logger.events("MESSAGE_REJECTED")}
        self.assertEqual(reasons, {"duplicate", "expired", "invalid_schema", "bad_signature",
                                   "too_large"})
        self.assertEqual(b.state, "running")

    def node_settings(self, net):
        from dataclasses import replace
        return replace(net.settings, port=0, host="127.0.0.1")

    def test_malformed_stream_negotiation_does_not_stop_the_node(self):
        from libp2p.utils import encode_delim
        for trusted in (False, True):
            env = {"P2P_TRUSTED_PEERS": "12D3KooWCu3Hs74fFx9LunRg9ngSNtdwKhUviZHKiV3i51m6AJ9m"} \
                if trusted else {}
            a = self.node(f"victim_{trusted}", **env)
            for _ in range(3):
                self.assertTrue(hostile_peer(
                    self.node_settings(a), a.addresses[0],
                    negotiation=encode_delim(b"/multistream/1.0.0") + encode_delim(b"\xff\xfe\xfd")))
            time.sleep(0.5)
            self.assertEqual((a.state, a.last_error), ("running", None))

    def test_departed_peers_do_not_crowd_out_real_neighbors(self):
        for trusted in (True, False):
            name = f"hub_{trusted}"
            b_env = {"P2P_COOLDOWN": 0, "P2P_STATUS_INTERVAL": 1}
            hub = self.node(name, P2P_TRUSTED_PEERS="12D3KooWCu3Hs74fFx9LunRg9ngSNtdwKhUviZHKiV3i51m6AJ9m",
                            **b_env) if trusted else self.node(name, **b_env)
            topics = [hub.settings.wire_topic(k) for k in hub.settings.topics]
            for _ in range(12):
                hostile_peer(self.node_settings(hub), hub.addresses[0],
                             rpcs=[grafting_rpc(topics)], hold=0.05)
            self.assertTrue(wait_until(lambda: not any(
                hub.pubsub.router.mesh.get(t) for t in topics), 15), hub.status())
        # a legitimate neighbor can still join the mesh and receive messages
        a = self.node("hub_legit", P2P_COOLDOWN=0)
        b = self.node("neighbor_legit", P2P_BOOTSTRAP=a.addresses[0], P2P_COOLDOWN=0)
        self.assertMeshed(a, 1)
        self.jam(a)
        self.assertTrue(wait_until(lambda: self.got(b, "CONGESTION_THRESHOLD_EXCEEDED",
                                                    "hub_legit")), b.logger.events()[:5])

    def test_peer_exchange_from_a_peer_does_not_make_the_node_dial(self):
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        probe.listen(16)
        probe.settimeout(0.2)
        a = self.node("victim_px")
        hostile_peer(self.node_settings(a), a.addresses[0], hold=0.5, rpcs=[
            peer_exchange_rpc(a.settings.wire_topic("events"), 5, probe.getsockname()[1])])
        hits = 0
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            try:
                probe.accept()[0].close()
                hits += 1
            except OSError:
                pass
        probe.close()
        self.assertEqual(hits, 0)

    def test_queued_congestion_event_still_notifies_after_connecting(self):
        a = self.node("intersection_A", P2P_COOLDOWN=15)
        a.observe(*JAM, {"busiest_lane": "lane_1"})
        a.broadcast({"type": "TRAFFIC_STATE_CHANGED", "state": "Gridlocked", "score": 91.0})
        time.sleep(0.5)
        b = self.node("intersection_B", P2P_BOOTSTRAP=a.addresses[0], P2P_COOLDOWN=15)
        b.observe({"lanes": {}, "vehicle_count": 1}, {"state": "Fluid", "score": 5.0,
                                                     "context": {}})
        self.assertTrue(wait_until(lambda: b.logger.events("CONGESTION_NOTIFICATION_RECEIVED")),
                        b.logger.events())

    def test_untrusted_peer_is_refused(self):
        a = self.node("intersection_A")
        b = self.node("intersection_B", P2P_TRUSTED_PEERS=a.peer_id)
        intruder = self.node("intruder", P2P_BOOTSTRAP=b.addresses[0])
        self.jam(intruder)
        self.assertTrue(wait_until(lambda: [
            e for e in b.logger.events("MESSAGE_REJECTED")
            if e["metadata"]["reason"] == "untrusted_connection"]))
        time.sleep(1)
        self.assertEqual(b.inbox.recent(10), [])
        self.assertEqual(b.status()["connected_peer_ids"], [])

    def test_different_network_ids_do_not_hear_each_other(self):
        a = self.node("intersection_A")
        other = self.node("other_region", P2P_NETWORK_ID="somewhere-else",
                          P2P_BOOTSTRAP=a.addresses[0])
        self.assertTrue(wait_until(lambda: other.peer_ids()))
        self.jam(other)
        time.sleep(2.5)
        self.assertEqual(a.inbox.recent(10), [])


class ResilienceTests(Cluster):
    def test_partition_heals_without_restart(self):
        port = free_port()
        b = self.node("intersection_B", port)
        link = CuttableLink(port)
        self.addCleanup(link.close)
        blocked = only_via(link)
        blocked.start()
        self.addCleanup(blocked.stop)
        via_link = b.addresses[0].replace(f"/tcp/{port}/", f"/tcp/{link.port}/")
        a = self.node("intersection_A", P2P_BOOTSTRAP=via_link)
        self.assertMeshed(a, 1)
        link.cut()
        self.assertTrue(wait_until(lambda: not a.peer_ids() and not b.peer_ids()))
        self.jam(a)                         # produced while partitioned
        time.sleep(3)
        self.assertEqual(a.state, "running")
        self.assertEqual(b.inbox.recent(10), [])
        link.restore()
        self.assertTrue(wait_until(lambda: self.got(
            b, "CONGESTION_THRESHOLD_EXCEEDED", "intersection_A")), a.status())
        for expected in ("PEER_DISCONNECTED", "NETWORK_ERROR", "PEER_CONNECTED"):
            self.assertTrue(a.logger.events(expected), expected)

    def test_silent_link_failure_is_detected_by_both_ends(self):
        port = free_port()
        b = self.node("intersection_B", port, P2P_PING_TIMEOUT=1)  # only inbound for B
        link = CuttableLink(port)
        self.addCleanup(link.close)
        blocked = only_via(link)
        blocked.start()
        self.addCleanup(blocked.stop)
        via_link = b.addresses[0].replace(f"/tcp/{port}/", f"/tcp/{link.port}/")
        a = self.node("intersection_A", P2P_BOOTSTRAP=via_link, P2P_PING_TIMEOUT=1)
        self.assertMeshed(a, 1)
        self.assertMeshed(b, 1)
        link.freeze()
        self.assertTrue(wait_until(lambda: not a.peer_ids() and not b.peer_ids(), 30),
                        (a.status(), b.status()))
        link.restore()
        self.assertMeshed(a, 1)
        self.assertMeshed(b, 1)

    def test_restarted_node_rejoins_with_the_same_identity(self):
        a, b, c = self.line()
        port, identity = b.settings.port, b.peer_id
        b.close()
        self.nets.remove(b)
        self.assertTrue(wait_until(lambda: not a.peer_ids() and not c.peer_ids()))
        again = self.node("intersection_B", port)
        self.assertEqual(again.peer_id, identity)
        self.assertMeshed(again, 2)
        self.assertMeshed(a, 1)
        self.jam(a)
        self.assertTrue(wait_until(lambda: self.got(
            c, "CONGESTION_THRESHOLD_EXCEEDED", "intersection_A")))

    def test_isolated_node_keeps_working_and_calls_never_block(self):
        dead = f"/ip4/127.0.0.1/tcp/{free_port()}/p2p/{self.node('x').peer_id}"
        self.nets.pop().close()
        a = self.node("intersection_A", P2P_BOOTSTRAP=f"{dead},not-an-address")
        broadcaster = Broadcaster(a, a.inbox, a.app_ledger)
        started = time.monotonic()
        for _ in range(300):
            a.observe(*JAM)
            broadcaster.broadcast({"type": "TRAFFIC_STATE_CHANGED", "state": "Gridlocked",
                                   "score": 91.0})
        self.assertLess((time.monotonic() - started) / 300, 0.05)
        self.assertEqual(a.state, "running")
        self.assertLessEqual(a.status()["queued"], a.settings.queue_size)

    def test_busy_port_is_retried_until_free(self):
        blocker = socket.socket()
        blocker.bind(("127.0.0.1", 0))
        blocker.listen()
        port = blocker.getsockname()[1]
        values = {"P2P_IDENTITY_FILE": str(self.dir / "p.key"),
                  "P2P_DATABASE": str(self.dir / "p.db"), "P2P_MDNS": "0",
                  "P2P_BACKOFF_BASE": "0.3", "P2P_BACKOFF_MAX": "0.5",
                  "P2P_LOG_LEVEL": "CRITICAL"}
        net = create_network(TrafficNode("p"), None, "p", "127.0.0.1", port, [], 80, values)
        self.nets.append(net)
        net.start()
        self.assertTrue(wait_until(lambda: net.state == "retrying", 10), net.status())
        self.assertEqual(net.broadcast({"type": "TRAFFIC_STATE_CHANGED", "state": "Fluid"}), [])
        blocker.close()
        self.assertTrue(net.wait_until_ready(15), net.last_error)

    def test_damaged_identity_disables_only_networking(self):
        (self.dir / "bad.key").write_bytes(b"junk")
        net = create_network(TrafficNode("bad"), None, "bad", "127.0.0.1", free_port(), [], 80,
                             {"P2P_IDENTITY_FILE": str(self.dir / "bad.key"),
                              "P2P_DATABASE": str(self.dir / "bad.db"),
                              "P2P_LOG_LEVEL": "CRITICAL"})
        net.start()
        self.assertEqual(net.state, "failed")
        net.observe(*JAM)
        self.assertEqual(net.broadcast({"type": "TRAFFIC_STATE_CHANGED", "state": "Fluid"}), [])
        self.assertEqual(net.peer_ids(), [])
        net.close()


class DiscoveryTests(Cluster):
    def test_mdns_discovers_peers_without_configuration(self):
        env = {"P2P_MDNS": "1"}
        nets = []
        for name in ("intersection_A", "intersection_B", "intersection_C"):
            values = dict(env)
            nets.append(self.node(name, **values))
        # 127.0.0.1 is what these nodes listen on and therefore announce.
        found = wait_until(lambda: all(len(n.peer_ids()) == 2 for n in nets), 25)
        if not found and not any(n.peer_ids() for n in nets):
            self.skipTest("multicast DNS is not available on this machine")
        self.assertTrue(found, [n.status() for n in nets])


class SelectionTests(unittest.TestCase):
    def test_tcp_transport_is_still_selectable(self):
        if not AVAILABLE:
            self.skipTest("libp2p is not installed")
        net = create_network(TrafficNode("a"), None, "a", "127.0.0.1", 0, [], 80,
                             {"P2P_TRANSPORT": "tcp"})
        self.assertIsInstance(net, P2PNetwork)

    def test_busy_tcp_port_does_not_stop_the_application(self):
        if not AVAILABLE:
            self.skipTest("libp2p is not installed")
        with socket.socket() as busy:
            busy.bind(("127.0.0.1", 0))
            busy.listen(1)
            net = create_network(TrafficNode("a"), None, "a", "127.0.0.1",
                                 busy.getsockname()[1], [], 80, {"P2P_TRANSPORT": "tcp"})
            net.start()      # must not raise
            net.stop() if hasattr(net, "stop") else None

    def test_unknown_log_level_is_not_fatal(self):
        if not AVAILABLE:
            self.skipTest("libp2p is not installed")
        with tempfile.TemporaryDirectory() as folder:
            net = create_network(TrafficNode("a"), None, "a", "127.0.0.1", 0, [], 80, {
                "P2P_LOG_LEVEL": "verbose", "P2P_LIBRARY_LOG_LEVEL": "loud",
                "P2P_IDENTITY_FILE": f"{folder}/k", "P2P_DATABASE": f"{folder}/d"})
            self.assertNotIsInstance(net, DisabledNetwork)

    def test_networking_can_be_switched_off(self):
        if not AVAILABLE:
            self.skipTest("libp2p is not installed")
        net = create_network(TrafficNode("a"), None, "a", "127.0.0.1", 0, [], 80,
                             {"P2P_TRANSPORT": "off"})
        self.assertIsInstance(net, DisabledNetwork)


if __name__ == "__main__":
    unittest.main()
