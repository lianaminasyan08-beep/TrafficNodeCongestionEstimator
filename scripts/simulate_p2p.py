"""Three-intersection simulation: separate OS processes talking over real libp2p.

    python scripts/simulate_p2p.py                 # synthetic traffic
    python scripts/simulate_p2p.py --real-video    # node A also runs YOLOv8 on the video
    python scripts/simulate_p2p.py --no-mdns       # networks without multicast

Exit code 0 means every check passed. Runtime data goes to a temporary folder.
"""
import argparse
import json
import os
import queue
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from dataclasses import replace
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from networking.p2p import schema  # noqa: E402
from networking.p2p.settings import from_env  # noqa: E402
from tests.p2p_harness import CuttableLink, free_port, send_raw, wait_until  # noqa: E402

A, B, C = "intersection_A", "intersection_B", "intersection_C"
results = []


def check(number, title, passed, evidence=""):
    results.append((number, title, bool(passed)))
    print(f"  [{'PASS' if passed else 'FAIL'}] {number:>2}. {title}"
          + (f"  ({evidence})" if evidence else ""), flush=True)


class Node:
    def __init__(self, name, folder, network_id, real_video=False):
        self.name, self.folder, self.network_id = name, folder, network_id
        self.real_video = real_video
        self.port = free_port()
        self.process = None
        self.console = []  # every non-protocol line the node printed

    def start(self, mdns, bootstrap=""):
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("P2P_", "TRAFFIC_"))}
        env.update({
            "TRAFFIC_NODE_ID": self.name, "TRAFFIC_DEMO_MODE": "auto" if self.real_video else "demo",
            "TRAFFIC_LEDGER": str(self.folder / f"{self.name}.jsonl"),
            "P2P_HOST": "127.0.0.1", "P2P_PORT": str(self.port), "P2P_PEERS": "",
            "P2P_TRANSPORT": "libp2p", "P2P_NETWORK_ID": self.network_id,
            "P2P_IDENTITY_FILE": str(self.folder / f"{self.name}.key"),
            "P2P_DATABASE": str(self.folder / f"{self.name}.sqlite3"),
            "P2P_MDNS": "1" if mdns else "0", "P2P_BOOTSTRAP": bootstrap,
            "P2P_COOLDOWN": "1", "P2P_STATUS_INTERVAL": "2", "P2P_BACKOFF_BASE": "0.5",
            "P2P_BACKOFF_MAX": "3", "P2P_PING_INTERVAL": "2", "PYTHONUNBUFFERED": "1",
        })
        self.log = open(self.folder / f"{self.name}.log", "a", encoding="utf-8")
        self.replies = queue.Queue()
        self.process = subprocess.Popen(
            [sys.executable, str(ROOT / "scripts" / "sim_node.py")], cwd=ROOT, env=env,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log, text=True)
        threading.Thread(target=self._read, args=(self.process, self.replies, self.console),
                         daemon=True).start()
        ready = self._next(90)
        if not ready.get("ready"):
            raise RuntimeError(f"{self.name} did not start: {ready}")
        self.peer_id, self.address = ready["peer_id"], ready["address"]
        return self

    @staticmethod
    def _read(process, replies, console):
        for line in process.stdout:
            if line.startswith("@@"):
                replies.put(json.loads(line[2:]))
            else:
                console.append(line.rstrip())

    def _next(self, timeout=30):
        try:
            return self.replies.get(timeout=timeout)
        except queue.Empty:
            raise RuntimeError(f"{self.name} did not answer; see {self.folder}/{self.name}.log")

    def command(self, text):
        self.process.stdin.write(text + "\n")
        self.process.stdin.flush()
        return self._next()

    def status(self):
        return self.command("status")

    def peers(self):
        return self.status()["peers"]

    def count(self, kind, sender):
        return sum(1 for m in self.status()["inbox"]
                   if m["type"] == kind and m["sender"] == sender)

    def events(self, event_type):
        connection = sqlite3.connect(self.folder / f"{self.name}.sqlite3", timeout=5)
        try:
            return [json.loads(row[0]) for row in connection.execute(
                "SELECT metadata FROM p2p_events WHERE event_type = ?", (event_type,))]
        finally:
            connection.close()

    def stop(self):
        if self.process and self.process.poll() is None:
            try:
                self.process.stdin.write("quit\n")
                self.process.stdin.flush()
                self.process.wait(20)
            except (OSError, subprocess.TimeoutExpired):
                self.process.kill()
                self.process.wait(5)
        self.process = None

    def kill(self):
        """Abrupt failure: no goodbye to the neighbors."""
        self.process.kill()
        self.process.wait(10)
        self.process = None


def meshed(node, count):
    def ready():
        network = node.status()["network"]
        return (len(network["connected_peer_ids"]) == count
                and all(size >= count for size in network.get("mesh", {"x": 0}).values()))
    return wait_until(ready, 40, 0.3)


def run(folder, use_mdns, real_video):
    network_id = f"sim-{uuid.uuid4().hex[:8]}"
    a = Node(A, folder, network_id, real_video)
    b, c = Node(B, folder, network_id), Node(C, folder, network_id)
    nodes = (a, b, c)
    link = None
    try:
        print("\nPhase 1: start three nodes and discover each other"
              + (" with mDNS" if use_mdns else " with bootstrap addresses"))
        b.start(use_mdns)
        a.start(use_mdns, "" if use_mdns else b.address)
        c.start(use_mdns, "" if use_mdns else f"{b.address},{a.address}")
        identities = {n.peer_id for n in nodes}
        check(1, "Three nodes initialise independently with unique Peer IDs",
              len(identities) == 3)
        connected = all(meshed(n, 2) for n in nodes)
        check(2, "Nodes discover and connect to their neighbors "
              + ("(mDNS, nothing configured)" if use_mdns else "(bootstrap)"), connected)
        if real_video:
            a.command("traffic video")
            before = a.status()["video_frames"]
            ran = wait_until(lambda: a.status()["video_frames"] >= before + 20, 120, 0.5)
            now = a.status()
            check(10, "YOLOv8 processes the project video while networking runs",
                  ran and now["mode"] == "YOLOv8n" and now["errors"] == 0,
                  f"{now['video_frames']} frames, {now['traffic_state']} {now['score']}")
            a.command("traffic clear")
        time.sleep(2)
        signal_before = c.status()["signal"]

        a.command("traffic jam")
        got = wait_until(lambda: all(
            n.count("TRAFFIC_STATE_CHANGED", A) >= 1 for n in (b, c)), 30, 0.3)
        check(3, "A message published by A reaches its subscribed neighbors", got)
        got = wait_until(lambda: b.count("CONGESTION_THRESHOLD_EXCEEDED", A) >= 1
                         and b.events("CONGESTION_NOTIFICATION_RECEIVED")
                         and b.events("REROUTING_RECOMMENDATION_GENERATED"), 30, 0.3)
        recommendation = (b.events("REROUTING_RECOMMENDATION_GENERATED") or [{}])[-1]
        check(4, "B receives A's congestion notification and produces a recommendation", got,
              recommendation.get("action", "none"))
        after = c.status()
        check(10, "A neighbor's report leaves C's own classification and signal unchanged",
              after["traffic_state"] == "Fluid" and after["signal"] == signal_before,
              f"C is {after['traffic_state']}, {after['signal']['phase']}")
        a.command("traffic clear")
        for node in nodes:
            node.stop()

        print("\nPhase 2: line topology A <-> B <-> C (A and C never connect directly)")
        b.start(False)
        link = CuttableLink(b.port)
        via_link = b.address.replace(f"/tcp/{b.port}/", f"/tcp/{link.port}/")
        a.start(False, via_link)
        c.start(False, b.address)
        if not (meshed(b, 2) and meshed(a, 1) and meshed(c, 1)):
            raise RuntimeError("line topology did not form")
        before = c.count("CONGESTION_THRESHOLD_EXCEEDED", A)
        time.sleep(1.5)
        a.command("traffic jam")
        got = wait_until(lambda: c.count("CONGESTION_THRESHOLD_EXCEEDED", A) > before, 30, 0.3)
        direct = a.peer_id in c.status()["network"]["connected_peer_ids"]
        check(5, "C receives A's update relayed through B by GossipSub", got and not direct,
              "no direct A-C connection" if not direct else "A and C connected directly")
        a.command("traffic clear")

        print("\nPhase 3: hostile and faulty messages sent to B")
        settings = replace(from_env("rogue", "127.0.0.1", 0, 80.0, {
            "P2P_NETWORK_ID": network_id}), port=0)

        def publications(key, peer_id):
            def make(sequence, age=0.0):
                now = time.time() - age
                return schema.build_message(
                    {"event_type": "CONGESTION_THRESHOLD_EXCEEDED", "timestamp": now,
                     "expires_at": now + 60, "details": {"threshold": 80.0},
                     "traffic_state": "Gridlocked", "congestion_percent": 99.0, "lanes": {},
                     "recommended_action": "REROUTE"},
                    network_id=network_id, peer_id=peer_id, node_id="rogue",
                    intersection_id="rogue", sequence=sequence, private_key=key.private_key)
            topic = settings.wire_topic("congestion")
            good = make(1)
            return [(topic, schema.encode(good)), (topic, schema.encode(good)),
                    (topic, schema.encode(make(2, age=600))),
                    (topic, b'{"signal": "ALL_GREEN"}'),
                    (topic, schema.encode({**make(3), "congestion_percent": 0.0}))]

        send_raw(settings, b.address, publications)
        wait_until(lambda: len(b.events("MESSAGE_REJECTED")) >= 4, 15, 0.3)
        reasons = {e["reason"] for e in b.events("MESSAGE_REJECTED")}
        check(6, "A duplicated message is processed only once",
              b.count("CONGESTION_THRESHOLD_EXCEEDED", "rogue") == 1 and "duplicate" in reasons)
        check(7, "Expired, malformed and tampered messages are rejected",
              {"expired", "invalid_schema", "bad_signature"} <= reasons
              and c.count("CONGESTION_THRESHOLD_EXCEEDED", "rogue") <= 1,
              ", ".join(sorted(reasons)))

        print("\nPhase 4: network partition, node crashes and recovery")
        meshed(b, 2)
        link.cut()
        isolated = wait_until(lambda: not a.peers(), 30, 0.3)
        b.kill()
        c.kill()
        start = a.status()
        recorded = (folder / f"{A}.jsonl").read_text(encoding="utf-8").count(
            '"event_type": "TRAFFIC_STATE_CHANGED"')
        time.sleep(3)
        a.command("traffic jam")
        jammed = wait_until(lambda: a.status()["traffic_state"] == "Gridlocked", 20, 0.2)
        a.command("traffic clear")
        cleared = wait_until(lambda: a.status()["traffic_state"] == "Fluid", 20, 0.2)
        end = a.status()
        recorded = (folder / f"{A}.jsonl").read_text(encoding="utf-8").count(
            '"event_type": "TRAFFIC_STATE_CHANGED"') - recorded
        check(9, "With no network, A keeps detecting, classifying and recording",
              isolated and jammed and cleared and end["frames"] > start["frames"] + 10
              and end["errors"] == 0 and recorded >= 2,
              f"{end['frames'] - start['frames']} frames and {recorded} state changes "
              "recorded while isolated")
        link.restore()
        b.start(False)
        c.start(False, b.address)
        rejoined = meshed(a, 1) and meshed(b, 2) and meshed(c, 1)
        same = {n.peer_id for n in nodes} == identities
        before = c.count("CONGESTION_THRESHOLD_EXCEEDED", A)
        time.sleep(1.5)
        a.command("traffic jam")
        delivered = wait_until(
            lambda: c.count("CONGESTION_THRESHOLD_EXCEEDED", A) > before, 30, 0.3)
        check(8, "Peers reconnect automatically and messages flow again",
              rejoined and same and delivered and a.events("PEER_DISCONNECTED"),
              "A was never restarted; B and C kept their identities")
        final = [n.status() for n in nodes]
        check(10, "Pipeline and dashboard routes stayed healthy on every node",
              all(s["errors"] == 0 and set(s["pages"].values()) == {200} for s in final),
              ", ".join(f"{s['node'][-1]}: {s['frames']} frames, {s['errors']} errors"
                        for s in final))
    finally:
        for node in nodes:
            node.stop()
        if link:
            link.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--real-video", action="store_true")
    parser.add_argument("--no-mdns", action="store_true")
    parser.add_argument("--keep", metavar="DIR", help="write logs and databases here")
    arguments = parser.parse_args()
    if arguments.keep:
        folder = Path(arguments.keep).resolve()
        folder.mkdir(parents=True, exist_ok=True)
        run(folder, not arguments.no_mdns, arguments.real_video)
    else:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temporary:
            run(Path(temporary), not arguments.no_mdns, arguments.real_video)
    covered = {number for number, _, _ in results}
    failed = [title for _, title, passed in results if not passed]
    ok = not failed and covered == set(range(1, 11))
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed; "
          f"{len(covered)}/10 scenarios covered")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
