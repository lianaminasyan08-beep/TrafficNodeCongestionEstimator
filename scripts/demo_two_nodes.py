"""Two-node proof: two independent processes exchange a congestion event over real libp2p.

    python scripts/demo_two_nodes.py            # about 20 seconds, no camera or model needed
    python scripts/demo_two_nodes.py --keep DIR # keep keys, SQLite files, ledgers and logs

Each node is a separate OS process running the real application pipeline
(main.py: congestion classifier, knowledge engineering, signal controller,
ledger). Node 001 has traffic pushed into its lanes by the script; the script
never carries a message between the nodes. Node 002 learns the address of
node 001 and nothing else, so every message travels through libp2p GossipSub.

Exit code 0 means every step of the proof held.
"""
import argparse
import json
import shutil
import sqlite3
import sys
import tempfile
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.simulate_p2p import Node  # noqa: E402
from tests.p2p_harness import wait_until  # noqa: E402

ONE, TWO = "intersection_001", "intersection_002"
steps = []


def step(title, passed, evidence=""):
    steps.append(bool(passed))
    print(f"  [{'PASS' if passed else 'FAIL'}] {title}" + (f"\n         {evidence}" if evidence else ""),
          flush=True)


def heading(text):
    print(f"\n== {text}", flush=True)


def ledger_records(node, prefix="P2P_"):
    path = node.folder / f"{node.name}.jsonl"
    records = []
    for line in path.read_text(encoding="utf-8").splitlines() if path.exists() else []:
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if str(record.get("type", record.get("event_type", ""))).startswith(prefix):
            records.append(record)
    return records


def database_rows(node, event_type):
    connection = sqlite3.connect(node.folder / f"{node.name}.sqlite3", timeout=5)
    try:
        return [json.loads(row[0]) for row in connection.execute(
            "SELECT metadata FROM p2p_events WHERE event_type = ?", (event_type,))]
    finally:
        connection.close()


def run(folder):
    network_id = "demo-" + uuid.uuid4().hex[:8]
    one = Node(ONE, folder, network_id)
    two = Node(TWO, folder, network_id)
    try:
        heading("1. Start two independent processes")
        one.start(mdns=False)
        step("Node 001 started as its own process", one.process.pid > 0,
             f"pid {one.process.pid}, Peer ID {one.peer_id}")
        print(f"         listening on {one.address}")
        two.start(mdns=False, bootstrap=one.address)
        step("Node 002 started as its own process with a different Peer ID",
             two.process.pid != one.process.pid and two.peer_id != one.peer_id,
             f"pid {two.process.pid}, Peer ID {two.peer_id}")

        heading("2. Connect over libp2p (Noise-encrypted, authenticated by Peer ID)")
        connected = wait_until(
            lambda: one.peer_id in two.status()["network"]["connected_peer_ids"]
            and two.peer_id in one.status()["network"]["connected_peer_ids"], 40)
        step("Each node lists the other's Peer ID as a connected peer", connected,
             f"001 sees {one.status()['network']['connected_peer_ids']}\n"
             f"         002 sees {two.status()['network']['connected_peer_ids']}")

        heading("3. Subscribe to the same topic")
        topic = one.status()["network"]["subscribed_topics"]
        same = topic == two.status()["network"]["subscribed_topics"]
        wanted = f"{network_id}/traffic/congestion"
        step("Both nodes are subscribed to the same set of topics, including traffic/congestion",
             same and wanted in topic, f"{wanted}")
        meshed = wait_until(
            lambda: all(n.status()["network"].get("mesh", {}).get("congestion", 0) >= 1
                        for n in (one, two)), 40)
        step("Both nodes see each other in the GossipSub mesh for that topic", meshed)

        heading("4. Node 001 becomes congested and publishes")
        one.command("traffic jam")
        sent = wait_until(
            lambda: any("[P2P PUBLISHED] CONGESTION_THRESHOLD_EXCEEDED" in line
                        for line in one.console), 40)
        published = next((line for line in one.console
                          if "[P2P PUBLISHED] CONGESTION_THRESHOLD_EXCEEDED" in line), "")
        step("Node 001 published CONGESTION_THRESHOLD_EXCEEDED (score at or above 80%)", sent,
             published)

        heading("5. Node 002 receives and displays it")
        got = wait_until(
            lambda: any("[P2P RECEIVED] CONGESTION_THRESHOLD_EXCEEDED" in line
                        and ONE in line for line in two.console), 40)
        shown = next((line for line in two.console
                      if "[P2P RECEIVED] CONGESTION_THRESHOLD_EXCEEDED" in line), "")
        step("Node 002 printed the received event", got, shown)
        changed = wait_until(
            lambda: any("[P2P RECEIVED] TRAFFIC_STATE_CHANGED" in line and ONE in line
                        and "Gridlocked" in line for line in two.console), 40)
        step("Node 002 also received TRAFFIC_STATE_CHANGED to Gridlocked on the same topic",
             changed, next((line for line in two.console
                            if "[P2P RECEIVED] TRAFFIC_STATE_CHANGED" in line
                            and "Gridlocked" in line), ""))
        status = two.status()
        neighbor = status["network"]["neighbors"].get(ONE, {})
        step("Node 002 holds node 001's state as advisory neighbor information",
             neighbor.get("traffic_state") == "Gridlocked",
             f"{neighbor.get('node_id')}: {neighbor.get('traffic_state')} "
             f"{neighbor.get('congestion_percent')}%")
        signal = status["signal"]
        step("Node 002's own traffic state is still decided locally, not by the message",
             status["traffic_state"] != "Gridlocked",
             f"local state {status['traffic_state']} {status['score']}%, local signal {signal}")

        heading("6. Both nodes recorded it locally")
        sender_db = database_rows(one, "MESSAGE_PUBLISHED")
        receiver_db = database_rows(two, "MESSAGE_RECEIVED")
        sent_ids = {row["message_id"] for row in sender_db
                    if row.get("event_type") == "CONGESTION_THRESHOLD_EXCEEDED"}
        got_ids = {row["message_id"] for row in receiver_db
                   if row.get("event_type") == "CONGESTION_THRESHOLD_EXCEEDED"}
        step("Node 001 SQLite: MESSAGE_PUBLISHED", bool(sent_ids), f"message_id {sorted(sent_ids)}")
        step("Node 002 SQLite: MESSAGE_RECEIVED with the same message_id",
             bool(sent_ids & got_ids), f"message_id {sorted(got_ids)}")
        step("Node 001 ledger has P2P_MESSAGE_PUBLISHED",
             any(r.get("type", r.get("event_type")) == "P2P_MESSAGE_PUBLISHED"
                 for r in ledger_records(one)))
        step("Node 002 ledger has P2P_MESSAGE_RECEIVED",
             any(r.get("type", r.get("event_type")) == "P2P_MESSAGE_RECEIVED"
                 for r in ledger_records(two)))
        record = next((row for row in receiver_db
                       if row.get("event_type") == "CONGESTION_THRESHOLD_EXCEEDED"), {})
        print(f"\n  received event as recorded by node 002:\n  {json.dumps(record, indent=2)}")
    finally:
        for node in (two, one):
            try:
                node.stop()
            except Exception:
                pass
    return all(steps) and len(steps) >= 10


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--keep", metavar="DIR", help="keep node files in this folder")
    arguments = parser.parse_args()
    folder = Path(arguments.keep or tempfile.mkdtemp(prefix="flowstate-demo-"))
    folder.mkdir(parents=True, exist_ok=True)
    try:
        ok = run(folder)
    finally:
        if not arguments.keep:
            shutil.rmtree(folder, ignore_errors=True)
    print("\nRESULT:", "PASS - the two nodes communicated over libp2p" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
