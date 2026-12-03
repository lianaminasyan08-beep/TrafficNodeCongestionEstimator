# libp2p neighbor network

Each traffic node is a libp2p peer. Nodes on the same local network find each other, keep encrypted connections open and exchange small, signed traffic events over GossipSub. There is no server, broker or cloud service. Only aggregated metrics are sent, never video or images.

If networking fails or no neighbor is reachable, detection, classification, signal recommendation, the dashboard and the local ledger carry on as before.

## Contents

1. [Install](#install)
2. [Run](#run)
3. [Connect nodes](#connect-nodes)
4. [How it works](#how-it-works)
5. [Message format](#message-format)
6. [Security](#security)
7. [Fault tolerance](#fault-tolerance)
8. [Records and logs](#records-and-logs)
9. [Configuration](#configuration)
10. [Test and simulate](#test-and-simulate)
11. [Troubleshooting](#troubleshooting)
12. [Limitations](#limitations)

## Install

Requires Python 3.10 or newer. The networking layer uses [py-libp2p](https://github.com/libp2p/py-libp2p), pinned to **0.8.3**.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

`requirements.txt` also pins `miniupnpc==2.3.3` on Windows. It is a dependency of py-libp2p, and the pin keeps pip on a prebuilt package so no C++ compiler is needed.

## Run

Start the application as before:

```bash
python main.py
```

The console prints the node's address once the network is ready:

```text
[p2p] INFO P2P node ready. Bootstrap address: /ip4/192.168.1.20/tcp/5101/p2p/12D3KooW...
```

On first run the node creates two files, both ignored by Git:

| File | Contents |
|---|---|
| `data/p2p/<node id>.key` | Private Ed25519 key. The Peer ID is derived from it. Keep it secret and back it up. |
| `data/p2p/<node id>.sqlite3` | Network event records and replay protection. |

> **Local measurements need video frames.** The application processes frames while the dashboard's live feed is open. Until then a node still connects, receives and records messages, but reports its own state as `Unknown` and its advice as `NOTIFY_ONLY`. Open each node's dashboard when demonstrating.

## Connect nodes

Every node needs a unique `TRAFFIC_NODE_ID`. Nodes talk only to nodes with the same `P2P_NETWORK_ID`.

### Several computers on one LAN

mDNS discovery is on by default, so no addresses have to be configured.

**Computer 1 (Linux / macOS)**

```bash
TRAFFIC_NODE_ID=intersection_A python main.py
```

**Computer 2 (Windows PowerShell)**

```powershell
$env:TRAFFIC_NODE_ID="intersection_B"
python main.py
```

Allow inbound **TCP 5101** (`P2P_PORT`) and **UDP 5353** (mDNS) through each firewall.

### Several nodes on one computer

Give each node its own node ID, dashboard port, network port and ledger. Run each command in its own terminal from the project folder.

**Linux / macOS / WSL**

```bash
TRAFFIC_NODE_ID=intersection_A TRAFFIC_PORT=5001 P2P_PORT=5101 TRAFFIC_LEDGER=data/ledger_A.jsonl TRAFFIC_DEMO_MODE=demo python main.py
TRAFFIC_NODE_ID=intersection_B TRAFFIC_PORT=5002 P2P_PORT=5102 TRAFFIC_LEDGER=data/ledger_B.jsonl TRAFFIC_DEMO_MODE=demo python main.py
TRAFFIC_NODE_ID=intersection_C TRAFFIC_PORT=5003 P2P_PORT=5103 TRAFFIC_LEDGER=data/ledger_C.jsonl TRAFFIC_DEMO_MODE=demo python main.py
```

**Windows PowerShell** (terminal for node A; change the values for B and C)

```powershell
$env:TRAFFIC_NODE_ID="intersection_A"
$env:TRAFFIC_PORT="5001"
$env:P2P_PORT="5101"
$env:TRAFFIC_LEDGER="data\ledger_A.jsonl"
$env:TRAFFIC_DEMO_MODE="demo"
python main.py
```

Open `http://127.0.0.1:5001`, `:5002` and `:5003`. Click **Run test** on one dashboard: the others record the emergency report. `http://127.0.0.1:5002/api/peers` shows connections, received messages, neighbor states and recommendations.

The built-in demo traffic is light. To see congestion notifications and rerouting advice without suitable footage, use the [simulation](#test-and-simulate).

### Without multicast: bootstrap addresses

Many managed, campus and guest networks block mDNS. Print a node's address with the same settings you start it with:

```bash
TRAFFIC_NODE_ID=intersection_B P2P_PORT=5102 python -m networking.p2p
```

```text
Node ID:           intersection_B
Identity file:     .../data/p2p/intersection_B.key
Peer ID:           12D3KooW...
Bootstrap address: /ip4/192.168.1.21/tcp/5102/p2p/12D3KooW...
```

Give that line to the other nodes:

```bash
TRAFFIC_NODE_ID=intersection_A P2P_BOOTSTRAP=/ip4/192.168.1.21/tcp/5102/p2p/12D3KooW... python main.py
```

Separate several addresses with commas. One side of a pair is enough. Set `P2P_ADVERTISE_IP` if the printed IP belongs to the wrong network adapter, and `P2P_MDNS=0` to switch discovery off.

GossipSub relays messages, so in a chain A ↔ B ↔ C, node C receives A's updates through B.

### Older TCP transport

The project's original TCP transport is still available. It is **unencrypted and unauthenticated**.

```bash
P2P_TRANSPORT=tcp P2P_PEERS=intersection_B@127.0.0.1:5102 python main.py
```

`P2P_PEERS` is ignored by libp2p. `P2P_TRANSPORT=off` disables networking. If libp2p cannot load, networking is disabled with a warning; it never falls back to TCP on its own.

## How it works

```text
 traffic pipeline (unchanged)           background thread: libp2p node
 ---------------------------            ------------------------------------------
 lane metrics, classification,  queue   publisher -> sign -> GossipSub -> neighbors
 knowledge decision, events   -------->

 dashboard inbox, ledger,       <------ consumer <- validator <- GossipSub <- neighbors
 /api/peers                                  |
                                          advisor (advice only)
```

| Module in `networking/p2p/` | Responsibility |
|---|---|
| `peer_manager.py` | libp2p host, Noise encryption, dialing, pings |
| `discovery.py` | Finding peers: mDNS and bootstrap addresses |
| `monitor.py` | Connected-peer tracking, disconnect detection, reconnect with backoff |
| `pubsub_manager.py` | Moving messages: GossipSub topics |
| `publisher.py` | `TrafficEventPublisher`: existing traffic outputs to messages |
| `consumer.py` | `TrafficEventConsumer`: accepted neighbor messages |
| `advisor.py` | Advisory rerouting recommendations |
| `validator.py` | `MessageValidator`: admission checks |
| `schema.py` | Message format and signatures |
| `storage.py` | `NetworkLogger`, replay store, sequence numbers (SQLite) |
| `identity.py` | Persistent node identity |
| `service.py` | Runs the above in a thread behind the application's network interface |

The publisher copies states, scores and lane measurements from the existing pipeline. It does not detect vehicles or classify traffic.

### Topics

The name on the network is `<network ID>/<topic>`, for example `flowstate-local/traffic/congestion`.

| Topic | Event types | Sent when |
|---|---|---|
| `traffic/congestion` | `TRAFFIC_STATE_CHANGED`, `CONGESTION_THRESHOLD_EXCEEDED` | The classified state changes (such as Fluid → Impeded or Impeded → Gridlocked), or the score rises to `CONGESTION_BROADCAST_THRESHOLD` (80) or above |
| `traffic/intersection/events` | `VEHICLE_DENSITY_SURGE`, `EMERGENCY_VEHICLE_REPORTED` | Vehicle count jumps within 30 s (by at least 5 and to 1.5 times the low point), or the application raises an emergency report |
| `traffic/intersection/rerouting` | `REROUTING_RECOMMENDATION` | A neighbor reports a state change or threshold crossing that is severe |
| `traffic/network/status` | `NODE_STATUS` | A neighbor appears, then every 15 s |

Each kind of event has a cooldown (15 s) so a score hovering around a boundary cannot flood neighbors. A state or threshold change held back by the cooldown is sent afterwards if it is still true.

### What a node does with a neighbor's report

Reports from `P2P_NEIGHBORS` (all intersections if empty) are compared with local measurements. A report is severe when it says `Gridlocked` or reaches the threshold.

| Local situation | Recommendation |
|---|---|
| No recent local measurement | `NOTIFY_ONLY` |
| Gridlocked or at the threshold | `HOLD_DIVERSION_LOCAL_CONGESTED` |
| Impeded | `DIVERT_WITH_CAUTION` |
| Fluid | `AVOID_ROUTE_TOWARD` |

Set `P2P_APPROACH_MAP=intersection_B=lane_2` to name the local lane that leads to a neighbor in the advice.

A recommendation is **information only**. The networking code has no path to the signal controller, and a remote message cannot change a signal. A later non-severe report, or expiry, clears the advice. Received recommendations are recorded but never answered or re-published, which prevents event loops. Recommendations appear in `/api/peers` under `p2p.recommendations` and in the local records.

## Message format

Messages are JSON. This is a complete example:

```json
{
  "message_id": "c162625085e24dc7b845e6ef9e6d4e95",
  "protocol_version": "1.0",
  "network_id": "flowstate-local",
  "sender_peer_id": "12D3KooWHpVjvpPSUwVbq3UewiUhRzFunP13WpM1pcNwdRjGLGNC",
  "node_id": "intersection_A",
  "intersection_id": "intersection_A",
  "sequence": 1796112000001,
  "event_type": "CONGESTION_THRESHOLD_EXCEEDED",
  "timestamp": 1796112000.0,
  "timestamp_iso": "2026-12-01T08:00:00.000+00:00",
  "expires_at": 1796112060.0,
  "traffic_state": "Gridlocked",
  "congestion_percent": 91.0,
  "recommended_action": "REROUTE",
  "lanes": {
    "lane_1": {"vehicle_count": 12, "occupancy": 96.0, "score": 93.5}
  },
  "details": {"threshold": 80.0},
  "signature": "8cyhlvePGRV+OMM072Z/fVB5b7/USN7oKQaXMLL1diN8L6PvaXhOgOOKkCOfb/ojk+vwlhyZtNkJjBeMvoRJDw=="
}
```

`node_id` is the edge node; `sender_peer_id` is its cryptographic identity. `timestamp` is Unix seconds and `timestamp_iso` is the same instant as an ISO-8601 string with a UTC offset; a message whose two times differ by more than a second is rejected. `recommended_action` is `NONE`, `MONITOR` or `REROUTE`, derived from the state and score the existing pipeline produced (`Gridlocked` or a score at or above the threshold gives `REROUTE`, `Impeded` gives `MONITOR`). It is advice to the neighbor's people and software; it is not a command, receivers cannot turn it into a signal change, and any other value is rejected. The signature is Ed25519 over `flowstate-traffic-message-v1:` followed by the other fields as JSON with sorted keys and no spaces.

The schema is closed: missing, unknown or out-of-range fields cause rejection. `details` depends on the event type:

| Event type | `details` fields |
|---|---|
| `TRAFFIC_STATE_CHANGED` | `previous_state` |
| `CONGESTION_THRESHOLD_EXCEEDED` | `threshold` |
| `VEHICLE_DENSITY_SURGE` | `vehicle_count`, `baseline_vehicle_count` |
| `EMERGENCY_VEHICLE_REPORTED` | `lane_id`, `source`, `active_seconds` |
| `REROUTING_RECOMMENDATION` | `affected_intersection_id`, `source_message_id`, `action`, `reason` |
| `NODE_STATUS` | `vehicle_count` |

## Security

| Protection | How |
|---|---|
| Encrypted connections | libp2p Noise only; the plaintext option is not offered |
| Peer authentication | Noise handshake proves ownership of the Peer ID's key |
| Signed messages | GossipSub strict signing, plus an application signature over the message |
| Trusted-peer allowlist | `P2P_TRUSTED_PEERS`: other peers are disconnected and their messages refused, including relayed ones |
| Replay protection | Message ID and (sender, sequence) are stored until expiry and survive restarts |
| Freshness | Expired, over-long (more than 300 s) and future-dated messages are refused |
| Abuse limits | 8 KiB per message, token-bucket rate limit per originating peer and overall, bounded queues and tables. Malformed connection setup from a peer is contained to that connection. Peers outside the allowlist are not read from, and peer-exchange addresses offered by peers are ignored, so a peer cannot make the node dial addresses it chose |
| Command safety | No control message exists in the schema, and neighbor data never reaches the signal controller |

**The allowlist is empty by default, so any device on the LAN that uses your network ID can publish.** The network ID separates groups; it is not a password. For anything beyond a demonstration, collect each node's Peer ID with `python -m networking.p2p` and set the list on every node:

```bash
P2P_TRUSTED_PEERS=<peer id of B>,<peer id of C>
```

List every node whose messages should be accepted or relayed through.

A message is checked in this order: size, allowlist, rate, schema, network ID, topic, sender identity, signature, lifetime, then replay. Only an accepted message is delivered and forwarded. Rejections are logged with one of these reasons: `too_large`, `untrusted_peer`, `rate_limited`, `invalid_schema`, `wrong_network`, `wrong_topic`, `sender_mismatch`, `bad_signature`, `invalid_lifetime`, `expired`, `timestamp_in_future`, `duplicate`, `replay`, `replay_store_full`, `replay_store_error`, `multiple_topics`, `untrusted_connection`, `malformed_pubsub_message`, `pubsub_stream_error`. GossipSub itself silently drops exact retransmissions and messages with a bad libp2p signature before these checks.

## Fault tolerance

- Networking runs in its own thread. The application never waits for it.
- A lost connection is detected when it closes, or after two failed pings if the link goes silent.
- Reconnection backs off exponentially from 1 s to 30 s, with jitter. Bootstrap peers are retried indefinitely; discovered peers are forgotten after an hour offline.
- If the network session fails (for example, the port is busy), it restarts with the same backoff.
- Outgoing messages wait for a neighbor in a queue of 100; the oldest are dropped when it is full, and expired ones are discarded.
- After a partition heals, nodes exchange status messages again without a restart.
- Peers that disconnect or never finish joining are removed from the GossipSub mesh within seconds, so they cannot crowd out real neighbors.
- A peer with several known addresses (a bootstrap address plus what mDNS reports) is tried on each in turn.
- Settings with unusable values (for example `P2P_QUEUE_SIZE=0`) disable networking at startup with a message naming the setting. An unrecognized log level falls back to the default. With `P2P_TRANSPORT=tcp`, a busy port is logged and the application continues.
- A damaged identity file disables networking and is never overwritten. Restore it, or delete it to accept a new Peer ID.

## Records and logs

The application's JSON Lines ledger is unchanged in format. Network events are added to it with a `P2P_` prefix, so the dashboard's event history shows them. All network events are also stored in the node's SQLite database, table `p2p_events`:

| Column | Meaning |
|---|---|
| `event_id` | Unique ID |
| `timestamp` | Unix seconds |
| `event_type` | `PEER_CONNECTED`, `PEER_DISCONNECTED`, `MESSAGE_PUBLISHED`, `MESSAGE_RECEIVED`, `MESSAGE_REJECTED`, `CONGESTION_NOTIFICATION_RECEIVED`, `REROUTING_RECOMMENDATION_GENERATED`, `NETWORK_ERROR` |
| `peer_id` | Related Peer ID |
| `metadata` | JSON details |

To keep the ledger readable, periodic status messages and failed dial attempts go to SQLite only. Repeated rejections from one peer are summarized, rejection records are capped at 60 per minute across all peers, and ledger entries from the network layer are limited to a burst of 100 and then 1 per second (entries held back are counted in the next one and remain in SQLite). The table keeps roughly the latest 50,000 rows.

Show the latest 20 records:

```bash
python -c "import sqlite3; [print(*row) for row in sqlite3.connect('data/p2p/intersection_A.sqlite3').execute('SELECT timestamp, event_type, peer_id, metadata FROM p2p_events ORDER BY rowid DESC LIMIT 20')]"
```

Console verbosity: `P2P_LOG_LEVEL` (default `INFO`). py-libp2p's own messages are hidden because it reports ordinary events, such as an offline neighbor, as errors; set `P2P_LIBRARY_LOG_LEVEL=ERROR` to see them.

## Configuration

All settings are environment variables. The application does not load `.env` files by itself; `.env.example` is a reference.

| Variable | Default | Meaning |
|---|---|---|
| `P2P_TRANSPORT` | `libp2p` | `libp2p`, `tcp` or `off` |
| `TRAFFIC_NODE_ID` | `intersection_001` | Edge-node ID; unique per node, up to 64 characters |
| `P2P_INTERSECTION_ID` | node ID | Intersection this node reports on |
| `P2P_HOST` | `0.0.0.0` | Listen address (IPv4) |
| `P2P_PORT` | `5101` | Listen port |
| `P2P_ADVERTISE_IP` | auto | Address announced to others |
| `P2P_NETWORK_ID` | `flowstate-local` | Group name: letters, digits, `.`, `_`, `-` |
| `P2P_MDNS` | `1` | mDNS discovery |
| `P2P_BOOTSTRAP` | empty | Comma-separated multiaddresses |
| `P2P_TRUSTED_PEERS` | empty (all) | Comma-separated Peer IDs |
| `P2P_NEIGHBORS` | empty (all) | Intersection IDs to act on |
| `P2P_APPROACH_MAP` | empty | `intersection=lane` pairs |
| `P2P_IDENTITY_FILE` | `data/p2p/<node>.key` | Identity file |
| `P2P_DATABASE` | `data/p2p/<node>.sqlite3` | Network database |
| `P2P_TOPIC_CONGESTION`, `_EVENTS`, `_REROUTING`, `_STATUS` | see [Topics](#topics) | Topic names; must match on all nodes |
| `CONGESTION_BROADCAST_THRESHOLD` | `80` | Severe-congestion threshold |
| `P2P_MESSAGE_TTL` | `60` | Seconds a sent message stays valid |
| `P2P_MAX_TTL` | `300` | Longest accepted lifetime |
| `P2P_CLOCK_SKEW` | `30` | Tolerated future timestamp, seconds |
| `P2P_MAX_MESSAGE_BYTES` | `8192` | Size limit |
| `P2P_RATE_PER_SECOND` / `P2P_RATE_BURST` | `5` / `20` | Per-peer rate limit |
| `P2P_COOLDOWN` | `15` | Seconds between repeats of an event |
| `P2P_STATUS_INTERVAL` | `15` | Seconds between status messages |
| `P2P_STALE_AFTER` | `30` | Age after which local measurements count as unknown |
| `P2P_DENSITY_DELTA` / `P2P_DENSITY_RATIO` | `5` / `1.5` | Density-surge rule |
| `P2P_QUEUE_SIZE` | `100` | Outgoing queue length |
| `P2P_BACKOFF_BASE` / `P2P_BACKOFF_MAX` | `1` / `30` | Reconnect delays, seconds |
| `P2P_PING_INTERVAL` / `P2P_PING_TIMEOUT` | `10` / `5` | Health checks, seconds |
| `P2P_MAX_PEERS` | `32` | Discovered-peer and connection sizing |
| `P2P_LOG_LEVEL` | `INFO` | Console log level |
| `P2P_LIBRARY_LOG_LEVEL` | `CRITICAL` | py-libp2p log level |

## Test and simulate

```bash
python -m unittest discover -s tests -v
python scripts/simulate_p2p.py
python scripts/demo_two_nodes.py
```

The tests start real libp2p nodes on the local machine; no network access is needed. The mDNS test needs multicast.

The simulation starts three copies of the application as separate processes, drives their pipeline with generated vehicle detections and checks these scenarios:

1. Three nodes initialize independently.
2. They discover and connect to each other.
3. A message published by A reaches its subscribed neighbors.
4. B receives A's congestion notification and produces a recommendation.
5. C receives A's update relayed through B, with no direct A–C connection.
6. Duplicated messages are ignored.
7. Expired, malformed and tampered messages are rejected.
8. Disconnected peers reconnect.
9. A keeps working while the network is unavailable.
10. The existing monitoring pipeline and dashboard routes stay healthy.

It ends with the number of checks passed and exits with code 0 only if all pass.

### Two-node proof

`python scripts/demo_two_nodes.py` starts exactly two independent application processes and prints the evidence step by step: node 001's Peer ID, node 002's different Peer ID, the libp2p connection (node 002 is given node 001's address and nothing else), the shared `traffic/congestion` subscription, node 001 publishing `CONGESTION_THRESHOLD_EXCEEDED` when its congestion passes 80%, node 002 printing the received event, and both nodes' SQLite and ledger records. The script never carries a message between the nodes; it only pushes generated vehicle detections into node 001. It exits with code 0 only if every step holds.

Running the real application, each node prints one line per event it sends or receives:

```
[P2P PUBLISHED] CONGESTION_THRESHOLD_EXCEEDED on flowstate-local/traffic/congestion: Gridlocked 100.0% recommended_action=REROUTE at 2026-12-03T06:29:26.868+00:00
[P2P RECEIVED] CONGESTION_THRESHOLD_EXCEEDED from intersection_001 (peer 12D3KooWFgDN3xZz...): Gridlocked 100.0% recommended_action=REROUTE at 2026-12-03T06:29:26.868+00:00
```

| Option | Effect |
|---|---|
| `--no-mdns` | Use bootstrap addresses, for networks without multicast |
| `--real-video` | Node A also runs YOLOv8n on the project video (needs the model and video files) |
| `--keep DIR` | Keep logs, ledgers and databases in `DIR` |

## Troubleshooting

| Symptom | Check |
|---|---|
| No peers connect | Same `P2P_NETWORK_ID`? Firewall open? Different `TRAFFIC_NODE_ID` and, on one computer, different `P2P_PORT`? Try `P2P_BOOTSTRAP`. |
| Wrong IP in the address | Set `P2P_ADVERTISE_IP` |
| `P2P networking is disabled` | Run `pip install -r requirements.txt`; read the reason on the same line or in `/api/peers` |
| Messages rejected as `expired` or `timestamp_in_future` | Synchronize the computers' clocks |
| Connected, but state is `Unknown` | Open that node's dashboard so frames are processed |
| `untrusted_peer` | Add the sender's Peer ID to `P2P_TRUSTED_PEERS` |

`/api/peers` → `p2p` shows the node state, Peer ID, addresses, connected peers, mesh sizes, retry counters, queue length and last error.

## Limitations

- Built for a trusted local network with a handful of neighboring nodes. There is no DHT, NAT traversal, relay service or IPv6 listener. Do not expose the port to the internet.
- Delivery is best effort. There is no acknowledgement or history sync; the periodic status message restores current state. The application's `delivered_to` list means neighbors connected when the event was queued, not confirmed receipt.
- A Peer ID is not tied to an intersection ID. A trusted node is trusted to name its intersection truthfully.
- Message freshness depends on roughly synchronized clocks.
- py-libp2p is younger than the Go and Rust implementations. One workaround clears its internal failed-dial cache through a private attribute, so keep the version pinned and rerun the tests before upgrading.
- Emergency reports remain simulated, and rerouting advice is a simple rule set that has not been validated as traffic engineering.
