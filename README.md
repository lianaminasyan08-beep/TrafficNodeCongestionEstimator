# Flowstate — Decentralized Traffic Node Congestion Estimator

A local edge-style traffic intelligence prototype. It reads intersection video, detects and tracks vehicles with YOLOv8-nano, measures configured lane zones, applies a transparent spatial-temporal knowledge model, recommends signal timing, exchanges events with neighboring nodes over a real TCP peer-to-peer transport, and keeps a local append-only JSONL ledger.

## What is implemented

| Specification item | Implementation |
|---|---|
| Video-based edge processing | OpenCV video capture and MJPEG stream |
| YOLOv8-nano | Ultralytics YOLO detector; COCO car, motorcycle, bus and truck classes |
| Tracking | Greedy one-to-one centroid tracker with missed-frame expiry |
| Spatial analysis | Configurable normalized lane polygons, counts and bounding-box occupancy proxy |
| Knowledge layer | Explicit vehicle weights, time-of-day weights, lane pressure and rule explanations |
| Traffic states | Fluid (<35), Impeded (35–69.99), Gridlocked (>=70) |
| Adaptive signal recommendation | Lane-demand-based local recommendation; emergency override test |
| Network events | Actual TCP peer-to-peer message exchange between separate processes/machines |
| 80% trigger | Broadcast on state transition and when score crosses the configured 80% threshold |
| Audit trail | Local append-only JSON Lines event ledger |
| User interface | Responsive dashboard, live feed, animated congestion meter, lane activity, network status and event history |

**Networking honesty:** the included P2P transport is real TCP peer-to-peer communication on a local network, not the libp2p protocol. Python libp2p implementations have a different host/discovery/security lifecycle; this project does not claim libp2p compliance. The transport boundary is isolated in `networking/p2p_node.py` so a libp2p adapter can replace it without rewriting the dashboard or knowledge engine. If your instructor requires libp2p specifically, this item must be demonstrated with a libp2p host and peer IDs before claiming it is complete.

## Run it quickly (dashboard demo mode)

Python 3.10+ is recommended. The demo mode uses generated road frames and synthetic vehicle detections so the dashboard and event pipeline can be explored without downloading model weights or supplying a video.

### Windows PowerShell

```powershell
py -3.11 -m venv .venv
.\\.venv\\Scripts\\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
$env:TRAFFIC_DEMO_MODE="demo"
python main.py
```

### Linux / macOS / WSL

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
TRAFFIC_DEMO_MODE=demo python main.py
```

Open `http://127.0.0.1:5000`.

Demo mode validates the dashboard, lane pipeline, inference, event ledger and P2P event handling. It is **not YOLO inference** and its FPS is not a YOLO benchmark.

## Run with a real video and YOLOv8n

Place the files here:

```text
models/yolov8n.pt
videos/intersection.mp4
```

The first Ultralytics run may download required model/runtime assets depending on your environment. To keep the application fully local, pre-install dependencies and provide the weights yourself. Then run:

```bash
python main.py
```

Or configure custom paths:

**PowerShell**
```powershell
$env:TRAFFIC_VIDEO="C:\\data\\intersection.mp4"
$env:TRAFFIC_MODEL="C:\\models\\yolov8n.pt"
python main.py
```

**Linux / WSL**
```bash
export TRAFFIC_VIDEO="/data/intersection.mp4"
export TRAFFIC_MODEL="/models/yolov8n.pt"
python main.py
```

If both files exist and `TRAFFIC_DEMO_MODE` is not forced on, the app uses YOLO mode. If either is missing, automatic demo mode starts.

## Configure the lanes

Edit `LANE_CONFIG` in `config.py`. Coordinates are normalized to 0–1 relative to the resized frame. The starter polygons are illustrative and must be adjusted to your camera perspective. Occupancy is the sum of detected bounding-box areas divided by lane polygon area, capped at 100%; it is a visual proxy, not calibrated physical road occupancy.

## Actual P2P: connect two independent nodes

Each process listens on its own TCP port. Peer endpoints are configured as comma-separated `node_id@host:port` entries. Messages are newline-delimited JSON. A node broadcasts state transitions and emergency-test events to configured peers; a receiver records incoming messages in its local ledger and exposes recent messages via `/api/peers`.

Example with two nodes on the same computer (run in two terminals).

**Terminal 1 — node A**
```bash
TRAFFIC_NODE_ID=intersection_A TRAFFIC_PORT=5001 P2P_PORT=5101 P2P_PEERS=intersection_B@127.0.0.1:5102 TRAFFIC_DEMO_MODE=demo python main.py
```

**Terminal 2 — node B**
```bash
TRAFFIC_NODE_ID=intersection_B TRAFFIC_PORT=5002 P2P_PORT=5102 P2P_PEERS=intersection_A@127.0.0.1:5101 TRAFFIC_DEMO_MODE=demo python main.py
```

Open dashboards at `http://127.0.0.1:5001` and `http://127.0.0.1:5002`. Click **Run test** on one dashboard or wait for a state transition. The other node should record a `P2P_MESSAGE_RECEIVED` event. On separate machines, replace `127.0.0.1` with the reachable LAN address of the peer and allow the configured TCP ports through the local firewall.

Do not expose this prototype port directly to the public internet. The sample TCP transport has no encryption, peer authentication, authorization, or replay protection. Use only on a trusted local network. For production, add authenticated encrypted transport, peer identity, message validation, rate limits, reconnect/backoff policy, and replay protection.

## Knowledge-engine calculation

1. Each tracked vehicle is assigned to a lane polygon using its centroid.
2. Lane occupancy is estimated from bounding-box area / lane polygon area.
3. A lane pressure score combines 85% occupancy and a capped class-weighted vehicle-density contribution (up to 15 points).
4. Vehicle weights: car 1.0, motorcycle 0.7, bus 1.5, truck 1.7, emergency report 2.0.
5. The intersection raw score blends mean lane pressure (65%) and the busiest lane (35%).
6. Time-of-day multiplier: night 0.85, morning peak 1.15, day 1.0, evening peak 1.20, late evening 0.95.
7. The final score is capped at 100 and classified: below 35 Fluid; 35 to below 70 Impeded; 70 or above Gridlocked.
8. A state transition or upward crossing of 80% creates a broadcast event and local ledger entry.

These are explainable prototype policy weights, not validated traffic-engineering standards. Evaluate them against labelled intersection data before making real-world claims.

## Emergency vehicles

The dashboard button injects a clearly labelled simulated emergency report and temporarily recommends priority for the selected lane. Standard YOLOv8 COCO weights do not distinguish ambulances, police vehicles or fire engines as a dedicated emergency class. Real emergency recognition needs a separately trained/validated model or an external trusted dispatch feed.

## API

| Endpoint | Method | Purpose |
|---|---|---|
| `/` | GET | Dashboard |
| `/video_feed` | GET | Annotated MJPEG stream |
| `/api/metrics` | GET | Current traffic, inference, signal and peer metrics |
| `/api/events` | GET | Recent local ledger events |
| `/api/peers` | GET | Peer status and received messages |
| `/api/health` | GET | Node health |
| `/api/restart` | POST | Restart video / tracker |
| `/api/simulate/emergency` | POST | Inject a demo emergency report |

## Tests

```bash
python -m compileall .
python -m unittest discover -s tests -v
```

## Important limitations

- TCP peer-to-peer is not libp2p. No distributed consensus is implemented.
- The signal controller only generates recommendations; it is not connected to physical traffic lights.
- Emergency reports are simulated; standard COCO weights do not identify emergency vehicles.
- Occupancy is a bounding-box/polygon proxy; speed is not reported in km/h.
- No sub-100 ms processing guarantee is made. Measure on the target hardware and report both model inference time and total frame-processing time.
- A low-power edge deployment may require a quantized model, hardware acceleration, frame skipping and resolution tuning.
