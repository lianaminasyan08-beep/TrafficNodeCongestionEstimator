# Architecture and demonstration guide

```text
Camera video / demo frame
          |
          v
    YOLOv8-nano (real mode)
          |
          v
   Centroid vehicle tracker
          |
          v
 Lane polygon / occupancy analysis
          |
          v
 Spatial-temporal knowledge engine
          |
          +------> Fluid / Impeded / Gridlocked
          |                     |
          v                     v
 Signal recommendation     Edge-trigger detector
                                |
                   +------------+-------------+
                   |                          |
       libp2p node (own thread)         Local JSONL ledger
                   |
        Signed GossipSub messages  <----> neighboring nodes
                   |
          Validation (identity, schema, expiry, replay, rate)
                   |
          +--------+---------------------+
          |                              |
   Neighbor event inbox       Advisory rerouting recommendation
                              (also uses local measurements)

Network events are recorded in SQLite and the JSONL ledger.
Neighbor data has no path to the signal controller.
```

## Explain the P2P demo

1. Each running application has a node ID and a persistent libp2p Peer ID derived from its own key.
2. Nodes find each other through mDNS or a configured bootstrap address and open Noise-encrypted connections.
3. On a state transition, threshold crossing, density surge or emergency report, the node signs an aggregated JSON event and publishes it to a GossipSub topic.
4. Receiving nodes check the sender, signature, schema, expiry, duplicates and rate before accepting it. Accepted messages can be relayed to further nodes.
5. The receiver records the event locally and, for severe congestion, combines it with its own measurements to produce advisory rerouting information.
6. If a neighbor disappears, the node keeps monitoring and reconnects with increasing delays.

This is decentralized messaging between neighboring nodes. It does not include DHT discovery, NAT traversal, distributed consensus or Byzantine fault tolerance. Full details are in [p2p.md](p2p.md).

## Suggested presentation sequence

- Start one node and explain the live/demonstration feed.
- Point to the lane polygons and explain how a vehicle is assigned to a lane by its center point.
- Explain that the knowledge engine uses occupancy, class weights and time-of-day context.
- Show a congestion state and the signal timing recommendation.
- Start a second node with its own node ID and ports and demonstrate the network connection (`/api/peers`).
- Click **Run test** to send an emergency-priority report. Show the sender ledger and receiver ledger.
- Explain that emergency detection is simulated in this prototype and that the standard COCO YOLO model does not provide an emergency vehicle class.
- Finish by explaining that the controller is a recommendation only, not connected to real traffic signals.

## Performance reporting

Report `inference_ms` separately from `frame_processing_ms`. The former is the model call; the latter includes tracking, spatial analysis, inference, event handling and drawing. Record hardware, input resolution, model variant, confidence threshold, and whether CPU/GPU was used. Do not claim a sub-100 ms guarantee without measurements on the target device.
