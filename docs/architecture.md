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
             TCP P2P peers              Local JSONL ledger
                   |
          Neighbor event inbox
```

## Explain the P2P demo

1. Each running application process has its own node ID and TCP listening port.
2. `P2P_PEERS` supplies the node ID, host and port of each known neighbor.
3. On a state transition, the node serializes a small JSON event and sends it to each configured peer.
4. The peer accepts the TCP connection, parses the newline-delimited JSON message and adds it to its in-memory inbox.
5. The receiving node writes a `P2P_MESSAGE_RECEIVED` record to its own local ledger.
6. The dashboard shows connected peer IDs, sent event count and received message count.

This is a decentralized message exchange between separate processes. It does not include libp2p peer identity, DHT discovery, pubsub, encryption, consensus or Byzantine fault tolerance. Do not describe it as a libp2p network.

## Suggested presentation sequence

- Start one node and explain the live/demonstration feed.
- Point to the lane polygons and explain how a vehicle is assigned to a lane by its center point.
- Explain that the knowledge engine uses occupancy, class weights and time-of-day context.
- Show a congestion state and the signal timing recommendation.
- Start a second node on another port and demonstrate the network connection.
- Click **Run test** to send an emergency-priority report. Show the sender ledger and receiver ledger.
- Explain that emergency detection is simulated in this prototype and that the standard COCO YOLO model does not provide an emergency vehicle class.
- Finish by explaining that the controller is a recommendation only, not connected to real traffic signals.

## Performance reporting

Report `inference_ms` separately from `frame_processing_ms`. The former is the model call; the latter includes tracking, spatial analysis, inference, event handling and drawing. Record hardware, input resolution, model variant, confidence threshold, and whether CPU/GPU was used. Do not claim a sub-100 ms guarantee without measurements on the target device.
