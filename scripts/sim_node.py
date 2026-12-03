"""One simulated intersection: the real application pipeline driven by commands.

Started by simulate_p2p.py. It imports main.py unchanged, calls its normal
initialize() and process_frame(), and lets the parent choose the traffic input.
"""
import json
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import cv2  # noqa: E402
import numpy as np  # noqa: E402

import config  # noqa: E402
import main  # noqa: E402

mode = "clear"
stats = {"frames": 0, "video_frames": 0, "errors": 0, "last_error": None}


def jam_detections(per_lane=12):
    """Large, tightly packed vehicle boxes inside every configured lane."""
    boxes = []
    for points in config.LANE_CONFIG.values():
        polygon = np.array([[int(x * config.FRAME_WIDTH), int(y * config.FRAME_HEIGHT)]
                            for x, y in points], dtype=np.int32)
        inside = [(x, y) for y in range(0, config.FRAME_HEIGHT, 40)
                  for x in range(0, config.FRAME_WIDTH, 40)
                  if cv2.pointPolygonTest(polygon, (float(x), float(y)), False) > 0]
        for x, y in inside[::max(1, len(inside) // per_lane)][:per_lane]:
            boxes.append({"bbox": (x - 60, y - 60, x + 60, y + 60), "class_id": 2,
                          "class_name": "car", "confidence": 0.9})
    return boxes


def pipeline():
    blank = np.zeros((config.FRAME_HEIGHT, config.FRAME_WIDTH, 3), dtype=np.uint8)
    jam = jam_detections()
    while not main.stop_event.is_set():
        try:
            current = mode
            if current == "video":
                ok, frame = main.capture.read()
                if not ok:
                    main.capture.set(cv2.CAP_PROP_POS_FRAMES, 0)
                    continue
                main.process_frame(frame)
                stats["video_frames"] += 1
            else:
                main.process_frame(blank.copy(), jam if current == "jam" else [])
            stats["frames"] += 1
        except Exception as error:
            stats["errors"] += 1
            stats["last_error"] = repr(error)
        time.sleep(0.1)


def report():
    client = main.app.test_client()
    pages = {path: client.get(path).status_code
             for path in ("/", "/api/health", "/api/metrics", "/api/events", "/api/peers")}
    with main.state_lock:
        congestion = dict(main.latest["congestion"])
        signal = dict(main.latest["signal"])
    network = main.network.status()
    return {
        "node": config.NODE_ID, **stats, "mode": main.latest["mode"],
        "traffic_state": congestion["state"], "score": congestion["score"], "signal": signal,
        "pages": pages, "network": network, "peers": main.network.peer_ids(),
        "inbox": [{"type": m["type"], "sender": m["sender"]} for m in main.node.recent(200)],
    }


def reply(value):
    sys.stdout.write("@@" + json.dumps(value, default=str) + "\n")  # one write: no mixing
    sys.stdout.flush()


if __name__ == "__main__":
    main.initialize()
    if not main.network.wait_until_ready(30):
        reply({"ready": False, "error": main.network.status()})
        sys.exit(1)
    worker = threading.Thread(target=pipeline, daemon=True)
    worker.start()
    status = main.network.status()
    reply({"ready": True, "peer_id": status["peer_id"], "address": status["addresses"][0]})
    for line in sys.stdin:
        command = line.split()
        if not command or command[0] == "quit":
            break
        if command[0] == "traffic":
            mode = command[1]
            reply({"ok": True})
        elif command[0] == "status":
            reply(report())
    main.stop_event.set()
    worker.join(10)
    main.shutdown()
