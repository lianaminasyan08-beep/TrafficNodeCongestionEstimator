"""Central configuration; all paths and network settings can be overridden."""
import os
from pathlib import Path
BASE_DIR = Path(__file__).resolve().parent
APP_HOST = os.getenv("TRAFFIC_HOST", "127.0.0.1")
APP_PORT = int(os.getenv("TRAFFIC_PORT", "5000"))
VIDEO_PATH = os.getenv("TRAFFIC_VIDEO", str(BASE_DIR / "videos" / "video3.mp4"))
MODEL_PATH = os.getenv("TRAFFIC_MODEL", str(BASE_DIR / "models" / "yolov8n.pt"))
LEDGER_PATH = os.getenv("TRAFFIC_LEDGER", str(BASE_DIR / "data" / "traffic_ledger.jsonl"))
FRAME_WIDTH = int(os.getenv("FRAME_WIDTH", "960"))
FRAME_HEIGHT = int(os.getenv("FRAME_HEIGHT", "540"))
CONFIDENCE_THRESHOLD = float(os.getenv("YOLO_CONFIDENCE", "0.35"))
NODE_ID = os.getenv("TRAFFIC_NODE_ID", "intersection_001")
P2P_HOST = os.getenv("P2P_HOST", "0.0.0.0")
P2P_PORT = int(os.getenv("P2P_PORT", "5101"))
# Format: node_id@host:port,node_id@host:port
def parse_peers(raw):
    result = []
    for item in raw.split(","):
        item = item.strip()
        if not item: continue
        node_id, endpoint = item.split("@", 1)
        host, port = endpoint.rsplit(":", 1)
        result.append({"id": node_id, "host": host, "port": int(port)})
    return result
P2P_PEERS = parse_peers(os.getenv("P2P_PEERS", ""))
CONGESTION_BROADCAST_THRESHOLD = float(os.getenv("CONGESTION_BROADCAST_THRESHOLD", "80"))
IMPEDED_THRESHOLD = 35.0
GRIDLOCKED_THRESHOLD = 70.0
LANE_CONFIG = {
    "lane_1": [[0.05, 0.35], [0.48, 0.35], [0.48, 0.98], [0.05, 0.98]],
    "lane_2": [[0.52, 0.35], [0.95, 0.35], [0.95, 0.98], [0.52, 0.98]],
}
DEMO_MODE = os.getenv("TRAFFIC_DEMO_MODE", "auto").lower()
