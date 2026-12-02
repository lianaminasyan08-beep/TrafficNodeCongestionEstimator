"""Local traffic edge node: detection -> knowledge inference -> automation -> P2P."""
from __future__ import annotations
import atexit, os, threading, time
from pathlib import Path
import cv2
import numpy as np
from flask import Flask, Response, jsonify, render_template, request
from automation.signal_controller import SignalController
from congestion.classifier import CongestionClassifier
from detection.detector import VehicleDetector
from detection.tracker import VehicleTracker
from knowledge.inference import KnowledgeEngine
from ledger.event_logger import EventLedger
from networking.broadcaster import Broadcaster
from networking.factory import create_network
from networking.p2p_node import TrafficNode
from traffic.lane_manager import LaneManager
from traffic.metrics import build_traffic_snapshot
from config import *

app = Flask(__name__)
state_lock = threading.RLock()
stream_lock = threading.Lock()
stop_event = threading.Event()
latest = {
    "status":"starting", "mode":"initializing", "node_id":NODE_ID,
    "congestion":{"state":"Unknown","score":0,"reasons":[]}, "traffic":{},
    "signal":{"phase":"NORTH_SOUTH_GREEN","green_seconds":30,"reason":"Baseline recommendation"},
    "network":{"connected_peers":[],"broadcasts":0,"last_event":None,"transport":""},
    "processing":{"fps":0,"inference_ms":0,"frame_processing_ms":0,"frame_number":0},
    "decision":{}, "events":[]
}
model = None
capture = None
demo_mode = False
frame_counter = 0
last_state = None
last_broadcast_score = 0.0
emergency_until = 0.0
emergency_lane = None
tracker = VehicleTracker()
lane_manager = LaneManager(LANE_CONFIG)
classifier = CongestionClassifier(IMPEDED_THRESHOLD, GRIDLOCKED_THRESHOLD, CONGESTION_BROADCAST_THRESHOLD)
knowledge = KnowledgeEngine()
signal_controller = SignalController()
ledger = EventLedger(LEDGER_PATH)
node = TrafficNode(NODE_ID)
network = create_network(node, ledger, NODE_ID, P2P_HOST, P2P_PORT, P2P_PEERS,
                         CONGESTION_BROADCAST_THRESHOLD)
transport_name = getattr(network, "transport_name", "TCP peer-to-peer")
broadcaster = Broadcaster(network, node, ledger)

def initialize():
    global model, capture, demo_mode
    video, weights = Path(VIDEO_PATH), Path(MODEL_PATH)
    forced_demo = DEMO_MODE in ("1","true","yes","demo")
    if not forced_demo and video.exists() and weights.exists():
        model = VehicleDetector(str(weights), CONFIDENCE_THRESHOLD)
        model.load()
        capture = cv2.VideoCapture(str(video))
        if not capture.isOpened():
            capture.release(); capture = None
            raise RuntimeError(f"OpenCV cannot open video: {video}")
        demo_mode = False
    else:
        demo_mode = True
        print("Demo mode: add videos/intersection.mp4 and models/yolov8n.pt for YOLO mode.")
    network.start()
    latest["network"]["transport"]=transport_name
    latest.update({"status":"running","mode":"DEMO DATA" if demo_mode else "YOLOv8n"})
    ledger.append("NODE_STARTED", {"node_id":NODE_ID,"mode":latest["mode"],
                                    "p2p_port":P2P_PORT,"configured_peers":[p["id"] for p in P2P_PEERS]})

def demo_frame():
    """Deterministic synthetic road scene for UI and pipeline demonstrations."""
    global frame_counter
    h,w=FRAME_HEIGHT,FRAME_WIDTH
    frame=np.zeros((h,w,3),dtype=np.uint8)
    frame[:]=(38,43,42)
    cv2.rectangle(frame,(0,int(h*.34)),(w,h),(65,68,65),-1)
    cv2.line(frame,(w//2, int(h*.34)),(w//2,h),(210,210,210),2)
    for y in range(int(h*.4),h,65):
        cv2.line(frame,(w//4,y),(w//4,y+28),(210,190,80),2)
        cv2.line(frame,(3*w//4,y),(3*w//4,y+28),(210,190,80),2)
    detections=[]
    for i in range(7):
        x=int((i*131 + frame_counter*4)%(w-100))+20
        y=int(h*.42 + (i%3)*105)
        bbox=(x,y,x+54,y+78)
        detections.append({"bbox":bbox,"class_id":2,"class_name":"car","confidence":.92})
        cv2.rectangle(frame,(x,y),(x+54,y+78),(70,145,220),-1)
        cv2.rectangle(frame,(x+8,y+10),(x+46,y+33),(155,190,205),-1)
    frame_counter += 1
    return frame, detections

def process_frame(frame, injected_detections=None):
    global last_state,last_broadcast_score,frame_counter
    started=time.perf_counter()
    frame=cv2.resize(frame,(FRAME_WIDTH,FRAME_HEIGHT))
    if injected_detections is None:
        detections,inference_ms=model.detect(frame)
    else:
        detections=injected_detections
        inference_ms=0.0
    tracked=tracker.update(detections)
    lane_data=lane_manager.measure(frame.shape,tracked)
    snapshot=build_traffic_snapshot(lane_data,tracked)
    congestion=classifier.classify(snapshot)
    decision=knowledge.infer(snapshot,congestion)
    signal=signal_controller.recommend(decision,snapshot)
    if time.time() < emergency_until and emergency_lane:
        signal=signal_controller.emergency_override(emergency_lane)
        decision["emergency_present"]=True
    if hasattr(network,"observe"):
        network.observe(snapshot,congestion,decision)
    crossed=(congestion["score"]>=CONGESTION_BROADCAST_THRESHOLD and
             last_broadcast_score<CONGESTION_BROADCAST_THRESHOLD)
    event=None
    if congestion["state"] != last_state or crossed:
        event={"type":"TRAFFIC_STATE_CHANGED","node_id":NODE_ID,
               "state":congestion["state"],"score":congestion["score"],
               "decision":decision,"timestamp":time.time()}
        broadcaster.broadcast(event)
        ledger.append("TRAFFIC_STATE_CHANGED",event)
        last_state=congestion["state"]
    last_broadcast_score=congestion["score"]
    frame_counter+=1
    elapsed=(time.perf_counter()-started)*1000
    lane_manager.draw(frame)
    for item in tracked:
        x1,y1,x2,y2=item["bbox"]
        cv2.rectangle(frame,(x1,y1),(x2,y2),(70,220,135),2)
        cv2.putText(frame,f'#{item["track_id"]} {item["class_name"]}',(x1,max(18,y1-6)),
                    cv2.FONT_HERSHEY_SIMPLEX,.45,(255,255,255),1)
    with state_lock:
        latest.update({
            "status":"running","mode":"DEMO DATA" if demo_mode else "YOLOv8n",
            "node_id":NODE_ID,"congestion":congestion,"traffic":snapshot,
            "decision":decision,"signal":signal,
            "network":{"connected_peers":network.peer_ids(),"broadcasts":broadcaster.broadcast_count,
                       "last_event":broadcaster.last_event,"transport":transport_name,
                       "received_messages":len(node.recent(200))},
            "processing":{"fps":round(1000/elapsed,2) if elapsed else 0,
                          "inference_ms":round(inference_ms,2),
                          "frame_processing_ms":round(elapsed,2),"frame_number":frame_counter},
            "events":ledger.recent(15),"peer_messages":node.recent(10)
        })
    return frame

def frame_generator():
    while not stop_event.is_set():
        with stream_lock:
            if demo_mode:
                frame,dets=demo_frame()
                processed=process_frame(frame,dets)
            elif capture is not None:
                ok,frame=capture.read()
                if not ok:
                    capture.set(cv2.CAP_PROP_POS_FRAMES,0)
                    continue
                processed=process_frame(frame)
            else:
                time.sleep(.2); continue
            ok,encoded=cv2.imencode(".jpg",processed,[cv2.IMWRITE_JPEG_QUALITY,84])
        if ok:
            yield b"--frame\r\nContent-Type: image/jpeg\r\n\r\n"+encoded.tobytes()+b"\r\n"
        time.sleep(.03 if demo_mode else 0)

@app.route("/")
def index(): return render_template("index.html")
@app.route("/video_feed")
def video_feed():
    return Response(frame_generator(),mimetype="multipart/x-mixed-replace; boundary=frame")
@app.route("/api/metrics")
@app.route("/metrics")
def api_metrics():
    with state_lock: return jsonify(latest)
@app.route("/api/events")
def api_events(): return jsonify(ledger.recent(100))
@app.route("/api/peers")
def api_peers():
    return jsonify({"node_id":NODE_ID,"listen_port":P2P_PORT,"peers":network.peer_ids(),
                    "messages":node.recent(50),"transport":transport_name,
                    "p2p":network.status() if hasattr(network,"status") else None})
@app.route("/api/restart",methods=["POST","GET"])
@app.route("/restart",methods=["POST","GET"])
def restart_video():
    tracker.reset()
    if capture is not None:
        with stream_lock: capture.set(cv2.CAP_PROP_POS_FRAMES,0)
    ledger.append("VIDEO_RESTARTED",{"node_id":NODE_ID})
    return jsonify({"status":"ok"})
@app.route("/api/simulate/emergency",methods=["POST"])
def simulate_emergency():
    global emergency_until,emergency_lane
    payload=request.get_json(silent=True) or {}
    lane_id=str(payload.get("lane_id","lane_1"))
    if lane_id not in LANE_CONFIG:
        return jsonify({"status":"error","message":"Unknown lane"}),400
    emergency_lane=lane_id
    emergency_until=time.time()+45
    event={"type":"EMERGENCY_VEHICLE_REPORTED","node_id":NODE_ID,"lane_id":lane_id,
           "source":"dashboard_simulation","active_seconds":45,"timestamp":time.time()}
    ledger.append("EMERGENCY_VEHICLE_REPORTED",event)
    delivered=broadcaster.broadcast(event)
    signal=signal_controller.emergency_override(lane_id)
    with state_lock:
        latest["signal"]=signal
        latest["events"]=ledger.recent(15)
    return jsonify({"status":"ok","signal":signal,"event":event,"delivered_to":delivered})
@app.route("/api/health")
def health():
    return jsonify({"status":latest["status"],"mode":latest["mode"],"node_id":NODE_ID})

def shutdown():
    stop_event.set()
    if capture is not None: capture.release()
    network.close()
atexit.register(shutdown)

if __name__=="__main__":
    print("Starting decentralized traffic node...")
    initialize()
    print(f"Dashboard: http://{APP_HOST}:{APP_PORT}")
    app.run(host=APP_HOST,port=APP_PORT,debug=False,threaded=True,use_reloader=False)
