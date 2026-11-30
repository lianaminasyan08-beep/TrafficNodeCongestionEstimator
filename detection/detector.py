"""YOLOv8 vehicle detector. COCO vehicle classes: car, motorcycle, bus, truck."""
import time

VEHICLE_CLASSES = {2: "car", 3: "motorcycle", 5: "bus", 7: "truck"}


class VehicleDetector:
    def __init__(self, model_path, confidence=0.35):
        self.model_path = model_path
        self.confidence = confidence
        self.model = None

    def load(self):
        from ultralytics import YOLO
        self.model = YOLO(self.model_path)
        # fuse() is an optimization when supported by the model backend.
        try:
            self.model.fuse()
        except Exception:
            pass

    def detect(self, frame):
        if self.model is None:
            raise RuntimeError("Detector is not loaded. Call load() first.")
        started = time.perf_counter()
        result = self.model.predict(frame, conf=self.confidence, verbose=False)[0]
        detections = []
        if result.boxes is not None:
            for box in result.boxes:
                class_id = int(box.cls.item())
                if class_id not in VEHICLE_CLASSES:
                    continue
                x1, y1, x2, y2 = [int(v) for v in box.xyxy[0].tolist()]
                detections.append({
                    "bbox": (x1, y1, x2, y2),
                    "class_id": class_id,
                    "class_name": VEHICLE_CLASSES[class_id],
                    "confidence": float(box.conf.item()),
                })
        elapsed_ms = (time.perf_counter() - started) * 1000
        return detections, elapsed_ms
