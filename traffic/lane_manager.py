"""Polygon-based lane/zone assignment and occupancy measurement."""
import cv2
import numpy as np


class LaneManager:
    def __init__(self, lane_config):
        self.polygons_normalized = lane_config
        self.polygons = {}

    def _build_polygons(self, width, height):
        self.polygons = {
            lane_id: np.array([[int(x * width), int(y * height)] for x, y in points], dtype=np.int32)
            for lane_id, points in self.polygons_normalized.items()
        }

    def measure(self, frame_shape, tracked):
        height, width = frame_shape[:2]
        self._build_polygons(width, height)
        lane_data = {}
        for lane_id, polygon in self.polygons.items():
            counts = {"car": 0, "motorcycle": 0, "bus": 0, "truck": 0}
            lane_tracks = []
            for vehicle in tracked:
                cx, cy = vehicle["center"]
                if cv2.pointPolygonTest(polygon, (float(cx), float(cy)), False) >= 0:
                    counts[vehicle["class_name"]] = counts.get(vehicle["class_name"], 0) + 1
                    lane_tracks.append(vehicle)
            # Bounding-box area within polygon is an approximate proxy, not a
            # calibrated physical road-area measurement.
            polygon_area = max(cv2.contourArea(polygon), 1.0)
            occupied_area = 0.0
            for vehicle in lane_tracks:
                x1, y1, x2, y2 = vehicle["bbox"]
                occupied_area += max(0, x2 - x1) * max(0, y2 - y1)
            occupancy = min(100.0, occupied_area / polygon_area * 100.0)
            speeds = []
            for vehicle in lane_tracks:
                history = vehicle.get("history", [])
                if len(history) >= 2:
                    # Pixel displacement per observed frame; not km/h without
                    # camera calibration and known frame timing.
                    (x0, y0), (x1, y1) = history[-2], history[-1]
                    speeds.append(float(np.hypot(x1 - x0, y1 - y0)))
            lane_data[lane_id] = {
                "vehicle_count": len(lane_tracks),
                "occupancy": round(occupancy, 2),
                "mean_pixel_motion": round(float(np.mean(speeds)), 2) if speeds else 0.0,
                "vehicle_classes": counts,
                "track_ids": [v["track_id"] for v in lane_tracks],
            }
        return lane_data

    def draw(self, frame):
        if not self.polygons:
            self._build_polygons(frame.shape[1], frame.shape[0])
        for lane_id, polygon in self.polygons.items():
            cv2.polylines(frame, [polygon], True, (255, 180, 0), 2)
            x, y = polygon[0]
            cv2.putText(frame, lane_id, (x + 5, y + 22),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255, 180, 0), 2)
