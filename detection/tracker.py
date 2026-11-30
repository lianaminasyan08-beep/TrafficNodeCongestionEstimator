"""Greedy one-to-one centroid tracker with track expiry."""
import math


class VehicleTracker:
    def __init__(self, max_distance=75, max_missed=8):
        self.max_distance = max_distance
        self.max_missed = max_missed
        self.next_id = 1
        self.tracks = {}

    def reset(self):
        self.next_id = 1
        self.tracks.clear()

    @staticmethod
    def _center(bbox):
        x1, y1, x2, y2 = bbox
        return ((x1 + x2) / 2, (y1 + y2) / 2)

    def update(self, detections):
        candidates = []
        for track_id, track in self.tracks.items():
            for index, det in enumerate(detections):
                cx, cy = self._center(det["bbox"])
                px, py = track["center"]
                distance = math.hypot(cx - px, cy - py)
                if distance <= self.max_distance:
                    candidates.append((distance, track_id, index))
        candidates.sort(key=lambda x: x[0])

        used_tracks, used_detections = set(), set()
        assignments = {}
        for _, track_id, index in candidates:
            if track_id not in used_tracks and index not in used_detections:
                assignments[index] = track_id
                used_tracks.add(track_id)
                used_detections.add(index)

        for track_id in list(self.tracks):
            if track_id not in used_tracks:
                self.tracks[track_id]["missed"] += 1
                if self.tracks[track_id]["missed"] > self.max_missed:
                    del self.tracks[track_id]

        output = []
        for index, det in enumerate(detections):
            track_id = assignments.get(index)
            if track_id is None:
                track_id = self.next_id
                self.next_id += 1
            center = self._center(det["bbox"])
            old = self.tracks.get(track_id, {})
            history = old.get("history", [])
            history = (history + [center])[-10:]
            track = {
                **det,
                "track_id": track_id,
                "center": center,
                "history": history,
                "missed": 0,
                "age": old.get("age", 0) + 1,
            }
            self.tracks[track_id] = track
            output.append(track)
        return output
