import unittest

from congestion.classifier import CongestionClassifier
from detection.tracker import VehicleTracker
from knowledge.inference import KnowledgeEngine
from traffic.metrics import build_traffic_snapshot


class LogicTests(unittest.TestCase):
    def test_congestion_states(self):
        classifier = CongestionClassifier()
        self.assertEqual(classifier.classify({"lanes": {"a": {"occupancy": 10}}})["state"], "Fluid")
        self.assertEqual(classifier.classify({"lanes": {"a": {"occupancy": 50}}})["state"], "Impeded")
        self.assertEqual(classifier.classify({"lanes": {"a": {"occupancy": 90}}})["state"], "Gridlocked")

    def test_tracker_assigns_unique_ids(self):
        tracker = VehicleTracker(max_distance=100)
        detections = [
            {"bbox": (0, 0, 20, 20), "class_id": 2, "class_name": "car", "confidence": .9},
            {"bbox": (100, 0, 120, 20), "class_id": 2, "class_name": "car", "confidence": .9},
        ]
        first = tracker.update(detections)
        self.assertEqual(len({x["track_id"] for x in first}), 2)
        second = tracker.update([
            {"bbox": (5, 0, 25, 20), "class_id": 2, "class_name": "car", "confidence": .9},
            {"bbox": (105, 0, 125, 20), "class_id": 2, "class_name": "car", "confidence": .9},
        ])
        self.assertEqual([x["track_id"] for x in first], [x["track_id"] for x in second])

    def test_knowledge_inference(self):
        snapshot = build_traffic_snapshot(
            {"lane_1": {"vehicle_count": 2, "occupancy": 40, "vehicle_classes": {"car": 2}}},
            [],
        )
        result = KnowledgeEngine().infer(snapshot, {"state": "Impeded"})
        self.assertEqual(result["inferred_state"], "Impeded")
        self.assertIn("TIME_OF_DAY_WEIGHTING", result["rules_fired"])


if __name__ == "__main__":
    unittest.main()
