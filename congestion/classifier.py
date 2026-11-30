"""Context-aware deterministic congestion classification."""
from knowledge.ontology import TrafficOntology
from knowledge.rules import TIME_WEIGHTS, score_lane

class CongestionClassifier:
    def __init__(self, impeded_at=35.0, gridlocked_at=70.0, broadcast_at=80.0):
        self.impeded_at, self.gridlocked_at = impeded_at, gridlocked_at
        self.broadcast_at = broadcast_at

    def classify(self, snapshot):
        lanes = snapshot.get("lanes", {})
        scores = {k: score_lane(v) for k, v in lanes.items()}
        average = sum(scores.values()) / len(scores) if scores else 0.0
        worst = max(scores.values()) if scores else 0.0
        hour = int(snapshot.get("hour", 12))
        period = TrafficOntology.time_period(hour)
        weight = TIME_WEIGHTS[period]
        raw = .65 * average + .35 * worst
        score = min(100.0, raw * weight)
        state = ("Gridlocked" if score >= self.gridlocked_at else
                 "Impeded" if score >= self.impeded_at else "Fluid")
        return {
            "state": state, "score": round(score, 2),
            "average_occupancy": round(float(snapshot.get("average_occupancy", 0)), 2),
            "thresholds": {"impeded_at": self.impeded_at,
                           "gridlocked_at": self.gridlocked_at,
                           "broadcast_at": self.broadcast_at},
            "context": {"time_period": period, "time_weight": weight,
                        "raw_lane_pressure": round(raw, 2),
                        "lane_scores": {k: round(v, 2) for k, v in scores.items()}},
            "reasons": [
                f"Lane pressure: {raw:.1f}% before time adjustment",
                f"{period.replace('_', ' ').title()} factor: ×{weight:.2f}",
                f"Final score: {score:.1f}%"
            ]
        }
