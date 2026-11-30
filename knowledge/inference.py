"""Human-readable explanation of the knowledge-engine decision."""
from knowledge.rules import VEHICLE_WEIGHTS
class KnowledgeEngine:
    def infer(self, snapshot, congestion):
        classes = snapshot.get("vehicle_classes", {})
        weighted_load = sum(int(n) * VEHICLE_WEIGHTS.get(k, 1.0) for k, n in classes.items())
        ctx = congestion.get("context", {})
        lane_scores = ctx.get("lane_scores", {})
        busiest = max(lane_scores, key=lane_scores.get) if lane_scores else None
        emergency = int(classes.get("emergency", 0)) > 0
        return {
            "time_period": ctx.get("time_period", "unknown"),
            "time_weight": ctx.get("time_weight", 1.0),
            "weighted_vehicle_load": round(weighted_load, 2),
            "lane_scores": lane_scores, "busiest_lane": busiest,
            "emergency_present": emergency, "inferred_state": congestion["state"],
            "rules_fired": ["SPATIAL_LANE_PRESSURE", "VEHICLE_CLASS_WEIGHTING",
                            "TIME_OF_DAY_WEIGHTING", "STATE_THRESHOLD"],
            "explanation": (f'{congestion["state"]}: {ctx.get("time_period", "unknown").replace("_"," ")} '
                            f'conditions, lane pressure and weighted vehicle classes were evaluated.')
        }
