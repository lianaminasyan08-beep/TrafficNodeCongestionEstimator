"""Transparent prototype policy weights (not certified traffic-engineering values)."""
TIME_WEIGHTS = {"night": .85, "morning_peak": 1.15, "day": 1.0,
                "evening_peak": 1.20, "late_evening": .95}
VEHICLE_WEIGHTS = {"car": 1.0, "motorcycle": .7, "bus": 1.5,
                   "truck": 1.7, "emergency": 2.0}
def score_lane(lane):
    occupancy = max(0.0, min(100.0, float(lane.get("occupancy", 0))))
    count = max(0, int(lane.get("vehicle_count", 0)))
    weighted = sum(int(v) * VEHICLE_WEIGHTS.get(k, 1.0)
                   for k, v in lane.get("vehicle_classes", {}).items())
    # Occupancy remains dominant; class-weighted density adds up to 15 points.
    density_pressure = min(15.0, weighted * 1.5)
    return min(100.0, occupancy * .85 + density_pressure)
