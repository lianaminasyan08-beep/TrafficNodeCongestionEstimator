"""Convert lane measurements and tracked vehicles into a knowledge-layer snapshot."""
from datetime import datetime


def build_traffic_snapshot(lane_data, tracked):
    total = sum(v["vehicle_count"] for v in lane_data.values())
    occupancy_values = [v["occupancy"] for v in lane_data.values()]
    avg_occupancy = sum(occupancy_values) / len(occupancy_values) if occupancy_values else 0.0
    classes = {}
    for lane in lane_data.values():
        for name, count in lane["vehicle_classes"].items():
            classes[name] = classes.get(name, 0) + count
    now = datetime.now()
    return {
        "timestamp": now.isoformat(timespec="seconds"),
        "hour": now.hour,
        "lanes": lane_data,
        "vehicle_count": total,
        "average_occupancy": round(avg_occupancy, 2),
        "vehicle_classes": classes,
        "tracked_vehicle_count": len(tracked),
    }
