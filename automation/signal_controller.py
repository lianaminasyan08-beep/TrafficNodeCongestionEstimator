"""Produces a local signal timing recommendation; does not control real lights."""
class SignalController:
    def recommend(self, decision, snapshot):
        state = decision["inferred_state"]
        lane_scores = decision.get("lane_scores", {})
        busiest = decision.get("busiest_lane")
        if state == "Gridlocked":
            green = 55
            reason = "Extend green time for the most occupied approach."
        elif state == "Impeded":
            green = 40
            reason = "Moderately extend green time based on lane demand."
        else:
            green = 30
            reason = "Use the baseline signal cycle."
        return {
            "phase": "PRIORITY_" + busiest.upper() if busiest and state != "Fluid" else "NORTH_SOUTH_GREEN",
            "green_seconds": green,
            "priority_lane": busiest,
            "reason": reason,
            "mode": "recommendation_only",
        }

    def emergency_override(self, lane_id):
        return {
            "phase": "EMERGENCY_PRIORITY",
            "green_seconds": 60,
            "priority_lane": lane_id,
            "reason": "Simulated emergency report: prioritize the selected lane.",
            "mode": "simulated_override_only",
        }
