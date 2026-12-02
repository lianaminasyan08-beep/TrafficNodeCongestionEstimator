"""Advisory rerouting from a neighbor's report plus this node's own measurements.

The result is information for operators and the dashboard API. It has no path to
the signal controller: neighbor data never changes a signal recommendation.
"""
from __future__ import annotations


class RerouteAdvisor:
    def __init__(self, settings):
        self.settings = settings

    def is_severe(self, report) -> bool:
        return (report["traffic_state"] == "Gridlocked"
                or report["congestion_percent"] >= self.settings.severe_threshold)

    def evaluate(self, report, local, decision) -> dict:
        """``local`` and ``decision`` are the existing classifier/knowledge outputs."""
        neighbor = report["intersection_id"]
        remote = f'{neighbor} reports {report["traffic_state"]} ({report["congestion_percent"]:.1f}%)'
        lane = self.settings.approach_map.get(neighbor)
        approach = f" Local approach {lane} leads there." if lane else ""
        if local is None:
            action = "NOTIFY_ONLY"
            reason = f"{remote}. No local measurement yet, so no diversion is advised."
        elif (local["traffic_state"] == "Gridlocked"
              or local["congestion_percent"] >= self.settings.severe_threshold):
            action = "HOLD_DIVERSION_LOCAL_CONGESTED"
            reason = (f"{remote}, and this intersection is also congested "
                      f'({local["congestion_percent"]:.1f}%). Do not divert traffic through here.')
        elif local["traffic_state"] == "Impeded":
            action = "DIVERT_WITH_CAUTION"
            reason = (f"{remote}. Local traffic is Impeded "
                      f'({local["congestion_percent"]:.1f}%); limit diverted traffic.{approach}')
        else:
            action = "AVOID_ROUTE_TOWARD"
            reason = (f"{remote}. Local traffic is Fluid; advise routes that avoid "
                      f"{neighbor}.{approach}")
        return {
            "affected_intersection_id": neighbor,
            "source_message_id": report["message_id"],
            "action": action,
            "reason": reason[:400],
            "approach_lane": lane,
            "local_state": None if local is None else local["traffic_state"],
            "local_congestion_percent": None if local is None else local["congestion_percent"],
            "local_busiest_lane": (decision or {}).get("busiest_lane"),
            "expires_at": report["expires_at"],
            "advisory_only": True,
        }
