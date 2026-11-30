"""Small explicit ontology for the traffic node's domain concepts."""


class TrafficOntology:
    VEHICLE_TYPES = {"car", "motorcycle", "bus", "truck", "emergency"}
    TRAFFIC_STATES = {"Fluid", "Impeded", "Gridlocked"}
    TIME_PERIODS = {
        "night": range(0, 6),
        "morning_peak": range(6, 10),
        "day": range(10, 16),
        "evening_peak": range(16, 20),
        "late_evening": range(20, 24),
    }

    @classmethod
    def time_period(cls, hour):
        for period, hours in cls.TIME_PERIODS.items():
            if hour in hours:
                return period
        return "day"
