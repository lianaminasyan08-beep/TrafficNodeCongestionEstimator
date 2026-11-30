"""Edge-triggered event broadcaster over the configured peer transport."""
class Broadcaster:
    def __init__(self, network, node, ledger):
        self.network, self.node, self.ledger = network, node, ledger
        self.broadcast_count = 0
        self.last_event = None

    def broadcast(self, event):
        delivered = self.network.broadcast(event)
        self.broadcast_count += 1
        self.last_event = {
            "type": event.get("type"), "state": event.get("state"),
            "delivered_to": delivered, "delivery_count": len(delivered),
        }
        self.ledger.append("P2P_BROADCAST", self.last_event)
        return delivered
