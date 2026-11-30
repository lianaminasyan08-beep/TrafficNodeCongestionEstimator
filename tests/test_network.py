import json, socket, time, unittest
from networking.p2p_node import P2PNetwork, TrafficNode

def free_port():
    s=socket.socket(); s.bind(("127.0.0.1",0)); p=s.getsockname()[1]; s.close(); return p

class P2PTests(unittest.TestCase):
    def test_two_independent_nodes_exchange_event(self):
        port_b=free_port()
        a=TrafficNode("A"); b=TrafficNode("B")
        net_b=P2PNetwork(b, "127.0.0.1", port_b, [])
        net_b.start()
        net_a=P2PNetwork(a, "127.0.0.1", free_port(),
                         [{"id":"B","host":"127.0.0.1","port":port_b}])
        try:
            net_a.start()
            delivered=net_a.broadcast({"type":"TRAFFIC_STATE_CHANGED","state":"Gridlocked"})
            self.assertEqual(delivered,["B"])
            deadline=time.time()+2
            while time.time()<deadline and not b.recent(1): time.sleep(.02)
            self.assertEqual(b.recent(1)[0]["state"],"Gridlocked")
        finally:
            net_a.close(); net_b.close()

if __name__=="__main__": unittest.main()
