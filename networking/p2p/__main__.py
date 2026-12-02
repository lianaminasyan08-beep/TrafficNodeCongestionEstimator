"""``python -m networking.p2p``: print this node's Peer ID and bootstrap address."""
from config import CONGESTION_BROADCAST_THRESHOLD, NODE_ID, P2P_HOST, P2P_PORT
from networking.p2p.discovery import local_ip
from networking.p2p.identity import load_or_create_identity, peer_id_of
from networking.p2p.settings import from_env


def main():
    settings = from_env(NODE_ID, P2P_HOST, P2P_PORT, CONGESTION_BROADCAST_THRESHOLD)
    peer_id = peer_id_of(load_or_create_identity(settings.identity_file))
    ip = settings.advertise_ip or (local_ip() if settings.host == "0.0.0.0" else settings.host)
    print(f"Node ID:           {settings.node_id}")
    print(f"Identity file:     {settings.identity_file}")
    print(f"Peer ID:           {peer_id}")
    print(f"Bootstrap address: /ip4/{ip}/tcp/{settings.port}/p2p/{peer_id}")


if __name__ == "__main__":
    main()
