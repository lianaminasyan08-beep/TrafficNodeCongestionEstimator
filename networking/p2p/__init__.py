"""libp2p/GossipSub networking subsystem for neighboring traffic nodes.

Module map:
    settings.py        environment configuration
    identity.py        persistent Ed25519 node identity
    schema.py          signed traffic-event message format
    validator.py       size, trust, schema, signature, expiry, replay and rate checks
    storage.py         SQLite network-event log and replay store
    publisher.py       turns existing traffic-module outputs into messages
    consumer.py        handles accepted neighbor messages
    advisor.py         advisory-only rerouting recommendations
    discovery.py       mDNS and bootstrap peer discovery (finding peers)
    pubsub_manager.py  GossipSub topics (moving messages)
    peer_manager.py    libp2p host and connections
    monitor.py         connection health, reconnect and backoff
    service.py         background thread that ties it together for the app

This package does not import libp2p at package level, so the traffic
application still starts when libp2p is not installed.
"""
