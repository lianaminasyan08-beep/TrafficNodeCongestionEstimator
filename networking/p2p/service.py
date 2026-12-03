"""Runs the libp2p node in a background thread behind the app's network interface.

The application talks to ``Libp2pNetwork`` through ``start``, ``broadcast``,
``observe``, ``peer_ids``, ``status`` and ``close``. None of these wait for the
network, and a networking failure is contained in the background thread.
"""
from __future__ import annotations

import logging
import sys
import threading
import time

import trio

from networking.p2p import schema
from networking.p2p.advisor import RerouteAdvisor
from networking.p2p.consumer import TrafficEventConsumer
from networking.p2p.discovery import MdnsDiscovery, parse_bootstrap
from networking.p2p.identity import load_or_create_identity, peer_id_of
from networking.p2p.monitor import NetworkMonitor, backoff_delay
from networking.p2p.peer_manager import PeerManager
from networking.p2p.publisher import TrafficEventPublisher
from networking.p2p.pubsub_manager import PubSubManager
from networking.p2p.storage import Database, NetworkLogger, ReplayStore, SequenceCounter
from networking.p2p.validator import MessageValidator

log = logging.getLogger("flowstate.p2p")


class Libp2pNetwork:
    transport_name = "libp2p GossipSub"

    def __init__(self, settings, node=None, ledger=None):
        self.settings, self.node, self.ledger = settings, node, ledger
        self.publisher = TrafficEventPublisher(settings)
        self.peer_id = None
        self.addresses = []
        self.state = "stopped"
        self.last_error = None
        self.logger = self.consumer = self.monitor = self.pubsub = None
        self._database = None
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._thread = None
        self._connected = []
        self.published = 0

    # -- application-facing interface -----------------------------------------
    def start(self):
        if self._thread and self._thread.is_alive():
            return
        try:
            self._key_pair = load_or_create_identity(self.settings.identity_file)
            self.peer_id = peer_id_of(self._key_pair)
            self._database = Database(self.settings.database_file)
            self.logger = NetworkLogger(self._database, self.ledger)
            replay = ReplayStore(self._database, self.settings.replay_capacity,
                                 self.settings.clock_skew)
            self._sequence = SequenceCounter(self._database)
            self._validator = MessageValidator(self.settings, replay)
            self.consumer = TrafficEventConsumer(
                self.settings, self.logger, RerouteAdvisor(self.settings), self.publisher,
                self.node, echo=_console)
        except Exception as error:
            self.state, self.last_error = "failed", str(error)
            log.error("P2P networking is disabled; traffic monitoring continues. %s", error)
            return
        self._stop.clear()
        self.state = "starting"
        self._thread = threading.Thread(target=self._thread_main, name="flowstate-p2p",
                                        daemon=True)
        self._thread.start()

    def broadcast(self, message) -> list:
        """Queue an existing application event; returns neighbors connected right now."""
        try:
            queued = self.publisher.on_local_event(message)
            return self.peer_ids() if queued else []
        except Exception:
            log.exception("Could not queue a traffic event for neighbors")
            return []

    def observe(self, snapshot, congestion, decision=None):
        try:
            self.publisher.observe(snapshot, congestion, decision)
        except Exception:
            log.exception("Could not record local metrics for the network layer")

    def peer_ids(self) -> list:
        names = self.consumer.names if self.consumer else {}
        return sorted(names.get(peer_id, peer_id) for peer_id in self._connected)

    def wait_until_ready(self, timeout=10.0) -> bool:
        return self._ready.wait(timeout)

    def status(self) -> dict:
        result = {
            "state": self.state, "peer_id": self.peer_id, "addresses": self.addresses,
            "network_id": self.settings.network_id, "connected_peer_ids": list(self._connected),
            "messages_published": self.published, "queued": len(self.publisher.queue),
            "dropped": self.publisher.dropped, "last_error": self.last_error,
        }
        if self.consumer:
            result.update(self.consumer.snapshot())
        monitor, pubsub = self.monitor, self.pubsub
        try:
            if monitor:
                result["known_peers"] = monitor.retry_state()
            if pubsub:
                result["mesh"] = pubsub.mesh_size()
                result["subscribed_topics"] = sorted(pubsub.topics.values())
        except RuntimeError:  # changed while being read from another thread
            pass
        return result

    def close(self, timeout=8.0):
        self._stop.set()
        thread = self._thread
        if thread and thread is not threading.current_thread():
            thread.join(timeout)
        if self._database and not (thread and thread.is_alive()):
            self._database.close()
            self._database = None

    # -- background thread -----------------------------------------------------
    def _thread_main(self):
        try:
            trio.run(self._supervise)
        except BaseException as error:  # never let anything reach the application
            self.last_error = repr(error)
            log.error("P2P thread stopped: %r", error)
        finally:
            self.state = "stopped" if self._stop.is_set() else "failed"
            self._connected = []

    async def _supervise(self):
        """Restart the libp2p session with backoff after any failure."""
        failures = 0
        while not self._stop.is_set():
            started = time.monotonic()
            try:
                await self._session()
            except Exception as error:
                failures = 1 if time.monotonic() - started > 60 else failures + 1
                delay = backoff_delay(failures, self.settings.backoff_base,
                                      self.settings.backoff_max)
                cause = _root_cause(error)
                self.state, self.last_error = "retrying", f"{type(cause).__name__}: {cause}"
                log.error("P2P session failed (%s); retrying in %.1fs", self.last_error, delay)
                self.logger.record("NETWORK_ERROR", self.peer_id, {
                    "operation": "session", "error": self.last_error[:300]})
                deadline = time.monotonic() + delay
                while time.monotonic() < deadline and not self._stop.is_set():
                    await trio.sleep(0.1)
            finally:
                self._ready.clear()
                self._connected, self.monitor, self.pubsub = [], None, None

    async def _session(self):
        peers = PeerManager(self.settings, self._key_pair)
        discovery = None
        async with peers.host.run(listen_addrs=peers.listen_addresses()):
            if not peers.host.get_transport_addrs():
                raise OSError(f"cannot listen on {self.settings.host}:{self.settings.port}")
            self.addresses = peers.advertised_addresses()
            try:
                async with trio.open_nursery() as nursery:
                    manager = PubSubManager(self.settings, peers.host, self._validator,
                                            self.consumer, self.logger, peers.connected)
                    async with manager.running(nursery):
                        if self.settings.mdns:
                            discovery = self._start_mdns(peers)
                        monitor = NetworkMonitor(self.settings, peers, self.logger, discovery)
                        valid, invalid = parse_bootstrap(self.settings.bootstrap)
                        for text, reason in invalid:
                            log.error("Ignoring bootstrap address %r: %s", text, reason)
                            self.logger.record("NETWORK_ERROR", "", {
                                "operation": "bootstrap", "address": text[:200], "error": reason})
                        for peer_id, addresses in valid:
                            monitor.add_peer(peer_id, addresses, "bootstrap")
                        self.monitor, self.pubsub = monitor, manager
                        nursery.start_soon(monitor.run, nursery)
                        nursery.start_soon(self._publish_loop, manager, monitor)
                        self.state, self.last_error = "running", None
                        self._ready.set()
                        log.info("P2P node ready. Bootstrap address: %s", self.addresses[0])
                        _console(f"[P2P READY] node={self.settings.node_id} peer_id={self.peer_id}")
                        _console(f"[P2P READY] listening on {self.addresses[0]}")
                        for topic in manager.topics.values():
                            _console(f"[P2P SUBSCRIBED] {topic}")
                        while not self._stop.is_set():
                            await trio.sleep(0.1)
                        nursery.cancel_scope.cancel()
            finally:
                if discovery is not None:
                    discovery.stop()

    def _start_mdns(self, peers):
        discovery = MdnsDiscovery(self.settings.network_id)
        try:
            discovery.start(peers.host.get_network(), peers.bound_port(),
                            peers.advertised_addresses())
            return discovery
        except Exception as error:  # e.g. no multicast; bootstrap peers still work
            log.warning("mDNS discovery unavailable: %s", error)
            self.logger.record("NETWORK_ERROR", self.peer_id,
                               {"operation": "mdns", "error": str(error)[:200]})
            return None

    async def _publish_loop(self, manager, monitor):
        next_status, mesh_before = 0.0, False
        while True:
            self._connected = sorted(str(peer_id) for peer_id in monitor.connected)
            self.publisher.flush_deferred()
            # Queued events first, so a newer status does not overtake them.
            for draft in self.publisher.take(manager.has_neighbor):
                await self._publish(manager, draft)
            has_status_neighbor = manager.has_neighbor("NODE_STATUS")
            now = time.monotonic()
            # Announce state periodically, and as soon as a neighbor (re)appears.
            if has_status_neighbor and (now >= next_status or not mesh_before):
                next_status = now + self.settings.status_interval
                await self._publish(manager, self.publisher.status_draft())
            mesh_before = has_status_neighbor
            await trio.sleep(0.1)

    async def _publish(self, manager, draft):
        try:
            message = schema.build_message(
                draft, network_id=self.settings.network_id, peer_id=self.peer_id,
                node_id=self.settings.node_id, intersection_id=self.settings.intersection_id,
                sequence=self._sequence.next(), private_key=self._key_pair.private_key)
            schema.check_schema(message)
            payload = schema.encode(message)
            if len(payload) > self.settings.max_message_bytes:
                raise ValueError(f"message is {len(payload)} bytes, above the size limit")
        except Exception as error:
            log.error("Could not build %s: %s", draft.get("event_type"), error)
            self.logger.record("NETWORK_ERROR", self.peer_id,
                               {"operation": "build_message", "error": str(error)[:200]})
            return
        try:
            await manager.publish(message["event_type"], payload)
        except Exception as error:
            self.publisher.requeue(draft)
            self.logger.record("NETWORK_ERROR", self.peer_id,
                               {"operation": "publish", "error": type(error).__name__})
            return
        self.published += 1
        if message["event_type"] != "NODE_STATUS":
            _console(f"[P2P PUBLISHED] {message['event_type']} on {self.settings.wire_topic(schema.EVENT_TOPICS[message['event_type']])}: "
                     f"{message['traffic_state']} {message['congestion_percent']}% "
                     f"recommended_action={message['recommended_action']} at {message['timestamp_iso']}")
        self.logger.record("MESSAGE_PUBLISHED", self.peer_id, {
            "message_id": message["message_id"], "event_type": message["event_type"],
            "state": message["traffic_state"], "score": message["congestion_percent"],
            "recommended_action": message["recommended_action"],
            "event_time": message["timestamp_iso"]},
            mirror=message["event_type"] != "NODE_STATUS")


def _console(line):
    """Print one operator-facing line; a closed or broken stdout must not affect the node."""
    try:
        # One write call, so lines from the network thread and the application never mix.
        sys.stdout.write(line + "\n")
        sys.stdout.flush()
    except Exception:
        pass


def _root_cause(error):
    while getattr(error, "exceptions", None):
        error = error.exceptions[0]
    return error
