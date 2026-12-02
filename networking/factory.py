"""Select the neighbor transport. Networking problems never stop the application."""
from __future__ import annotations

import logging
import os

log = logging.getLogger("flowstate.p2p")


class DisabledNetwork:
    """Stand-in used when networking is switched off or cannot be loaded."""

    def __init__(self, reason):
        self.reason = reason
        self.transport_name = "disabled"

    def start(self):
        log.warning("P2P networking is disabled: %s", self.reason)

    def broadcast(self, message):
        return []

    def peer_ids(self):
        return []

    def status(self):
        return {"state": "disabled", "last_error": self.reason}

    def close(self):
        pass


def _level(environ, name, default):
    value = environ.get(name, default).strip().upper()
    if isinstance(logging.getLevelName(value), int):
        return value
    log.warning("%s=%r is not a log level; using %s", name, value, default)
    return default


def _tcp_network(node, host, port, peers, ledger):
    """The older TCP transport, made unable to stop the application at startup."""
    from networking.p2p_node import P2PNetwork

    class GuardedTcpNetwork(P2PNetwork):
        def start(self):
            try:
                super().start()
            except Exception as error:
                log.error("TCP networking is unavailable; traffic monitoring continues. %s",
                          error)
                if self._server is not None:
                    self._server.close()

    return GuardedTcpNetwork(node, host, port, peers, ledger)


def _configure_logging(environ):
    if not log.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("[p2p] %(levelname)s %(message)s"))
        log.addHandler(handler)
        log.propagate = False
    log.setLevel(_level(environ, "P2P_LOG_LEVEL", "INFO"))


def _quiet_library(environ):
    """py-libp2p logs errors for ordinary events such as an offline neighbor.

    Must run after libp2p is imported, because importing it resets these levels.
    Setting LIBP2P_DEBUG leaves the library's own logging configuration alone.
    """
    if not environ.get("LIBP2P_DEBUG"):
        logging.getLogger("libp2p").setLevel(
            _level(environ, "P2P_LIBRARY_LOG_LEVEL", "CRITICAL"))


def create_network(node, ledger, node_id, host, port, tcp_peers, severe_threshold=80.0,
                   environ=None):
    environ = os.environ if environ is None else environ
    mode = environ.get("P2P_TRANSPORT", "libp2p").strip().lower()
    try:
        _configure_logging(environ)
        if mode == "tcp":
            return _tcp_network(node, host, port, tcp_peers, ledger)
        if mode in ("off", "none", "disabled"):
            return DisabledNetwork("P2P_TRANSPORT=off")
        if mode != "libp2p":
            return DisabledNetwork(f"unknown P2P_TRANSPORT {mode!r}")
        if tcp_peers:
            log.warning("P2P_PEERS only applies to P2P_TRANSPORT=tcp and is ignored. For "
                        "libp2p use P2P_BOOTSTRAP (see docs/p2p.md) or mDNS discovery.")
        from networking.p2p.service import Libp2pNetwork
        from networking.p2p.settings import from_env
        _quiet_library(environ)
        settings = from_env(node_id, host, port, severe_threshold, environ)
        return Libp2pNetwork(settings, node, ledger)
    except Exception as error:
        # Deliberately no fallback to the unencrypted TCP transport.
        hint = ". Run: pip install -r requirements.txt" if isinstance(error, ImportError) else ""
        return DisabledNetwork(f"{type(error).__name__}: {error}{hint}")
