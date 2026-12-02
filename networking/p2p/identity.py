"""Persistent Ed25519 identity; the libp2p Peer ID is derived from this key."""
from __future__ import annotations

import logging
import os
import stat
from pathlib import Path

from libp2p.crypto.ed25519 import create_new_key_pair
from libp2p.crypto.keys import KeyPair
from libp2p.crypto.serialization import deserialize_private_key
from libp2p.peer.id import ID

log = logging.getLogger("flowstate.p2p")


class IdentityError(RuntimeError):
    pass


def load_or_create_identity(path) -> KeyPair:
    """Return the key pair stored at ``path``, creating it on first run.

    A damaged key file is reported and never replaced automatically, because a
    silent replacement would change the Peer ID that neighbors trust.
    """
    path = Path(path)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        pair = create_new_key_pair()
        try:
            # O_EXCL + 0600: never overwrite, never readable by other users (POSIX).
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            return load_or_create_identity(path)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(pair.private_key.serialize())
        return pair
    try:
        private = deserialize_private_key(path.read_bytes())
        pair = KeyPair(private, private.get_public_key())
    except Exception as error:
        raise IdentityError(
            f"identity file {path} is unreadable or damaged ({error}); "
            "restore it from backup, or delete it to create a new Peer ID"
        ) from error
    if os.name == "posix" and stat.S_IMODE(path.stat().st_mode) & 0o077:
        log.warning("Tightening permissions on identity file %s", path)
        try:
            os.chmod(path, 0o600)
        except OSError as error:
            log.warning("Could not change permissions on %s: %s", path, error)
    return pair


def peer_id_of(pair: KeyPair) -> str:
    return str(ID.from_pubkey(pair.public_key))
