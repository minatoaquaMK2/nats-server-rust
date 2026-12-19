# SPDX-License-Identifier: Apache-2.0
"""Deterministic checks on the socket evidence accepted by the lab."""
import errno
import socket
import sys
import unittest

from lab import Cluster
from worker import occupied


class View:
    def __init__(self, local, remote, pid, sockets):
        self.ip = local.split(":")[0]
        self.pid = pid
        self.line = f"ESTAB 0 0 {local} {remote} {sockets}"

    def status(self, label):
        return {"pid": self.pid, "rc": None, "sockets": self.line}


class RouteProof(unittest.TestCase):
    def test_wait_for_both_socket_owners(self):
        source, target = "10.77.0.11:31000", "10.77.0.22:6222"
        a = View(source, target, 91, 'users:(("nats-server",pid=91,fd=13))')
        b = View(target, source, 92, "")
        self.assertFalse(Cluster.routes([a, b]))
        b.line += 'users:(("nats-server",pid=92,fd=17))'
        self.assertTrue(Cluster.routes([a, b]))
        b.pid = 93
        with self.assertRaises(AssertionError):
            Cluster.routes([a, b])

    def test_same_addresses_different_tcp_connections_are_not_a_pair(self):
        a = View("10.77.0.11:31000", "10.77.0.22:6222", 22, "pid=22,")
        b = View("10.77.0.22:6222", "10.77.0.11:31001", 33, "pid=33,")
        self.assertFalse(Cluster.routes([a, b]))


class OccupiedPort(unittest.TestCase):
    def test_immediate_rebind_after_active_close_still_excludes_a_listener(self):
        with socket.socket() as prior:
            prior.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            prior.bind(("127.0.0.1", 0))
            address = prior.getsockname()
            prior.listen(1)
            prior.settimeout(2)
            with socket.create_connection(address, timeout=2) as client:
                connection, _ = prior.accept()
                with connection:
                    connection.shutdown(socket.SHUT_WR)
                    self.assertEqual(client.recv(1), b"")
        # Reuse a closed endpoint immediately. A second live listener
        # must still fail even when both callers use SO_REUSEADDR.
        with occupied(address), socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            with self.assertRaises(OSError) as error:
                probe.bind(address)
            self.assertEqual(error.exception.errno, errno.EADDRINUSE)


if __name__ == "__main__":
    if sys.platform != "linux" or not __debug__:
        raise SystemExit(77)
    unittest.main()
