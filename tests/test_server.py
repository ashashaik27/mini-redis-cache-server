"""Integration tests for the TCP server using real sockets (Stage 3)."""

import socket
import threading
import time
import unittest

from server import CacheServer, DEFAULT_HOST, DEFAULT_PORT


class TestCacheServerIntegration(unittest.TestCase):
    def setUp(self):
        # port=0 asks the OS for an unused local port so tests never collide.
        self.server = CacheServer(host="127.0.0.1", port=0, capacity=10)
        self.server.start()
        self.server_thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.server_thread.start()

    def tearDown(self):
        self.server.stop()
        self.server_thread.join(timeout=2)

    def _connect(self):
        sock = socket.create_connection((self.server.host, self.server.port), timeout=2)
        reader = sock.makefile("rb")
        return sock, reader

    def _send(self, sock, reader, command: str) -> str:
        sock.sendall((command + "\n").encode("utf-8"))
        return reader.readline().decode("utf-8").rstrip("\r\n")

    def test_default_host_and_port_constants(self):
        self.assertEqual(DEFAULT_HOST, "127.0.0.1")
        self.assertEqual(DEFAULT_PORT, 6380)

    def test_set_get_delete_stats_and_exit(self):
        sock, reader = self._connect()
        try:
            self.assertEqual(self._send(sock, reader, "SET name alice"), "OK")
            self.assertEqual(self._send(sock, reader, "GET name"), "alice")
            self.assertEqual(self._send(sock, reader, "GET unknown"), "(nil)")

            # Commands are case-insensitive.
            self.assertEqual(self._send(sock, reader, "set city delhi"), "OK")
            self.assertEqual(self._send(sock, reader, "get city"), "delhi")

            stats = self._send(sock, reader, "STATS")
            self.assertEqual(
                stats,
                "keys=2 capacity=10 hits=2 misses=1 evictions=0 expired=0",
            )

            self.assertEqual(self._send(sock, reader, "DELETE name"), "OK")
            self.assertEqual(self._send(sock, reader, "GET name"), "(nil)")
            self.assertEqual(self._send(sock, reader, "DELETE name"), "(nil)")

            self.assertEqual(self._send(sock, reader, "EXIT"), "BYE")
            # Server should close the socket right after sending BYE.
            self.assertEqual(reader.readline(), b"")
        finally:
            reader.close()
            sock.close()

    def test_set_with_ttl_expires_over_tcp(self):
        sock, reader = self._connect()
        try:
            self.assertEqual(self._send(sock, reader, "SET token xyz 0.08"), "OK")
            self.assertEqual(self._send(sock, reader, "GET token"), "xyz")
            time.sleep(0.12)
            self.assertEqual(self._send(sock, reader, "GET token"), "(nil)")
            stats = self._send(sock, reader, "STATS")
            self.assertIn("expired=1", stats)
            self.assertEqual(self._send(sock, reader, "EXIT"), "BYE")
        finally:
            reader.close()
            sock.close()

    def test_malformed_commands_and_invalid_ttls(self):
        sock, reader = self._connect()
        try:
            cases = [
                ("", "ERROR: Empty command"),
                ("   ", "ERROR: Empty command"),
                ("PING", "ERROR: Unknown command 'PING'"),
                ("SET", "ERROR: Usage: SET key value [ttl]"),
                ("SET onlykey", "ERROR: Usage: SET key value [ttl]"),
                ("SET a b 10 extra", "ERROR: Usage: SET key value [ttl]"),
                ("SET a b abc", "ERROR: Invalid TTL 'abc' (must be a positive number)"),
                ("SET a b 0", "ERROR: ttl must be a positive finite number of seconds"),
                ("SET a b -5", "ERROR: ttl must be a positive finite number of seconds"),
                ("SET a b inf", "ERROR: ttl must be a positive finite number of seconds"),
                ("SET a b nan", "ERROR: ttl must be a positive finite number of seconds"),
                ("GET", "ERROR: Usage: GET key"),
                ("GET a b", "ERROR: Usage: GET key"),
                ("DELETE", "ERROR: Usage: DELETE key"),
                ("DELETE a b", "ERROR: Usage: DELETE key"),
                ("STATS extra", "ERROR: Usage: STATS"),
                ("EXIT now", "ERROR: Usage: EXIT"),
            ]

            for command, expected in cases:
                with self.subTest(command=command):
                    self.assertEqual(self._send(sock, reader, command), expected)

            # Connection should remain usable after errors.
            self.assertEqual(self._send(sock, reader, "SET ok yes"), "OK")
            self.assertEqual(self._send(sock, reader, "GET ok"), "yes")
            self.assertEqual(self._send(sock, reader, "EXIT"), "BYE")
        finally:
            reader.close()
            sock.close()

    def test_fragmented_command_and_invalid_utf8(self):
        sock, reader = self._connect()
        try:
            # Send a single command split across two TCP writes.
            sock.sendall(b"SET split ")
            time.sleep(0.02)
            sock.sendall(b"value\n")
            self.assertEqual(reader.readline().decode("utf-8").rstrip("\r\n"), "OK")
            self.assertEqual(self._send(sock, reader, "GET split"), "value")

            # Send invalid UTF-8 bytes and verify server replies with an error
            # instead of crashing the client handler thread.
            sock.sendall(b"\xff\xfe\n")
            self.assertEqual(
                reader.readline().decode("utf-8").rstrip("\r\n"),
                "ERROR: Invalid UTF-8 encoding",
            )
            self.assertEqual(self._send(sock, reader, "GET split"), "value")
            self.assertEqual(self._send(sock, reader, "EXIT"), "BYE")
        finally:
            reader.close()
            sock.close()

    def test_multiple_sequential_clients_share_cache_state(self):
        sock1, reader1 = self._connect()
        try:
            self.assertEqual(self._send(sock1, reader1, "SET shared hello"), "OK")
            self.assertEqual(self._send(sock1, reader1, "EXIT"), "BYE")
        finally:
            reader1.close()
            sock1.close()

        sock2, reader2 = self._connect()
        try:
            self.assertEqual(self._send(sock2, reader2, "GET shared"), "hello")
            self.assertEqual(self._send(sock2, reader2, "EXIT"), "BYE")
        finally:
            reader2.close()
            sock2.close()


if __name__ == "__main__":
    unittest.main()
