"""Simple multi-threaded TCP server for the Mini Redis-style cache (Stage 5)."""

import argparse
import signal
import socket
import threading

from cache import DEFAULT_CAPACITY, LRUCache
from persistence import load_cache, save_cache

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 6380
DEFAULT_PERSISTENCE_FILE = "cache_data.json"
DEFAULT_SAVE_INTERVAL = 30.0


class CacheServer:
    """TCP server speaking a newline-terminated text protocol.

    Supported commands:
      SET key value [ttl]  -> OK
      GET key              -> <value> or (nil)
      DELETE key           -> OK or (nil)
      STATS                -> keys=... capacity=... hits=... misses=... evictions=... expired=...
      EXIT                 -> BYE (closes the client connection)

    Invalid input returns: ERROR: <reason>
    """

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        capacity: int = DEFAULT_CAPACITY,
        cache: LRUCache | None = None,
        persistence_path: str | None = None,
        save_interval: float = DEFAULT_SAVE_INTERVAL,
    ):
        if save_interval <= 0:
            raise ValueError("save_interval must be a positive number of seconds")

        self.host = host
        self.port = port
        self.cache = cache if cache is not None else LRUCache(capacity=capacity)
        self.persistence_path = persistence_path
        self.save_interval = save_interval

        self._server_socket: socket.socket | None = None
        self._running = False
        self._client_threads: list[threading.Thread] = []

        # Persistence coordination: serialize saves so an older periodic
        # snapshot can never overwrite a newer shutdown snapshot.
        self._save_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._saver_thread: threading.Thread | None = None

    def start(self) -> None:
        """Load persisted state (if configured), bind socket, and start saver."""
        if self.persistence_path:
            _loaded, message = load_cache(self.cache, self.persistence_path)
            print(message)

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Allow quick restart on the same host/port after shutdown.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen()
        # Update self.port in case port=0 was passed (OS chooses a free port).
        self.port = sock.getsockname()[1]
        self._server_socket = sock
        self._running = True
        self._stop_event.clear()

        if self.persistence_path:
            self._saver_thread = threading.Thread(
                target=self._periodic_save_loop,
                daemon=True,
            )
            self._saver_thread.start()

    def serve_forever(self) -> None:
        """Accept incoming client connections, spawning one thread per client."""
        if self._server_socket is None:
            self.start()

        while self._running:
            try:
                client_sock, client_addr = self._server_socket.accept()
            except OSError:
                # Socket was closed by stop(); exit accept loop cleanly.
                if not self._running:
                    break
                raise

            thread = threading.Thread(
                target=self._handle_client,
                args=(client_sock, client_addr),
                daemon=True,
            )
            self._client_threads.append(thread)
            thread.start()

    def save_now(self) -> None:
        """Save the current cache state to disk if persistence is enabled."""
        if not self.persistence_path:
            return
        with self._save_lock:
            save_cache(self.cache, self.persistence_path)

    def stop(self) -> None:
        """Stop accepting connections, stop periodic saver, and save to disk."""
        was_running = self._running
        self._running = False
        self._stop_event.set()

        if self._server_socket is not None:
            try:
                self._server_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self._server_socket.close()
            except OSError:
                pass
            self._server_socket = None

        if self._saver_thread is not None:
            self._saver_thread.join(timeout=2)
            self._saver_thread = None

        # Perform a final save during graceful shutdown.
        if was_running and self.persistence_path:
            try:
                self.save_now()
            except OSError as exc:
                print(f"ERROR: Failed to save cache on shutdown: {exc}")

    def _periodic_save_loop(self) -> None:
        """Background thread that saves the cache every save_interval seconds."""
        # wait() returns True as soon as stop() sets _stop_event.
        while not self._stop_event.wait(self.save_interval):
            try:
                self.save_now()
            except OSError as exc:
                print(f"ERROR: Periodic save failed: {exc}")

    def process_command(self, line: str) -> tuple[str, bool]:
        """Parse and execute one command line.

        Returns (response_text, should_close_connection).
        """
        parts = line.strip().split()
        if not parts:
            return "ERROR: Empty command", False

        cmd = parts[0].upper()

        if cmd == "SET":
            return self._handle_set(parts[1:]), False

        if cmd == "GET":
            return self._handle_get(parts[1:]), False

        if cmd == "DELETE":
            return self._handle_delete(parts[1:]), False

        if cmd == "STATS":
            if len(parts) != 1:
                return "ERROR: Usage: STATS", False
            return self._format_stats(self.cache.stats()), False

        if cmd == "EXIT":
            if len(parts) != 1:
                return "ERROR: Usage: EXIT", False
            return "BYE", True

        return f"ERROR: Unknown command '{parts[0]}'", False

    def _handle_set(self, args: list[str]) -> str:
        """Handle SET key value [ttl]."""
        if len(args) not in (2, 3):
            return "ERROR: Usage: SET key value [ttl]"

        key, value = args[0], args[1]
        ttl = None

        if len(args) == 3:
            raw_ttl = args[2]
            try:
                ttl = float(raw_ttl)
            except ValueError:
                return f"ERROR: Invalid TTL '{raw_ttl}' (must be a positive number)"

        try:
            self.cache.put(key, value, ttl=ttl)
        except ValueError as exc:
            return f"ERROR: {exc}"

        return "OK"

    def _handle_get(self, args: list[str]) -> str:
        """Handle GET key."""
        if len(args) != 1:
            return "ERROR: Usage: GET key"

        value = self.cache.get(args[0])
        return "(nil)" if value is None else str(value)

    def _handle_delete(self, args: list[str]) -> str:
        """Handle DELETE key."""
        if len(args) != 1:
            return "ERROR: Usage: DELETE key"

        deleted = self.cache.delete(args[0])
        return "OK" if deleted else "(nil)"

    def _format_stats(self, stats: dict[str, int]) -> str:
        """Format cache stats as a single readable line."""
        return (
            f"keys={stats['keys']} "
            f"capacity={stats['capacity']} "
            f"hits={stats['hits']} "
            f"misses={stats['misses']} "
            f"evictions={stats['evictions']} "
            f"expired={stats['expired']}"
        )

    def _handle_client(self, client_sock: socket.socket, _client_addr) -> None:
        """Serve one connected client until EXIT or disconnect."""
        with client_sock:
            # makefile("rb") buffers incoming TCP bytes so each readline()
            # returns one full newline-terminated command.
            reader = client_sock.makefile("rb")
            with reader:
                while True:
                    try:
                        raw_line = reader.readline()
                    except OSError:
                        break

                    # Empty bytes means the client closed the connection.
                    if not raw_line:
                        break

                    try:
                        line = raw_line.decode("utf-8")
                    except UnicodeDecodeError:
                        response, should_close = "ERROR: Invalid UTF-8 encoding", False
                    else:
                        response, should_close = self.process_command(line)

                    try:
                        client_sock.sendall((response + "\n").encode("utf-8"))
                    except OSError:
                        break

                    if should_close:
                        break


def parse_args() -> argparse.Namespace:
    """Parse command-line options for the server."""
    parser = argparse.ArgumentParser(description="Mini Redis-style TCP Cache Server")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Bind address (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Port (default: {DEFAULT_PORT})")
    parser.add_argument(
        "--capacity",
        type=int,
        default=DEFAULT_CAPACITY,
        help=f"Maximum number of cached keys (default: {DEFAULT_CAPACITY})",
    )
    parser.add_argument(
        "--persistence-file",
        default=DEFAULT_PERSISTENCE_FILE,
        help=f"JSON file for persistence (default: {DEFAULT_PERSISTENCE_FILE})",
    )
    parser.add_argument(
        "--save-interval",
        type=float,
        default=DEFAULT_SAVE_INTERVAL,
        help=f"Seconds between periodic saves (default: {DEFAULT_SAVE_INTERVAL})",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    server = CacheServer(
        host=args.host,
        port=args.port,
        capacity=args.capacity,
        persistence_path=args.persistence_file,
        save_interval=args.save_interval,
    )

    def handle_shutdown_signal(_signum, _frame):
        print("\nShutting down server...")
        server.stop()

    signal.signal(signal.SIGINT, handle_shutdown_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, handle_shutdown_signal)

    server.start()
    print(
        f"Mini Redis cache server listening on {server.host}:{server.port} "
        f"(capacity={server.cache.capacity}, file={server.persistence_path}, "
        f"save_interval={server.save_interval}s)"
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...")
    finally:
        server.stop()


if __name__ == "__main__":
    main()
