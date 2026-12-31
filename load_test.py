"""Multi-threaded TCP load test for the Mini Redis-style cache server (Stage 6)."""

import argparse
import math
import socket
import threading
import time

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 6380
DEFAULT_CLIENTS = 10
DEFAULT_REQUESTS = 200
DEFAULT_TIMEOUT = 5.0
DEFAULT_KEY_SPACE = 100


def _build_command(client_id: int, step: int, key_space: int) -> str:
    """Create a SET, GET, or DELETE command; each group of 3 shares one key."""
    group_index = step // 3
    key = f"load_k{(client_id * 31 + group_index) % key_space}"
    action = step % 3
    if action == 0:
        return f"SET {key} val_{client_id}_{group_index}"
    if action == 1:
        return f"GET {key}"
    return f"DELETE {key}"


def _run_client_worker(
    client_id: int,
    host: str,
    port: int,
    requests_per_client: int,
    timeout: float,
    key_space: int,
    results: dict,
    results_lock: threading.Lock,
) -> None:
    """Open one TCP connection and send requests_per_client commands."""
    completed = 0
    failed = 0
    sample_error = None

    try:
        sock = socket.create_connection((host, port), timeout=timeout)
        sock.settimeout(timeout)
    except OSError as exc:
        with results_lock:
            results["failed"] += requests_per_client
            if results["sample_error"] is None:
                results["sample_error"] = f"Connection failed: {exc}"
        return

    try:
        with sock:
            with sock.makefile("r", encoding="utf-8", newline="\n") as reader:
                for step in range(requests_per_client):
                    cmd = _build_command(client_id, step, key_space)
                    try:
                        sock.sendall((cmd + "\n").encode("utf-8"))
                        response = reader.readline()
                    except OSError as exc:
                        # Connection dropped or timed out; remaining requests fail.
                        failed += requests_per_client - step
                        sample_error = f"Request failed: {exc}"
                        break

                    if not response:
                        failed += requests_per_client - step
                        sample_error = "Server closed the connection unexpectedly"
                        break

                    reply = response.rstrip("\r\n")
                    if reply.startswith("ERROR:"):
                        failed += 1
                        if sample_error is None:
                            sample_error = f"Server error for '{cmd}': {reply}"
                    else:
                        completed += 1

                # Close gracefully without counting EXIT in the benchmark total.
                try:
                    sock.sendall(b"EXIT\n")
                    reader.readline()
                except OSError:
                    pass
    finally:
        with results_lock:
            results["completed"] += completed
            results["failed"] += failed
            if results["sample_error"] is None and sample_error is not None:
                results["sample_error"] = sample_error


def run_load_test(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    clients: int = DEFAULT_CLIENTS,
    requests_per_client: int = DEFAULT_REQUESTS,
    timeout: float = DEFAULT_TIMEOUT,
    key_space: int = DEFAULT_KEY_SPACE,
) -> dict:
    """Run concurrent client threads and return measured benchmark results."""
    results = {
        "completed": 0,
        "failed": 0,
        "sample_error": None,
    }
    results_lock = threading.Lock()

    threads = [
        threading.Thread(
            target=_run_client_worker,
            args=(
                client_id,
                host,
                port,
                requests_per_client,
                timeout,
                key_space,
                results,
                results_lock,
            ),
        )
        for client_id in range(clients)
    ]

    start_time = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - start_time

    rps = results["completed"] / elapsed if elapsed > 0 else 0.0

    return {
        "host": host,
        "port": port,
        "clients": clients,
        "requests_per_client": requests_per_client,
        "completed": results["completed"],
        "failed": results["failed"],
        "elapsed": elapsed,
        "rps": rps,
        "sample_error": results["sample_error"],
    }


def print_report(report: dict) -> None:
    """Print a clean, readable benchmark summary."""
    print("=== Mini Redis Cache Server Load Test Report ===")
    print(f"Target server        : {report['host']}:{report['port']}")
    print(f"Clients              : {report['clients']}")
    print(f"Requests per client  : {report['requests_per_client']}")
    print(f"Total completed      : {report['completed']}")
    print(f"Failed requests      : {report['failed']}")
    print(f"Total elapsed time   : {report['elapsed']:.4f} s")
    print(f"Requests per second  : {report['rps']:.2f} RPS")
    if report["sample_error"]:
        print(f"First error          : {report['sample_error']}")


def _positive_int(raw: str) -> int:
    value = int(raw)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return value


def _valid_port(raw: str) -> int:
    value = int(raw)
    if not (1 <= value <= 65535):
        raise argparse.ArgumentTypeError("must be between 1 and 65535")
    return value


def _positive_finite_float(raw: str) -> float:
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError("must be a positive finite number")
    return value


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run a multi-threaded TCP load test against the Mini Redis cache server."
    )
    parser.add_argument(
        "--host",
        default=DEFAULT_HOST,
        help=f"Server host address (default: {DEFAULT_HOST})",
    )
    parser.add_argument(
        "--port",
        type=_valid_port,
        default=DEFAULT_PORT,
        help=f"Server port number, 1-65535 (default: {DEFAULT_PORT})",
    )
    parser.add_argument(
        "--clients",
        type=_positive_int,
        default=DEFAULT_CLIENTS,
        help=f"Number of concurrent client threads (default: {DEFAULT_CLIENTS})",
    )
    parser.add_argument(
        "--requests",
        type=_positive_int,
        default=DEFAULT_REQUESTS,
        help=f"Number of requests sent by each client (default: {DEFAULT_REQUESTS})",
    )
    parser.add_argument(
        "--timeout",
        type=_positive_finite_float,
        default=DEFAULT_TIMEOUT,
        help=f"Socket connect/read timeout in seconds (default: {DEFAULT_TIMEOUT})",
    )
    parser.add_argument(
        "--key-space",
        type=_positive_int,
        default=DEFAULT_KEY_SPACE,
        help=f"Number of distinct keys cycled by clients (default: {DEFAULT_KEY_SPACE})",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    report = run_load_test(
        host=args.host,
        port=args.port,
        clients=args.clients,
        requests_per_client=args.requests,
        timeout=args.timeout,
        key_space=args.key_space,
    )
    print_report(report)


if __name__ == "__main__":
    main()
