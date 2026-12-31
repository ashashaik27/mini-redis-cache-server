"""Interactive command-line client for the Mini Redis-style cache server."""

import argparse
import socket

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 6380


def run_client(host: str, port: int) -> None:
    """Connect to the cache server and run an interactive command loop."""
    with socket.create_connection((host, port)) as sock:
        reader = sock.makefile("r", encoding="utf-8", newline="\n")
        with reader:
            print(f"Connected to {host}:{port}. Type EXIT to quit.")
            while True:
                try:
                    command = input("mini-redis> ")
                except (EOFError, KeyboardInterrupt):
                    print()
                    break

                # Skip completely empty input locally so the prompt stays clean.
                if not command.strip():
                    continue

                try:
                    sock.sendall((command + "\n").encode("utf-8"))
                    response = reader.readline()
                except OSError as exc:
                    print(f"Connection error: {exc}")
                    break

                if not response:
                    print("Server closed the connection.")
                    break

                reply = response.rstrip("\r\n")
                print(reply)

                if command.strip().upper() == "EXIT" and reply == "BYE":
                    break


def parse_args() -> argparse.Namespace:
    """Parse command-line options for the client."""
    parser = argparse.ArgumentParser(description="CLI client for Mini Redis-style Cache Server")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Server host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Server port (default: {DEFAULT_PORT})")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    try:
        run_client(args.host, args.port)
    except ConnectionRefusedError:
        print(f"Could not connect to server at {args.host}:{args.port}. Is server.py running?")


if __name__ == "__main__":
    main()
