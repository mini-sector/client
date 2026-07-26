#!/usr/bin/env python3
"""Sends arbitrary-byte UDP datagrams to a local mini-sector-client instance.

Simulates the game emitting telemetry, for hand-testing the client against a
real (or mock) gateway. Sends datagrams at ~20Hz, most small, a few over
1KB, continuously until interrupted (Ctrl+C).

Usage:
    python scripts/send-test-udp.py [port]
"""

import socket
import sys
import time

DEFAULT_PORT = 20777
HZ = 120
LARGE_EVERY = 7  # every Nth datagram is >1KB


def build_payload(i: int) -> bytes:
    size = 1500 if i % LARGE_EVERY == 0 else 64
    # Arbitrary bytes; the client must forward these unmodified regardless of
    # content, so there's no need for them to look like real telemetry.
    return bytes((i + j) % 256 for j in range(size))


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_PORT
    addr = ("127.0.0.1", port)
    interval = 1.0 / HZ

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print(f"Sending datagrams to {addr[0]}:{addr[1]} at ~{HZ}Hz. Press Ctrl+C to stop...")
    i = 0
    try:
        while True:
            payload = build_payload(i)
            sock.sendto(payload, addr)
            print(f"  [{i + 1:>5}] sent {len(payload)} bytes")
            time.sleep(interval)
            i += 1
    except KeyboardInterrupt:
        print("\nStopped.")


if __name__ == "__main__":
    main()
