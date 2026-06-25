#!/usr/bin/env python3
"""P1 pika smoke test.

Drives a real pika client through the AMQP 0-9-1 handshake against the Rust
broker: connect -> authenticate -> open a channel -> close. This is the
"line-protocol compatible with existing clients" acceptance check.

Not run by `cargo test` (depends on pika). Run manually:
    pip install pika
    # in another terminal:
    cargo run -p rabbit-server
    python tests/pika_smoke.py
"""
import sys
import pika

HOST = "127.0.0.1"
PORT = 5672


def main() -> int:
    try:
        params = pika.ConnectionParameters(
            host=HOST,
            port=PORT,
            credentials=pika.PlainCredentials("guest", "guest"),
            virtual_host="/",
            heartbeat=60,
            blocked_connection_timeout=30,
        )
        conn = pika.BlockingConnection(params)
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: connect/handshake failed: {exc}", file=sys.stderr)
        return 1

    try:
        ch = conn.channel()
        print("channel opened:", ch.channel_number)
        ch.close()
        conn.close()
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: channel lifecycle failed: {exc}", file=sys.stderr)
        return 1

    print("PASS: pika handshake + channel open + close")
    return 0


if __name__ == "__main__":
    sys.exit(main())
