#!/usr/bin/env python3
"""P2 pika messaging smoke test.

End-to-end messaging against the Rust broker: declare a direct exchange + queue
+ binding, publish, consume one message, ack. Verifies real-client wire
compatibility for the publish/consume/ack path.

Not run by `cargo test` (depends on pika). Run manually:
    pip install pika
    cargo run -p rabbit-server
    python tests/pika_messaging.py
"""
import sys
import pika

HOST = "127.0.0.1"
PORT = 5672


def main() -> int:
    params = pika.ConnectionParameters(
        host=HOST,
        port=PORT,
        credentials=pika.PlainCredentials("guest", "guest"),
        virtual_host="/",
        heartbeat=60,
    )
    try:
        conn = pika.BlockingConnection(params)
        ch = conn.channel()
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: connect/handshake failed: {exc}", file=sys.stderr)
        return 1

    try:
        ch.exchange_declare(exchange="pika.dx", exchange_type="direct", durable=False)
        ch.queue_declare(queue="pika.q", durable=False)
        ch.queue_bind(queue="pika.q", exchange="pika.dx", routing_key="rk")

        ch.basic_publish(
            exchange="pika.dx", routing_key="rk", body=b"hello-from-pika"
        )

        for method_frame, properties, body in ch.consume(
            queue="pika.q", inactivity_timeout=10, auto_ack=False
        ):
            if method_frame is None:
                print("FAIL: no message arrived within timeout", file=sys.stderr)
                return 1
            if body != b"hello-from-pika":
                print(f"FAIL: unexpected body {body!r}", file=sys.stderr)
                return 1
            ch.basic_ack(method_frame.delivery_tag)
            break

        # basic.get on an empty queue returns None.
        empty = ch.basic_get(queue="pika.q", auto_ack=True)
        if empty[0] is not None:
            print(f"FAIL: expected empty queue, got {empty}", file=sys.stderr)
            return 1

        ch.close()
        conn.close()
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: messaging failed: {exc}", file=sys.stderr)
        return 1

    print("PASS: pika direct exchange publish -> consume -> ack; basic.get empty")
    return 0


if __name__ == "__main__":
    sys.exit(main())
