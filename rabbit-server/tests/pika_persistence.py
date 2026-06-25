#!/usr/bin/env python3
"""P4 pika persistence smoke test.

Verify durable metadata + persistent messages survive a broker restart, using
two broker runs against the same data dir.

Run manually:
    pip install pika
    $env:RABBITMQ_RS_DATA=".\pika-persist-data"
    # Run 1 (publisher): start broker, run this script with `publish`, stop broker.
    cargo run -p rabbit-server
    python tests/pika_persistence.py publish
    # (stop the broker)
    # Run 2 (consumer): restart broker on the same data dir, run `consume`.
    cargo run -p rabbit-server
    python tests/pika_persistence.py consume
"""
import sys
import pika

HOST = "127.0.0.1"
PORT = 5672
EXCHANGE = "pika.persist.dx"
QUEUE = "pika.persist.dq"
KEY = "rk"
BODIES = [b"persist-1", b"persist-2", b"persist-3"]


def _connect():
    params = pika.ConnectionParameters(
        host=HOST,
        port=PORT,
        credentials=pika.PlainCredentials("guest", "guest"),
        virtual_host="/",
        heartbeat=60,
    )
    return pika.BlockingConnection(params)


def publish() -> int:
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EXCHANGE, exchange_type="direct", durable=True)
    ch.queue_declare(queue=QUEUE, durable=True)
    ch.queue_bind(queue=QUEUE, exchange=EXCHANGE, routing_key=KEY)
    for b in BODIES:
        ch.basic_publish(
            exchange=EXCHANGE,
            routing_key=KEY,
            body=b,
            properties=pika.BasicProperties(delivery_mode=2),  # persistent
        )
    print(f"published {len(BODIES)} persistent messages; stop the broker now, then restart + run `consume`")
    ch.close()
    conn.close()
    return 0


def consume() -> int:
    conn = _connect()
    ch = conn.channel()
    got = []
    # Drain whatever is recovered.
    while True:
        method_frame, _props, body = ch.basic_get(queue=QUEUE, auto_ack=True)
        if method_frame is None:
            break
        got.append(body)
    print(f"recovered {len(got)} messages after restart: {got}")
    expected = list(BODIES)
    ok = got == expected
    ch.close()
    conn.close()
    if not ok:
        print(f"FAIL: expected {expected}, got {got}", file=sys.stderr)
        return 1
    print("PASS: persistent messages survived restart in order")
    return 0


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "consume"
    if mode == "publish":
        sys.exit(publish())
    elif mode == "consume":
        sys.exit(consume())
    else:
        print(f"usage: {sys.argv[0]} publish|consume", file=sys.stderr)
        sys.exit(2)
