#!/usr/bin/env python3
"""P5 pika smoke: publisher confirms + basic.qos prefetch.

Run manually:
    pip install pika
    cargo run -p rabbit-server
    python tests/pika_confirms_qos.py
"""
import sys
import pika

HOST = "127.0.0.1"
PORT = 5672


def _connect():
    params = pika.ConnectionParameters(
        host=HOST,
        port=PORT,
        credentials=pika.PlainCredentials("guest", "guest"),
        virtual_host="/",
        heartbeat=60,
    )
    return pika.BlockingConnection(params)


def test_confirms() -> bool:
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange="p5.cx", exchange_type="direct", durable=False)
    ch.queue_declare(queue="p5.cq", durable=False)
    ch.queue_bind(queue="p5.cq", exchange="p5.cx", routing_key="rk")
    ch.confirm_delivery()
    # Each publish should be confirmed (no exception).
    for i in range(3):
        ch.basic_publish(exchange="p5.cx", routing_key="rk", body=f"m{i}".encode())
    print("PASS: 3 publishes confirmed")
    ch.close()
    conn.close()
    return True


def test_prefetch() -> bool:
    conn = _connect()
    ch = conn.channel()
    ch.queue_declare(queue="p5.pq", durable=False)
    ch.basic_qos(prefetch_count=1)
    # Publish 2 first.
    ch.basic_publish(exchange="", routing_key="p5.pq", body=b"a")
    ch.basic_publish(exchange="", routing_key="p5.pq", body=b"b")

    got = []

    def on_msg(_ch, method, _props, body):
        got.append(body)
        # Ack after receiving; with prefetch=1 only one is outstanding at a time.
        ch.basic_ack(method.delivery_tag)
        if len(got) >= 2:
            ch.stop_consuming()

    ch.basic_consume(queue="p5.pq", on_message_callback=on_msg, auto_ack=False)
    ch.start_consuming()
    ch.close()
    conn.close()
    if got == [b"a", b"b"]:
        print("PASS: prefetch=1 flow control, both consumed + acked")
        return True
    print(f"FAIL: expected [b'a', b'b'], got {got}", file=sys.stderr)
    return False


def main() -> int:
    try:
        ok = test_confirms() and test_prefetch()
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
