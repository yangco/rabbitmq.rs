#!/usr/bin/env python
"""Routing — direct exchange routes by exact routing key.

https://www.rabbitmq.com/tutorials/tutorial-four-python

Run: python tests/tutorial_routing.py
"""
import pika, sys, threading, time

EX = 'direct_logs'

def _connect():
    return pika.BlockingConnection(pika.ConnectionParameters(host='127.0.0.1', port=5672, credentials=pika.PlainCredentials('guest', 'guest')))

def subscribe_timed(severities, duration=4):
    """Subscribe for `duration` seconds to the given routing keys."""
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EX, exchange_type='direct')
    result = ch.queue_declare(queue='', exclusive=True)
    qname = result.method.queue
    for sev in severities:
        ch.queue_bind(exchange=EX, queue=qname, routing_key=sev)

    got = []
    def callback(ch, method, properties, body):
        got.append((method.routing_key, body.decode()))
    ch.basic_consume(queue=qname, on_message_callback=callback, auto_ack=True)

    deadline = time.time() + duration
    while time.time() < deadline:
        conn.process_data_events(time_limit=0.5)
    conn.close()
    return got

def main():
    # Sub1: listens to 'error' only.
    # Sub2: listens to 'info', 'warning', 'error'.
    got1 = []
    got2 = []
    t1 = threading.Thread(target=lambda: got1.extend(subscribe_timed(['error'], 5)))
    t2 = threading.Thread(target=lambda: got2.extend(subscribe_timed(['info', 'warning', 'error'], 5)))
    t1.start(); t2.start()
    time.sleep(1)

    # Publisher sends to different routing keys.
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EX, exchange_type='direct')
    msgs = [
        ('error',   'Kernel panic'),
        ('warning', 'Disk 85% full'),
        ('info',    'User logged in'),
        ('error',   'DB connection lost'),
        ('info',    'Cache invalidated'),
    ]
    for sev, body in msgs:
        ch.basic_publish(exchange=EX, routing_key=sev, body=body.encode())
        print(f' [x] Sent [{sev}] {body}')
    conn.close()

    t1.join(); t2.join()

    print(f'\n=== Routing Result ===')
    print(f' Sub1 (error): {len(got1)} messages: {[m[1] for m in got1]}')
    print(f' Sub2 (info+warning+error): {len(got2)} messages: {[m[1] for m in got2]}')

    # Sub1 should get only error (2).
    # Sub2 should get all 5.
    ok = len(got1) == 2 and len(got2) == 5
    if ok:
        print('PASS: Sub1 got 2 errors, Sub2 got all 5')
        return 0
    else:
        print('FAIL')
        return 1

if __name__ == '__main__':
    sys.exit(main())
