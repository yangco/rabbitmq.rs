#!/usr/bin/env python
"""Topics — topic exchange routes by pattern (* and #).

https://www.rabbitmq.com/tutorials/tutorial-five-python

Run: python tests/tutorial_topics.py
"""
import pika, sys, threading, time

EX = 'topic_logs'

def _connect():
    return pika.BlockingConnection(pika.ConnectionParameters(host='127.0.0.1', port=5672, credentials=pika.PlainCredentials('guest', 'guest')))

def subscribe_timed(patterns, duration=5):
    """Subscribe with routing-key patterns for `duration` seconds."""
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EX, exchange_type='topic')
    result = ch.queue_declare(queue='', exclusive=True)
    qname = result.method.queue
    for pat in patterns:
        ch.queue_bind(exchange=EX, queue=qname, routing_key=pat)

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
    # Sub1: "kern.*" → kernel messages at any facility.
    # Sub2: "*.critical" → critical messages at any facility.
    # Sub3: "#" → everything.
    got1 = []
    got2 = []
    got3 = []
    t1 = threading.Thread(target=lambda: got1.extend(subscribe_timed(['kern.*'], 6)))
    t2 = threading.Thread(target=lambda: got2.extend(subscribe_timed(['*.critical'], 6)))
    t3 = threading.Thread(target=lambda: got3.extend(subscribe_timed(['#'], 6)))
    t1.start(); t2.start(); t3.start()
    time.sleep(1)

    # Publisher sends to various routing keys.
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EX, exchange_type='topic')
    msgs = [
        ('kern.critical',  'Kernel critical error'),
        ('kern.info',       'Kernel info message'),
        ('auth.critical',   'Auth service critical'),
        ('cron.info',       'Cron job completed'),
        ('disk.warn',       'Disk warning'),
    ]
    for rk, body in msgs:
        ch.basic_publish(exchange=EX, routing_key=rk, body=body.encode())
        print(f' [x] Sent [{rk}] {body}')
    conn.close()

    t1.join(); t2.join(); t3.join()

    print(f'\n=== Topics Result ===')
    rks1 = [m[0] for m in got1]
    rks2 = [m[0] for m in got2]
    rks3 = [m[0] for m in got3]
    print(f' Sub1 (kern.*):      {len(got1)} messages: {rks1}')
    print(f' Sub2 (*.critical):  {len(got2)} messages: {rks2}')
    print(f' Sub3 (#):           {len(got3)} messages: {rks3}')

    # Expected:
    # kern.* → kern.critical, kern.info (2)
    # *.critical → kern.critical, auth.critical (2)
    # # → all 5
    ok = len(got1) == 2 and len(got2) == 2 and len(got3) == 5
    if ok:
        print('PASS: pattern matching correct')
        return 0
    else:
        print('FAIL')
        return 1

if __name__ == '__main__':
    sys.exit(main())
