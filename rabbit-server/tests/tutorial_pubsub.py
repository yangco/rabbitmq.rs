#!/usr/bin/env python
"""Pub/Sub — fanout exchange broadcasts to all subscribers.

https://www.rabbitmq.com/tutorials/tutorial-three-python

Run: python tests/tutorial_pubsub.py
"""
import pika, sys, threading, time

EX = 'logs_fanout'

def _connect():
    return pika.BlockingConnection(pika.ConnectionParameters(host='127.0.0.1', port=5672, credentials=pika.PlainCredentials('guest', 'guest')))

def subscriber(name):
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EX, exchange_type='fanout')
    result = ch.queue_declare(queue='', exclusive=True)
    qname = result.method.queue
    ch.queue_bind(exchange=EX, queue=qname)

    got = []
    def callback(ch, method, properties, body):
        got.append(body.decode())
    ch.basic_consume(queue=qname, on_message_callback=callback, auto_ack=True)
    # Consume for a short window.
    ch.start_consuming()
    conn.close()
    return got  # unused — consumed in thread

def subscriber_timed(name, duration=3):
    """Subscribe for `duration` seconds, return received messages."""
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EX, exchange_type='fanout')
    result = ch.queue_declare(queue='', exclusive=True)
    qname = result.method.queue
    ch.queue_bind(exchange=EX, queue=qname)

    got = []
    def callback(ch, method, properties, body):
        got.append(body.decode())

    ch.basic_consume(queue=qname, on_message_callback=callback, auto_ack=True)
    deadline = time.time() + duration
    while time.time() < deadline:
        conn.process_data_events(time_limit=0.5)
    conn.close()
    return got

def main():
    # Start two subscribers.
    sub1 = threading.Thread(target=lambda: None)
    got1 = []
    got2 = []

    def run_sub(name, store, dur):
        store.extend(subscriber_timed(name, dur))

    t1 = threading.Thread(target=run_sub, args=('Sub1', got1, 5))
    t2 = threading.Thread(target=run_sub, args=('Sub2', got2, 5))
    t1.start(); t2.start()
    time.sleep(1)  # let subscribers bind

    # Publisher sends 5 messages.
    conn = _connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EX, exchange_type='fanout')
    for i in range(5):
        msg = f'log line {i}'
        ch.basic_publish(exchange=EX, routing_key='', body=msg.encode())
        print(f' [x] Sent "{msg}"')
    conn.close()

    t1.join(); t2.join()

    print(f'\n=== Pub/Sub Result ===')
    print(f' Sent: 5 messages to fanout')
    print(f' Sub1: {len(got1)} messages')
    print(f' Sub2: {len(got2)} messages')

    if len(got1) == 5 and len(got2) == 5:
        print('PASS: both subscribers received all 5 messages')
        return 0
    else:
        print(f'FAIL: expected 5/5, got {len(got1)}/{len(got2)}')
        return 1

if __name__ == '__main__':
    sys.exit(main())
