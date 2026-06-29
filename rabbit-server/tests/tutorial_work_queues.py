#!/usr/bin/env python
"""Work Queues — one producer dispatches tasks to multiple competing workers.

https://www.rabbitmq.com/tutorials/tutorial-two-python

Run: python tests/tutorial_work_queues.py
"""
import pika, sys, time

Q = 'task_queue'

def producer():
    conn = _connect()
    ch = conn.channel()
    ch.queue_declare(queue=Q, durable=True)
    for i in range(10):
        msg = f'Task {i} {"." * (i % 4)}'
        ch.basic_publish(exchange='', routing_key=Q, body=msg.encode(),
                          properties=pika.BasicProperties(delivery_mode=2))
        print(f' [x] Sent {msg}')
    conn.close()

def worker_timed(name, duration=5):
    """Consume tasks for `duration` seconds with prefetch=1."""
    conn = _connect()
    ch = conn.channel()
    ch.queue_declare(queue=Q, durable=True)
    ch.basic_qos(prefetch_count=1)

    got = []
    def callback(ch, method, properties, body):
        print(f' [{name}] Received {body.decode()}')
        got.append(body.decode())
        time.sleep(body.count(b'.') * 0.1)  # simulate work
        ch.basic_ack(method.delivery_tag)

    ch.basic_consume(queue=Q, on_message_callback=callback, auto_ack=False)
    deadline = time.time() + duration
    while time.time() < deadline:
        conn.process_data_events(time_limit=0.5)
    conn.close()
    return got

def _connect():
    return pika.BlockingConnection(pika.ConnectionParameters(host='127.0.0.1', port=5672, credentials=pika.PlainCredentials('guest', 'guest')))

def main():
    import threading

    # Two workers compete for tasks.
    results = {}
    def run_worker(name):
        results[name] = worker_timed(name, 6)

    t1 = threading.Thread(target=run_worker, args=('W1',))
    t2 = threading.Thread(target=run_worker, args=('W2',))
    t1.start(); t2.start()
    time.sleep(1)  # let workers bind

    # Producer sends 10 tasks.
    producer()

    t1.join(timeout=15); t2.join(timeout=15)

    total = sum(len(v) for v in results.values())
    union = set()
    for v in results.values():
        union.update(v)
    overlap = total - len(union)

    print(f'\n=== Work Queues Result ===')
    print(f' Sent: 10 tasks')
    for name, msgs in results.items():
        print(f' {name}: {len(msgs)} tasks: {msgs}')
    print(f' Total processed: {total}')
    print(f' Overlap (should be 0): {overlap}')

    if total >= 10 and overlap == 0:
        print('PASS: all tasks processed, no overlap')
        return 0
    else:
        print('FAIL')
        return 1

if __name__ == '__main__':
    sys.exit(main())
