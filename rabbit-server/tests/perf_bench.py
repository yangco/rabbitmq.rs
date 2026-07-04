#!/usr/bin/env python
"""Performance benchmark for rabbitmq.rs.

Measures:
1. Producer throughput (msgs/s) — persistent + transient
2. Consumer throughput (msgs/s)
3. Round-trip latency (publish → consume)
4. Fanout fan-out throughput (1 producer → N consumers)
5. Work-queue load balancing (competing consumers)

Usage:
    cargo run -p rabbit-server
    python tests/perf_bench.py
"""
import pika, sys, time, threading, statistics
from collections import defaultdict

HOST = '127.0.0.1'
PORT = 5672
CRED = pika.PlainCredentials('guest', 'guest')

def connect():
    return pika.BlockingConnection(
        pika.ConnectionParameters(host=HOST, port=PORT, credentials=CRED,
                                  heartbeat=60, blocked_connection_timeout=30))

def fmt(n):
    if n >= 1_000_000: return f'{n/1_000_000:.1f}M'
    if n >= 1_000: return f'{n/1_000:.1f}K'
    return f'{n:.0f}'

# ── 1. Producer throughput ──────────────────────────────────────────────────

def bench_producer(queue_name, count, body_size, persistent, label):
    """Publish `count` messages and measure throughput."""
    conn = connect()
    ch = conn.channel()
    ch.queue_declare(queue=queue_name, durable=persistent)
    # Purge old messages.
    ch.queue_purge(queue=queue_name)

    body = b'x' * body_size
    props = pika.BasicProperties(delivery_mode=2) if persistent else None

    start = time.perf_counter()
    for i in range(count):
        ch.basic_publish(exchange='', routing_key=queue_name, body=body, properties=props)
    elapsed = time.perf_counter() - start

    rate = count / elapsed if elapsed > 0 else 0
    print(f'  {label:45s} {fmt(rate):>8s} msg/s   {elapsed:.2f}s   {fmt(count*body_size/elapsed/1_048_576):>6s} MB/s')
    conn.close()
    return rate

# ── 2. Consumer throughput ─────────────────────────────────────────────────

def bench_consumer(queue_name, expected, timeout=30):
    """Consume `expected` messages and measure throughput."""
    conn = connect()
    ch = conn.channel()
    ch.basic_qos(prefetch_count=100)

    got = [0]
    start = [None]

    def callback(ch, method, properties, body):
        if got[0] == 0:
            start[0] = time.perf_counter()
        got[0] += 1
        ch.basic_ack(method.delivery_tag)
        if got[0] >= expected:
            ch.stop_consuming()

    ch.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=False)

    deadline = time.time() + timeout
    while got[0] < expected and time.time() < deadline:
        conn.process_data_events(time_limit=0.5)

    elapsed = time.perf_counter() - start[0] if start[0] else 1
    rate = got[0] / elapsed if elapsed > 0 else 0
    conn.close()
    return rate, got[0]

# ── 3. Round-trip latency ──────────────────────────────────────────────────

def bench_latency(queue_name, count=200):
    """Measure per-message publish→deliver latency."""
    conn = connect()
    ch = conn.channel()
    ch.queue_declare(queue=queue_name, durable=False)
    ch.queue_purge(queue=queue_name)

    latencies = []
    received = [0]

    def callback(ch, method, properties, body):
        ts = float(body.decode())
        latencies.append((time.perf_counter() - ts) * 1000)  # ms
        received[0] += 1
        ch.basic_ack(method.delivery_tag)
        if received[0] >= count:
            ch.stop_consuming()

    ch.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=False)

    # Publish in a separate thread.
    def producer():
        pconn = connect()
        pch = pconn.channel()
        for i in range(count):
            pch.basic_publish(exchange='', routing_key=queue_name,
                              body=f'{time.perf_counter()}'.encode())
        pconn.close()

    pt = threading.Thread(target=producer)
    pt.start()

    deadline = time.time() + 15
    while received[0] < count and time.time() < deadline:
        conn.process_data_events(time_limit=0.1)

    pt.join()
    conn.close()

    if latencies:
        avg = statistics.mean(latencies)
        p50 = statistics.median(latencies)
        p99 = sorted(latencies)[int(len(latencies) * 0.99)]
        print(f'  Latency ({len(latencies)} samples):')
        print(f'    avg: {avg:.2f} ms   p50: {p50:.2f} ms   p99: {p99:.2f} ms')
        return avg
    return None

# ── 4. Fanout fan-out ──────────────────────────────────────────────────────

def bench_fanout(num_consumers=3, count=5000):
    """1 producer → N consumers via fanout. Measures aggregate + per-consumer."""
    EX = 'perf_fanout'
    conn = connect()
    ch = conn.channel()
    ch.exchange_declare(exchange=EX, exchange_type='fanout')

    results = {}
    barriers = threading.Barrier(num_consumers + 1)

    def run_consumer(idx):
        c = connect()
        cc = c.channel()
        # Quorum-only broker rejects exclusive queues — use a named durable
        # queue per consumer + purge, then bind to the fanout exchange.
        qn = f'perf_fanout_c{idx}'
        cc.queue_declare(queue=qn, durable=True)
        cc.queue_purge(queue=qn)
        cc.queue_bind(exchange=EX, queue=qn)
        got = [0]
        start = [None]

        def cb(ch, method, props, body):
            if got[0] == 0:
                start[0] = time.perf_counter()
            got[0] += 1
            ch.basic_ack(method.delivery_tag)
            if got[0] >= count:
                ch.stop_consuming()

        cc.basic_qos(prefetch_count=100)
        cc.basic_consume(queue=qn, on_message_callback=cb, auto_ack=False)
        barriers.wait()  # all consumers ready

        deadline = time.time() + 30
        while got[0] < count and time.time() < deadline:
            c.process_data_events(time_limit=0.5)
        elapsed = time.perf_counter() - start[0] if start[0] else 1
        results[idx] = (got[0], got[0] / elapsed if elapsed > 0 else 0)
        c.close()

    threads = [threading.Thread(target=run_consumer, args=(i,)) for i in range(num_consumers)]
    for t in threads: t.start()
    barriers.wait()  # wait for consumers
    time.sleep(0.5)

    # Publish.
    start = time.perf_counter()
    for i in range(count):
        ch.basic_publish(exchange=EX, routing_key='', body=f'm{i}'.encode())
    pub_elapsed = time.perf_counter() - start

    for t in threads: t.join(timeout=30)
    conn.close()

    total_msgs = sum(v[0] for v in results.values())
    print(f'  Fanout ({num_consumers} consumers, {count} msgs):')
    print(f'    Producer: {fmt(count/pub_elapsed)} msg/s ({pub_elapsed:.2f}s)')
    for idx, (got, rate) in sorted(results.items()):
        print(f'    Consumer {idx}: {got}/{count} msgs  {fmt(rate)} msg/s')
    print(f'    Aggregate delivered: {fmt(total_msgs/count*count/pub_elapsed if pub_elapsed>0 else 0)} msg/s')

# ── 5. Work-queue load balancing ───────────────────────────────────────────

def bench_workqueue(num_workers=3, count=6000):
    """Competing consumers — measures distribution + throughput."""
    Q = 'perf_wq'
    conn = connect()
    ch = conn.channel()
    ch.queue_declare(queue=Q, durable=False)
    ch.queue_purge(queue=Q)

    results = {}
    barriers = threading.Barrier(num_workers + 1)

    def run_worker(idx):
        c = connect()
        cc = c.channel()
        cc.queue_declare(queue=Q, durable=False)
        cc.basic_qos(prefetch_count=50)
        got = [0]
        start = [None]

        def cb(ch, method, props, body):
            if got[0] == 0:
                start[0] = time.perf_counter()
            got[0] += 1
            ch.basic_ack(method.delivery_tag)
            if sum(r[0] for r in results.values()) + got[0] >= count:
                ch.stop_consuming()

        cc.basic_consume(queue=Q, on_message_callback=cb, auto_ack=False)
        barriers.wait()

        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                c.process_data_events(time_limit=0.3)
            except Exception:
                break
            if sum(r[0] for r in results.values()) >= count:
                break
        elapsed = time.perf_counter() - start[0] if start[0] else 1
        results[idx] = (got[0], got[0] / elapsed if elapsed > 0 else 0)
        c.close()

    threads = [threading.Thread(target=run_worker, args=(i,)) for i in range(num_workers)]
    for t in threads: t.start()
    barriers.wait()
    time.sleep(0.5)

    start = time.perf_counter()
    for i in range(count):
        ch.basic_publish(exchange='', routing_key=Q, body=f'job{i}'.encode())
    pub_elapsed = time.perf_counter() - start

    for t in threads: t.join(timeout=30)
    conn.close()

    total = sum(v[0] for v in results.values())
    print(f'  Work Queue ({num_workers} workers, {count} jobs):')
    print(f'    Producer: {fmt(count/pub_elapsed)} msg/s ({pub_elapsed:.2f}s)')
    for idx, (got, rate) in sorted(results.items()):
        pct = got / count * 100 if count > 0 else 0
        print(f'    Worker {idx}: {got} jobs ({pct:.1f}%)  {fmt(rate)} msg/s')
    print(f'    Total processed: {total}/{count}')

# ── Main ────────────────────────────────────────────────────────────────────

def main():
    print('=' * 70)
    print('  rabbitmq.rs Performance Benchmark')
    print('=' * 70)
    print()

    # 1. Producer throughput
    print('── 1. Producer Throughput ──')
    bench_producer('perf_t_1k',  5000,  64, persistent=False, label='Transient 64B, 5K msgs')
    bench_producer('perf_t_4k',  5000, 4096, persistent=False, label='Transient 4KB, 5K msgs')
    bench_producer('perf_p_1k',  3000,  64, persistent=True,  label='Persistent 64B, 3K msgs')
    bench_producer('perf_p_4k',  3000, 4096, persistent=True,  label='Persistent 4KB, 3K msgs')
    print()

    # 2. Consumer throughput
    print('── 2. Consumer Throughput ──')
    rate, got = bench_consumer('perf_t_1k', 5000)
    print(f'  Consume transient 64B: {fmt(rate)} msg/s  ({got} consumed)')
    rate, got = bench_consumer('perf_p_1k', 3000)
    print(f'  Consume persistent 64B: {fmt(rate)} msg/s  ({got} consumed)')
    print()

    # 3. Latency
    print('── 3. Round-trip Latency ──')
    bench_latency('perf_lat', 200)
    print()

    # 4. Fanout
    print('── 4. Fanout Fan-out ──')
    bench_fanout(num_consumers=3, count=3000)
    print()

    # 5. Work queue
    print('── 5. Work Queue Load Balancing ──')
    bench_workqueue(num_workers=3, count=3000)
    print()

    print('=' * 70)
    print('  Benchmark complete.')
    print('=' * 70)

if __name__ == '__main__':
    sys.exit(main())
