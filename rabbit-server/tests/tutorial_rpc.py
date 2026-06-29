#!/usr/bin/env python
"""RPC — request/reply pattern using reply_to + correlation_id.

https://www.rabbitmq.com/tutorials/tutorial-six-python

Run: python tests/tutorial_rpc.py
"""
import pika, sys, threading, time, uuid, json

RPC_Q = 'rpc_queue'

def _connect():
    return pika.BlockingConnection(pika.ConnectionParameters(host='127.0.0.1', port=5672, credentials=pika.PlainCredentials('guest', 'guest')))

def fib(n):
    """Fibonacci — the classic RPC workload."""
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    return a

def rpc_server(duration=6):
    """Listen for RPC requests and reply with fib(n)."""
    conn = _connect()
    ch = conn.channel()
    ch.queue_declare(queue=RPC_Q, durable=False)

    processed = []
    def callback(ch, method, props, body):
        n = int(body)
        print(f' [server] RPC fib({n})')
        result = fib(n)
        processed.append((n, result))
        ch.basic_publish(
            exchange='',
            routing_key=props.reply_to,
            properties=pika.BasicProperties(correlation_id=props.correlation_id),
            body=str(result).encode(),
        )
        ch.basic_ack(method.delivery_tag)

    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue=RPC_Q, on_message_callback=callback, auto_ack=False)

    deadline = time.time() + duration
    while time.time() < deadline:
        conn.process_data_events(time_limit=0.5)
    conn.close()
    return processed

class RpcClient:
    def __init__(self):
        self.conn = _connect()
        self.ch = self.conn.channel()
        result = self.ch.queue_declare(queue='', exclusive=True)
        self.callback_q = result.method.queue
        self.responses = {}

        def on_response(ch, method, props, body):
            if props.correlation_id in self.responses:
                self.responses[props.correlation_id] = body.decode()
        self.ch.basic_consume(queue=self.callback_q, on_message_callback=on_response, auto_ack=True)

    def call(self, n):
        corr_id = str(uuid.uuid4())
        self.responses[corr_id] = None
        self.ch.basic_publish(
            exchange='',
            routing_key=RPC_Q,
            properties=pika.BasicProperties(
                reply_to=self.callback_q,
                correlation_id=corr_id,
            ),
            body=str(n).encode(),
        )
        # Wait for response.
        for _ in range(40):
            self.conn.process_data_events(time_limit=0.25)
            if self.responses[corr_id] is not None:
                return int(self.responses.pop(corr_id))
        return None

def main():
    # Start server in background.
    server_processed = []
    def run_server():
        server_processed.extend(rpc_server(8))
    server_thread = threading.Thread(target=run_server)
    server_thread.start()
    time.sleep(1)

    # Client makes several RPC calls.
    client = RpcClient()
    test_cases = [(10, 55), (20, 6765), (15, 610)]
    results = []
    all_ok = True
    for n, expected in test_cases:
        result = client.call(n)
        ok = result == expected
        all_ok = all_ok and ok
        print(f' [client] fib({n}) = {result} (expected {expected}) {"OK" if ok else "WRONG"}')
        results.append((n, result, expected))

    client.conn.close()
    server_thread.join()

    print(f'\n=== RPC Result ===')
    print(f' Server processed: {len(server_processed)} requests')
    print(f' Client got correct answers: {sum(1 for _, r, e in results if r == e)}/{len(results)}')

    if all_ok:
        print('PASS: all RPC calls returned correct fib values')
        return 0
    else:
        print('FAIL')
        return 1

if __name__ == '__main__':
    sys.exit(main())
