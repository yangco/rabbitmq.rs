#!/usr/bin/env python
"""RabbitMQ Streams test using the `rstream` Python library.

Tests the real client SDK against rabbitmq.rs Stream implementation.
rstream is async — uses asyncio.

Run: python tests/stream_rstream.py
"""
import sys, asyncio
import rstream

HOST = '127.0.0.1'
PORT = 5552


async def test_basic():
    """Create stream, publish, subscribe, consume."""
    STREAM = 'rstream-basic'
    producer = rstream.Producer(host=HOST, port=PORT, username='guest', password='guest')
    await producer.create_stream(STREAM)
    print(f' [x] Stream "{STREAM}" created')

    for i in range(5):
        await producer.send(stream=STREAM, publisher_name='p1',
                            message=f'message-{i}'.encode())
    print(' [x] Published 5 messages')

    received = []
    consumer = rstream.Consumer(host=HOST, port=PORT, username='guest', password='guest')

    def on_message(msg, ctx):
        received.append((ctx.offset, msg))

    await consumer.subscribe(
        stream=STREAM, callback=on_message,
        offset_specification=rstream.ConsumerOffsetSpecification(
            rstream.OffsetType.FIRST),
        initial_credit=10,
    )

    deadline = __import__('time').time() + 5
    while len(received) < 5 and __import__('time').time() < deadline:
        await asyncio.sleep(0.1)

    print(f' [x] Received {len(received)}/5 messages')
    for offset, body in received:
        print(f'   offset={offset}: {body}')

    assert len(received) == 5, f'expected 5, got {len(received)}'
    assert received[0][1] == b'message-0'
    assert received[4][1] == b'message-4'

    await consumer.close()
    await producer.delete_stream(STREAM)
    await producer.close()
    return True


async def test_offset_tracking():
    """Store and query offset."""
    STREAM = 'rstream-offset'
    producer = rstream.Producer(host=HOST, port=PORT, username='guest', password='guest')
    await producer.create_stream(STREAM)

    for i in range(3):
        await producer.send(stream=STREAM, publisher_name='p1',
                            message=f'msg-{i}'.encode())

    received = []
    consumer = rstream.Consumer(host=HOST, port=PORT, username='guest', password='guest')

    async def cb(msg, ctx):
        received.append(msg)
        # store_offset is async and must be awaited, otherwise the StoreOffset
        # frame is never sent (the coroutine would be silently dropped).
        await consumer.store_offset(stream=STREAM, subscriber_name='c1',
                                    offset=ctx.offset + 1)

    await consumer.subscribe(
        stream=STREAM, callback=cb,
        offset_specification=rstream.ConsumerOffsetSpecification(rstream.OffsetType.FIRST),
        initial_credit=10,
    )

    import time
    deadline = time.time() + 5
    while len(received) < 3 and time.time() < deadline:
        await asyncio.sleep(0.1)

    print(f' [x] Consumed {len(received)} messages')

    # Query stored offset.
    offset = await consumer.query_offset(stream=STREAM, subscriber_name='c1')
    print(f' [x] Stored offset: {offset}')
    assert offset > 0, f'offset should be > 0, got {offset}'

    await consumer.close()
    await producer.delete_stream(STREAM)
    await producer.close()
    return True


async def test_large_messages():
    """Publish and consume 1MB messages."""
    STREAM = 'rstream-large'
    producer = rstream.Producer(host=HOST, port=PORT, username='guest', password='guest')
    await producer.create_stream(STREAM)

    big = b'Z' * 1_000_000  # 1MB
    await producer.send_wait(stream=STREAM, publisher_name='p1', message=big, timeout=10)
    print(' [x] Published 1MB message')

    received = []
    consumer = rstream.Consumer(host=HOST, port=PORT, username='guest', password='guest')

    def cb(msg, ctx):
        received.append(msg)

    await consumer.subscribe(
        stream=STREAM, callback=cb,
        offset_specification=rstream.ConsumerOffsetSpecification(rstream.OffsetType.FIRST),
        initial_credit=1,
    )

    import time
    deadline = time.time() + 5
    while len(received) < 1 and time.time() < deadline:
        await asyncio.sleep(0.1)

    assert len(received) >= 1, f'expected >= 1, got {len(received)}'
    assert len(received[0]) == 1_000_000
    print(f' [x] Received 1MB message OK')

    await consumer.close()
    await producer.delete_stream(STREAM)
    await producer.close()
    return True


async def test_high_volume():
    """Publish 500 messages, consume all."""
    STREAM = 'rstream-volume'
    producer = rstream.Producer(host=HOST, port=PORT, username='guest', password='guest')
    await producer.create_stream(STREAM)

    count = 500
    for i in range(count):
        await producer.send(stream=STREAM, publisher_name='p1',
                            message=f'vol-{i:04d}'.encode())
    print(f' [x] Published {count} messages')

    received = []
    consumer = rstream.Consumer(host=HOST, port=PORT, username='guest', password='guest')

    def cb(msg, ctx):
        received.append(msg)

    await consumer.subscribe(
        stream=STREAM, callback=cb,
        offset_specification=rstream.ConsumerOffsetSpecification(rstream.OffsetType.FIRST),
        initial_credit=100,
    )

    import time
    deadline = time.time() + 15
    while len(received) < count and time.time() < deadline:
        await asyncio.sleep(0.5)

    print(f' [x] Received {len(received)}/{count} messages')
    assert len(received) == count, f'expected {count}, got {len(received)}'

    await consumer.close()
    await producer.delete_stream(STREAM)
    await producer.close()
    return True


async def main_async():
    tests = [
        ('Basic publish/subscribe', test_basic),
        ('Offset tracking', test_offset_tracking),
        ('Large 1MB messages', test_large_messages),
        ('High volume 500 msgs', test_high_volume),
    ]
    passed = 0
    failed = 0
    for name, fn in tests:
        try:
            print(f'\n=== {name} (rstream) ===')
            await fn()
            print('  PASS')
            passed += 1
        except Exception as e:
            print(f'  FAIL: {e}')
            import traceback; traceback.print_exc()
            failed += 1
    print(f'\n=== rstream Test Suite: {passed} passed, {failed} failed ===')
    return 0 if failed == 0 else 1


def main():
    return asyncio.run(main_async())


if __name__ == '__main__':
    sys.exit(main())
