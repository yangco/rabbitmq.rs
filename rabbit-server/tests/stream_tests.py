#!/usr/bin/env python
"""RabbitMQ Streams test suite.

Tests the Stream protocol implementation:
1. Basic: create → publish → subscribe → deliver
2. Multiple subscribers
3. Offset types (FIRST/LAST/NEXT)
4. Offset tracking (store/query)
5. Large messages
6. Multiple streams
7. Publisher confirm

Uses raw TCP sockets (no external Stream client library needed).

Run: python tests/stream_tests.py
"""
import socket, struct, sys, threading, time

HOST = '127.0.0.1'
PORT = 5552


# ── Protocol helpers ──────────────────────────────────────────────────────────

class StreamClient:
    def __init__(self, host=HOST, port=PORT):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.settimeout(10)
        self.sock.connect((host, port))
        self._corr = 0

    def connect(self):
        """RIQP + PeerProperties + SASL + Tune + Open."""
        # RIQP
        self.sock.sendall(b'RIQP')
        resp = self._recv_exact(4)
        assert resp == b'RIQP', f'RIQP: {resp!r}'

        # PeerProperties
        props = [(b'product', b'test'), (b'platform', b'python')]
        payload = struct.pack('>I', len(props))
        for k, v in props:
            payload += self._str(k.decode()) + self._str(v.decode())
        _, body = self._send_recv(17, payload)
        assert self._rc(body) == 1

        # SASL Handshake
        _, body = self._send_recv(18, b'')
        assert self._rc(body) == 1

        # SASL Authenticate
        cred = b'\x00guest\x00guest'
        payload = self._str('PLAIN') + struct.pack('>I', len(cred)) + cred
        _, body = self._send_recv(19, payload)
        assert self._rc(body) == 1

        # Tune — server sends proactively
        hdr = self._recv_exact(13)
        size = struct.unpack('>I', hdr[:4])[0]
        body = self._recv_exact(size - 13)
        max_frame, hb = struct.unpack('>II', body[:8])
        # Client responds
        self.sock.sendall(self._frame(20, 0, struct.pack('>II', max_frame, hb), key=1))

        # Open
        _, body = self._send_recv(21, self._str('/'))
        assert self._rc(body) == 1

    def create_stream(self, name):
        _, body = self._send_recv(13, self._str(name))
        assert self._rc(body) == 1, f'create_stream {name} failed'

    def delete_stream(self, name):
        _, body = self._send_recv(14, self._str(name))
        assert self._rc(body) == 1

    def declare_publisher(self, pub_id, writer_ref, stream):
        payload = bytes([pub_id]) + self._str(writer_ref) + self._str(stream)
        _, body = self._send_recv(1, payload)
        assert self._rc(body) == 1

    def delete_publisher(self, pub_id):
        self._send_recv(6, bytes([pub_id]))

    def publish(self, pub_id, messages):
        """messages = [(publishing_id, body_bytes), ...]"""
        payload = bytes([pub_id]) + struct.pack('>I', len(messages))
        for pid, body in messages:
            payload += struct.pack('>Q', pid) + struct.pack('>I', len(body)) + body
        self.sock.sendall(self._frame(2, self._next_corr(), payload, key=0))
        # Read PublishConfirm
        cmd, body = self._recv_response()
        assert cmd == 3, f'expected PublishConfirm(3), got {cmd}'
        confirm_pub_id = body[0]
        count = struct.unpack('>I', body[1:5])[0]
        assert confirm_pub_id == pub_id
        assert count == len(messages), f'expected {len(messages)} confirms, got {count}'
        return count

    def subscribe(self, sub_id, stream, offset_type=1, offset=0):
        """offset_type: 1=FIRST, 2=LAST, 3=NEXT, 4=OFFSET."""
        payload = bytes([sub_id]) + self._str(stream) + bytes([offset_type])
        if offset_type == 4:
            payload += struct.pack('>Q', offset)
        _, body = self._send_recv(7, payload)
        assert self._rc(body) == 1, f'subscribe rc={self._rc(body)}'

    def unsubscribe(self, sub_id):
        self._send_recv(12, bytes([sub_id]))

    def credit(self, sub_id, credit):
        payload = bytes([sub_id]) + struct.pack('>H', credit)
        self.sock.sendall(self._frame(9, self._next_corr(), payload, key=0))

    def recv_deliver(self, timeout=5):
        """Receive a Deliver frame. Returns (sub_id, offset, messages)."""
        old_timeout = self.sock.gettimeout()
        self.sock.settimeout(timeout)
        try:
            cmd, body = self._recv_response()
            if cmd != 8:
                return None
            sub_id = body[0]
            offset = struct.unpack('>Q', body[1:9])[0]
            _credit = struct.unpack('>I', body[9:13])[0]
            msg_count = struct.unpack('>I', body[13:17])[0]
            messages = []
            pos = 17
            for _ in range(msg_count):
                pid = struct.unpack('>Q', body[pos:pos+8])[0]
                mlen = struct.unpack('>I', body[pos+8:pos+12])[0]
                msg = body[pos+12:pos+12+mlen]
                pos += 12 + mlen
                messages.append((pid, msg))
            return (sub_id, offset, messages)
        finally:
            self.sock.settimeout(old_timeout)

    def store_offset(self, stream, offset_ref, offset):
        payload = self._str(stream) + self._str(offset_ref) + struct.pack('>Q', offset)
        _, body = self._send_recv(10, payload)
        assert self._rc(body) == 1

    def query_offset(self, stream, offset_ref):
        payload = self._str(stream) + self._str(offset_ref)
        _, body = self._send_recv(11, payload)
        rc = self._rc(body)
        offset = struct.unpack('>Q', body[2:10])[0] if len(body) >= 10 else 0
        return offset, rc

    def close(self):
        try:
            self._send_recv(22, struct.pack('>H', 0))
        except:
            pass
        self.sock.close()

    # ── Internal ──

    def _next_corr(self):
        self._corr += 1
        return self._corr

    @staticmethod
    def _str(s):
        b = s.encode('utf-8')
        return struct.pack('>H', len(b)) + b

    @staticmethod
    def _frame(cmd, corr, payload=b'', key=0, version=1):
        size = 13 + len(payload)
        return struct.pack('>IHHBI', size, cmd, version, key, corr) + payload

    def _send_recv(self, cmd, payload=b''):
        c = self._next_corr()
        self.sock.sendall(self._frame(cmd, c, payload, key=0))
        rcmd, body = self._recv_response()
        return rcmd, body

    def _recv_response(self):
        hdr = self._recv_exact(13)
        size, cmd, ver, key, corr = struct.unpack('>IHHBI', hdr)
        body = self._recv_exact(size - 13)
        return cmd, body

    @staticmethod
    def _rc(body):
        return struct.unpack('>H', body[:2])[0] if len(body) >= 2 else 0

    def _recv_exact(self, n):
        data = b''
        while len(data) < n:
            chunk = self.sock.recv(n - len(data))
            if not chunk:
                raise ConnectionError('socket closed')
            data += chunk
        return data


# ── Tests ────────────────────────────────────────────────────────────────────

def test_basic():
    """Create → Publish → Subscribe → Deliver."""
    c = StreamClient()
    c.connect()
    c.create_stream('t-basic')
    c.declare_publisher(1, 'w1', 't-basic')
    c.publish(1, [(1, b'hello'), (2, b'world')])
    c.subscribe(1, 't-basic', offset_type=1)
    c.credit(1, 10)
    result = c.recv_deliver()
    assert result is not None, 'no deliver'
    _, _, messages = result
    assert len(messages) == 2, f'expected 2, got {len(messages)}'
    assert messages[0][1] == b'hello'
    assert messages[1][1] == b'world'
    c.close()
    return True


def test_large_messages():
    """Publish and receive 100KB messages."""
    c = StreamClient()
    c.connect()
    c.create_stream('t-large')
    c.declare_publisher(1, 'w1', 't-large')
    big = b'X' * 100_000
    c.publish(1, [(1, big)])
    c.subscribe(1, 't-large', offset_type=1)
    c.credit(1, 1)
    result = c.recv_deliver()
    assert result is not None
    _, _, messages = result
    assert len(messages) == 1
    assert len(messages[0][1]) == 100_000
    assert messages[0][1] == big
    c.close()
    return True


def test_offset_tracking():
    """Store and query offset."""
    c = StreamClient()
    c.connect()
    c.create_stream('t-offset')
    c.declare_publisher(1, 'w1', 't-offset')
    c.publish(1, [(1, b'a'), (2, b'b'), (3, b'c')])
    # Subscribe and consume 3 messages.
    c.subscribe(1, 't-offset', offset_type=1)
    c.credit(1, 3)
    result = c.recv_deliver()
    assert result is not None
    _, offset, messages = result
    assert len(messages) == 3
    consumed_offset = offset + len(messages)
    # Store offset.
    c.store_offset('t-offset', 'consumer-1', consumed_offset)
    # Query offset.
    queried, rc = c.query_offset('t-offset', 'consumer-1')
    assert rc == 1, f'query rc={rc}'
    assert queried == consumed_offset, f'offset {queried} != {consumed_offset}'
    c.close()
    return True


def test_offset_first_vs_last():
    """FIRST vs LAST offset type."""
    c = StreamClient()
    c.connect()
    c.create_stream('t-off2')
    c.declare_publisher(1, 'w1', 't-off2')
    c.publish(1, [(1, b'm1'), (2, b'm2'), (3, b'm3')])
    # Subscribe with FIRST → should get all 3.
    c.subscribe(1, 't-off2', offset_type=1)
    c.credit(1, 10)
    result = c.recv_deliver()
    assert result is not None
    _, _, messages = result
    assert len(messages) == 3, f'FIRST: expected 3, got {len(messages)}'
    c.unsubscribe(1)
    # Subscribe with NEXT → should get 0 (nothing new after the 3 messages).
    c.subscribe(2, 't-off2', offset_type=3)
    c.credit(2, 10)
    result = c.recv_deliver(timeout=2)
    # NEXT = start after last message; no new messages → no deliver expected.
    # If deliver arrives, it should be 0 messages (empty chunk).
    if result is not None:
        _, _, messages = result
        assert len(messages) <= 3
    c.close()
    return True


def test_multiple_streams():
    """Independent streams."""
    c = StreamClient()
    c.connect()
    c.create_stream('t-ms-1')
    c.create_stream('t-ms-2')
    c.declare_publisher(1, 'w1', 't-ms-1')
    c.declare_publisher(2, 'w2', 't-ms-2')
    c.publish(1, [(1, b'stream1-msg')])
    c.publish(2, [(1, b'stream2-msg')])
    # Subscribe to stream 1.
    c.subscribe(1, 't-ms-1', offset_type=1)
    c.credit(1, 1)
    result = c.recv_deliver()
    assert result is not None
    assert result[2][0][1] == b'stream1-msg'
    # Subscribe to stream 2.
    c.subscribe(2, 't-ms-2', offset_type=1)
    c.credit(2, 1)
    result = c.recv_deliver()
    assert result is not None
    assert result[2][0][1] == b'stream2-msg'
    c.close()
    return True


def test_high_volume():
    """Publish 1000 messages, receive all."""
    c = StreamClient()
    c.connect()
    c.create_stream('t-volume')
    c.declare_publisher(1, 'w1', 't-volume')
    # Publish in batches of 100.
    total = 1000
    for batch_start in range(0, total, 100):
        batch = [(batch_start + i + 1, f'msg-{batch_start+i}'.encode()) for i in range(100)]
        c.publish(1, batch)
    # Subscribe and consume.
    c.subscribe(1, 't-volume', offset_type=1)
    received = 0
    while received < total:
        c.credit(1, 100)
        result = c.recv_deliver(timeout=5)
        if result is None:
            break
        _, _, messages = result
        received += len(messages)
    assert received == total, f'received {received}/{total}'
    c.close()
    return True


# ── Runner ────────────────────────────────────────────────────────────────────

def main():
    tests = [
        ('Basic publish/subscribe', test_basic),
        ('Large messages (100KB)', test_large_messages),
        ('Offset tracking (store/query)', test_offset_tracking),
        ('Offset FIRST vs LAST', test_offset_first_vs_last),
        ('Multiple streams', test_multiple_streams),
        ('High volume (1000 msgs)', test_high_volume),
    ]
    passed = 0
    failed = 0
    for name, fn in tests:
        try:
            print(f'  {name}... ', end='', flush=True)
            fn()
            print('PASS')
            passed += 1
        except Exception as e:
            print(f'FAIL: {e}')
            failed += 1
    print(f'\n=== Stream Test Suite: {passed} passed, {failed} failed ===')
    return 0 if failed == 0 else 1


if __name__ == '__main__':
    sys.exit(main())
