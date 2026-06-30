#!/usr/bin/env python
"""RabbitMQ Streams test suite — raw TCP socket speaking the REAL Stream
protocol (same wire format rstream / rabbitmq-stream-java-client use).

Frame envelope:   [size:4 BE] [key:2 BE] [version:2 BE] [payload]
  - size = bytes AFTER the size field (= 2 + 2 + len(payload))
  - key  = bit 15 = response flag (1=reply, 0=request/async); bits 0..14 = cmd id
  - payload's first field is correlation_id:u32 for commands that carry one

Tests:
1. Basic: create → publish → subscribe → deliver
2. Large messages (100KB)
3. Offset tracking (store/query)
4. Offset FIRST vs NEXT
5. Multiple streams
6. High volume (1000 msgs)

Run: python tests/stream_tests.py
"""
import socket, struct, sys

HOST = '127.0.0.1'
PORT = 5552

RESPONSE_FLAG = 0x8000


# ── Protocol helpers ──────────────────────────────────────────────────────────

def _write_str(s):
    b = s.encode('utf-8')
    return struct.pack('>H', len(b)) + b


def _write_props(props):
    out = struct.pack('>I', len(props))
    for k, v in props:
        out += _write_str(k) + _write_str(v)
    return out


class StreamClient:
    def __init__(self, host=HOST, port=PORT):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.settimeout(10)
        self.sock.connect((host, port))
        self._corr = 0

    def connect(self):
        """PeerProperties → SASL → Tune → Open. (No RIQP — raw frame mode.)"""
        # PeerProperties (cmd 17): corr + props. Response: corr + rc + props.
        _, body = self._send_recv(17, _write_props([('product', 'test'), ('platform', 'python')]))
        assert self._rc(body) == 1

        # SASL Handshake (cmd 18): corr only.
        _, body = self._send_recv(18)
        assert self._rc(body) == 1

        # SASL Authenticate (cmd 19): corr + mechanism + credentials.
        cred = b'\x00guest\x00guest'
        payload = _write_str('PLAIN') + struct.pack('>I', len(cred)) + cred
        self.sock.sendall(self._request(19, payload))
        cmd, _, body = self._recv_frame()
        assert cmd == 19 and self._rc(body[4:]) == 1  # skip corr for rc

        # Tune (cmd 20) — async notification (no corr). Read server's, echo back.
        cmd, _, body = self._recv_frame()
        assert cmd == 20, f'expected Tune(20), got {cmd}'
        max_frame, hb = struct.unpack('>ii', body[:8])
        self.sock.sendall(self._async_frame(20, struct.pack('>ii', max_frame, hb)))

        # Open (cmd 21): corr + vhost.
        _, body = self._send_recv(21, _write_str('/'))
        assert self._rc(body) == 1

    def create_stream(self, name):
        # corr + stream:str + args(list[Property]).
        _, body = self._send_recv(13, _write_str(name) + _write_props([]))
        assert self._rc(body) == 1, f'create_stream {name} failed'

    def delete_stream(self, name):
        _, body = self._send_recv(14, _write_str(name))
        assert self._rc(body) == 1

    def try_delete_stream(self, name):
        """Delete a stream, ignoring errors if it does not exist."""
        try:
            self._send_recv(14, _write_str(name))
        except Exception:
            pass

    def declare_publisher(self, pub_id, writer_ref, stream):
        # corr + publisher_id:u8 + reference:str + stream:str.
        payload = bytes([pub_id]) + _write_str(writer_ref) + _write_str(stream)
        _, body = self._send_recv(1, payload)
        assert self._rc(body) == 1

    def delete_publisher(self, pub_id):
        # corr + publisher_id:u8.
        self._send_recv(6, bytes([pub_id]))

    def publish(self, pub_id, messages):
        """messages = [(publishing_id, body_bytes), ...]. No correlation_id.
        Returns the number of confirmed publishing ids."""
        payload = bytes([pub_id]) + struct.pack('>I', len(messages))
        for pid, body in messages:
            payload += struct.pack('>Q', pid) + struct.pack('>I', len(body)) + body
        self.sock.sendall(self._async_frame(2, payload))
        cmd, _, body = self._recv_frame()
        assert cmd == 3, f'expected PublishConfirm(3), got {cmd}'
        confirm_pub_id = body[0]
        count = struct.unpack('>I', body[1:5])[0]
        assert confirm_pub_id == pub_id
        assert count == len(messages), f'expected {len(messages)} confirms, got {count}'
        return count

    def subscribe(self, sub_id, stream, credit=10, offset_type=1, offset=0):
        """offset_type: 1=FIRST, 2=LAST, 3=NEXT, 4=OFFSET. Initial credit is
        carried with the Subscribe; the server delivers immediately if there
        is backlog."""
        # corr + sub_id:u8 + stream:str + offset_type:u16 [+ offset:u64] + credit:u16 + props
        payload = bytes([sub_id]) + _write_str(stream) + struct.pack('>H', offset_type)
        if offset_type == 4:
            payload += struct.pack('>Q', offset)
        payload += struct.pack('>H', credit) + _write_props([])
        _, body = self._send_recv(7, payload)
        assert self._rc(body) == 1, f'subscribe rc={self._rc(body)}'

    def unsubscribe(self, sub_id):
        # corr + sub_id:u8.
        self._send_recv(12, bytes([sub_id]))

    def credit(self, sub_id, credit):
        # No correlation_id.
        self.sock.sendall(self._async_frame(9, bytes([sub_id]) + struct.pack('>H', credit)))

    def recv_deliver(self, timeout=5):
        """Receive a Deliver frame (cmd 8). Returns (sub_id, chunk_first_offset, bodies),
        or None if no Deliver arrives within `timeout`."""
        old_timeout = self.sock.gettimeout()
        self.sock.settimeout(timeout)
        try:
            cmd, _, body = self._recv_frame()
        except socket.timeout:
            return None
        finally:
            self.sock.settimeout(old_timeout)
        if cmd != 8:
            return None
        sub_id = body[0]
        num_entries = struct.unpack('>H', body[3:5])[0]
        chunk_first_offset = struct.unpack('>Q', body[21:29])[0]
        data_length = struct.unpack('>I', body[33:37])[0]
        data = body[49:49 + data_length]
        bodies = []
        pos = 0
        for _ in range(num_entries):
            size = struct.unpack('>I', data[pos:pos + 4])[0]  # high byte = entry_type
            pos += 4
            bodies.append(data[pos:pos + size])
            pos += size
        return (sub_id, chunk_first_offset, bodies)

    def store_offset(self, stream, offset_ref, offset):
        """No correlation_id; no response expected. reference:str comes first."""
        payload = _write_str(offset_ref) + _write_str(stream) + struct.pack('>Q', offset)
        self.sock.sendall(self._async_frame(10, payload))

    def query_offset(self, stream, offset_ref):
        # corr + reference:str + stream:str. Response: corr + rc + offset:u64.
        payload = _write_str(offset_ref) + _write_str(stream)
        _, body = self._send_recv(11, payload)
        rc = self._rc(body)
        offset = struct.unpack('>Q', body[2:10])[0] if len(body) >= 10 else 0
        return offset, rc

    def close(self):
        try:
            # corr + code:u16 + reason:str.
            self._send_recv(22, struct.pack('>H', 0) + _write_str('bye'))
        except Exception:
            pass
        self.sock.close()

    # ── Internal wire layer ──

    def _next_corr(self):
        self._corr += 1
        return self._corr

    @staticmethod
    def _envelope(cmd_id, payload, response=False, version=1):
        key = (RESPONSE_FLAG if response else 0) | (cmd_id & 0x7FFF)
        size = 2 + 2 + len(payload)  # bytes after the size field
        return struct.pack('>IHH', size, key, version) + payload

    def _request(self, cmd_id, payload=b''):
        """A request with a correlation_id (prepended to payload)."""
        c = self._next_corr()
        return self._envelope(cmd_id, struct.pack('>I', c) + payload)

    def _async_frame(self, cmd_id, payload=b''):
        """A request/notification with no correlation_id (Publish/Credit/StoreOffset/Tune)."""
        return self._envelope(cmd_id, payload)

    def _send_recv(self, cmd, payload=b''):
        """Send a corr-carrying request; return (cmd, response-payload-with-corr-stripped)."""
        self.sock.sendall(self._request(cmd, payload))
        rcmd, _, body = self._recv_frame()
        return rcmd, body[4:]  # drop leading correlation_id

    def _recv_frame(self):
        """Read one frame: returns (cmd_id, is_response, payload)."""
        size = struct.unpack('>I', self._recv_exact(4))[0]
        body = self._recv_exact(size)
        key, _version = struct.unpack('>HH', body[:4])
        return key & 0x7FFF, bool(key & RESPONSE_FLAG), body[4:]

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
    c.try_delete_stream('t-basic')
    c.create_stream('t-basic')
    c.declare_publisher(1, 'w1', 't-basic')
    c.publish(1, [(1, b'hello'), (2, b'world')])
    c.subscribe(1, 't-basic', offset_type=1)
    result = c.recv_deliver()
    assert result is not None, 'no deliver'
    _, _, bodies = result
    assert len(bodies) == 2, f'expected 2, got {len(bodies)}'
    assert bodies[0] == b'hello'
    assert bodies[1] == b'world'
    c.close()
    return True


def test_large_messages():
    """Publish and receive 100KB messages."""
    c = StreamClient()
    c.connect()
    c.try_delete_stream('t-large')
    c.create_stream('t-large')
    c.declare_publisher(1, 'w1', 't-large')
    big = b'X' * 100_000
    c.publish(1, [(1, big)])
    c.subscribe(1, 't-large', offset_type=1)
    result = c.recv_deliver()
    assert result is not None
    _, _, bodies = result
    assert len(bodies) == 1
    assert len(bodies[0]) == 100_000
    assert bodies[0] == big
    c.close()
    return True


def test_offset_tracking():
    """Store and query offset."""
    c = StreamClient()
    c.connect()
    c.try_delete_stream('t-offset')
    c.create_stream('t-offset')
    c.declare_publisher(1, 'w1', 't-offset')
    c.publish(1, [(1, b'a'), (2, b'b'), (3, b'c')])
    c.subscribe(1, 't-offset', offset_type=1)
    result = c.recv_deliver()
    assert result is not None
    _, offset, bodies = result
    assert len(bodies) == 3
    consumed_offset = offset + len(bodies)
    # StoreOffset is async (no response); give the broker a beat to process it.
    import time
    c.store_offset('t-offset', 'consumer-1', consumed_offset)
    time.sleep(0.3)
    queried, rc = c.query_offset('t-offset', 'consumer-1')
    assert rc == 1, f'query rc={rc}'
    assert queried == consumed_offset, f'offset {queried} != {consumed_offset}'
    c.close()
    return True


def test_offset_first_vs_next():
    """FIRST vs NEXT offset type."""
    c = StreamClient()
    c.connect()
    c.try_delete_stream('t-off2')
    c.create_stream('t-off2')
    c.declare_publisher(1, 'w1', 't-off2')
    c.publish(1, [(1, b'm1'), (2, b'm2'), (3, b'm3')])
    # FIRST → all 3.
    c.subscribe(1, 't-off2', offset_type=1)
    result = c.recv_deliver()
    assert result is not None
    _, _, bodies = result
    assert len(bodies) == 3, f'FIRST: expected 3, got {len(bodies)}'
    c.unsubscribe(1)
    # NEXT → start after the last message; no new messages → no deliver.
    c.subscribe(2, 't-off2', offset_type=3)
    result = c.recv_deliver(timeout=2)
    assert result is None, f'NEXT: expected no deliver, got {result}'
    c.close()
    return True


def test_multiple_streams():
    """Independent streams."""
    c = StreamClient()
    c.connect()
    c.try_delete_stream('t-ms-1')
    c.try_delete_stream('t-ms-2')
    c.create_stream('t-ms-1')
    c.create_stream('t-ms-2')
    c.declare_publisher(1, 'w1', 't-ms-1')
    c.declare_publisher(2, 'w2', 't-ms-2')
    c.publish(1, [(1, b'stream1-msg')])
    c.publish(2, [(1, b'stream2-msg')])
    c.subscribe(1, 't-ms-1', offset_type=1)
    result = c.recv_deliver()
    assert result is not None
    assert result[2][0] == b'stream1-msg'
    c.subscribe(2, 't-ms-2', offset_type=1)
    result = c.recv_deliver()
    assert result is not None
    assert result[2][0] == b'stream2-msg'
    c.close()
    return True


def test_high_volume():
    """Publish 1000 messages, receive all."""
    c = StreamClient()
    c.connect()
    c.try_delete_stream('t-volume')
    c.create_stream('t-volume')
    c.declare_publisher(1, 'w1', 't-volume')
    total = 1000
    for batch_start in range(0, total, 100):
        batch = [(batch_start + i + 1, f'msg-{batch_start + i}'.encode()) for i in range(100)]
        c.publish(1, batch)
    c.subscribe(1, 't-volume', offset_type=1)
    received = 0
    while received < total:
        c.credit(1, 100)
        result = c.recv_deliver(timeout=5)
        if result is None:
            break
        _, _, bodies = result
        received += len(bodies)
    assert received == total, f'received {received}/{total}'
    c.close()
    return True


# ── Runner ───────────────────────────────────────────────────────────────────

def main():
    tests = [
        ('Basic publish/subscribe', test_basic),
        ('Large messages (100KB)', test_large_messages),
        ('Offset tracking (store/query)', test_offset_tracking),
        ('Offset FIRST vs NEXT', test_offset_first_vs_next),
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
