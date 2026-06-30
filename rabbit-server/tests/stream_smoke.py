#!/usr/bin/env python
"""RabbitMQ Streams smoke test — raw TCP socket speaking the REAL Stream
protocol (same wire format rstream / rabbitmq-stream-java-client use).

Frame envelope:   [size:4 BE] [key:2 BE] [version:2 BE] [payload]
  - size = bytes AFTER the size field (= 2 + 2 + len(payload))
  - key  = bit 15 = response flag (1=reply, 0=request/async); bits 0..14 = cmd id
  - payload's first field is correlation_id:u32 for commands that carry one

Flow: PeerProperties → SASL → Tune → Open → Create → DeclarePublisher →
      Publish(PublishConfirm) → Subscribe → Deliver(chunk) → Credit.

Run: python tests/stream_smoke.py
"""
import socket, struct, sys

HOST = '127.0.0.1'
PORT = 5552

RESPONSE_FLAG = 0x8000


# ── wire helpers ──────────────────────────────────────────────────────────────

def encode_frame(cmd_id, payload=b'', response=False, version=1):
    """Envelope: [size][key][version][payload]. No correlation_id — callers that
    need one prepend it to `payload` themselves."""
    key = (RESPONSE_FLAG if response else 0) | (cmd_id & 0x7FFF)
    size = 2 + 2 + len(payload)  # bytes after the size field
    return struct.pack('>IHH', size, key, version) + payload


def write_str(s):
    b = s.encode('utf-8')
    return struct.pack('>H', len(b)) + b


def write_props(props):
    """list[(k,v)] → [count:u32] + Property* ([k:str][v:str])."""
    out = struct.pack('>I', len(props))
    for k, v in props:
        out += write_str(k) + write_str(v)
    return out


def recv_exact(sock, n):
    buf = b''
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError('socket closed')
        buf += chunk
    return buf


def recv_frame(sock):
    """Read one frame; return (cmd_id, is_response, payload)."""
    size = struct.unpack('>I', recv_exact(sock, 4))[0]
    body = recv_exact(sock, size)
    key, _version = struct.unpack('>HH', body[:4])
    payload = body[4:]
    return key & 0x7FFF, bool(key & RESPONSE_FLAG), payload


# ── command payloads (correlation_id first where applicable) ─────────────────

def req(cmd_id, corr_id, payload=b''):
    """A request carrying a correlation_id: prepend corr to payload."""
    return encode_frame(cmd_id, struct.pack('>I', corr_id) + payload)


def encode_peer_properties():
    return write_props([('product', 'test'), ('version', '1.0')])


def encode_sasl_auth():
    resp = b'\x00guest\x00guest'
    return write_str('PLAIN') + struct.pack('>I', len(resp)) + resp


def encode_create_stream(name):
    return write_str(name) + write_props([])


def encode_declare_publisher(pub_id, writer_ref, stream):
    return bytes([pub_id]) + write_str(writer_ref) + write_str(stream)


def encode_publish(pub_id, messages):
    # No correlation_id. publisher_id:u8, count:u32, (publishing_id:u64, body:bytes)*
    p = bytes([pub_id]) + struct.pack('>I', len(messages))
    for pub_id_msg, body in messages:
        p += struct.pack('>Q', pub_id_msg) + struct.pack('>I', len(body)) + body
    return p


def encode_subscribe(sub_id, stream, credit=10, offset_type=1):
    # corr already prepended by req(); sub_id:u8, stream:str, offset_type:u16, credit:u16, props
    return (bytes([sub_id]) + write_str(stream)
            + struct.pack('>H', offset_type) + struct.pack('>H', credit) + write_props([]))


def encode_credit(sub_id, credit):
    # No correlation_id.
    return encode_frame(9, bytes([sub_id]) + struct.pack('>H', credit))


def parse_deliver_chunk(payload):
    """Parse a Deliver frame (cmd 8) — chunk format with CRC32 + entries.
    Returns (subscription_id, chunk_first_offset, [body, ...])."""
    sub_id = payload[0]
    # magic_version:i8, chunk_type:i8, num_entries:u16, num_records:u32,
    # timestamp:i64, epoch:u64, chunk_first_offset:u64, chunk_crc:u32,
    # data_length:u32, trailer_length:u32, _reserved:u32, data...
    (num_entries,) = struct.unpack('>H', payload[3:5])
    (chunk_first_offset,) = struct.unpack('>Q', payload[21:29])
    (data_length,) = struct.unpack('>I', payload[33:37])
    data = payload[49:49 + data_length]
    bodies = []
    pos = 0
    for _ in range(num_entries):
        size = struct.unpack('>I', data[pos:pos + 4])[0]  # high byte doubles as entry_type
        pos += 4
        bodies.append(data[pos:pos + size])
        pos += size
    return sub_id, chunk_first_offset, bodies


def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)
    sock.connect((HOST, PORT))

    corr = [0]
    def next_corr():
        corr[0] += 1
        return corr[0]

    def send_recv(cmd_id, payload=b''):
        """Send a request (corr-carrying) and read its response.
        Returns the response payload with the leading correlation_id stripped."""
        c = next_corr()
        sock.sendall(req(cmd_id, c, payload))
        rcmd, is_resp, body = recv_frame(sock)
        assert rcmd == cmd_id, f'expected cmd {cmd_id}, got {rcmd}'
        return body[4:]  # drop correlation_id

    # 1. PeerProperties (cmd 17).
    body = send_recv(17, encode_peer_properties())
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'PeerProperties rc={rc}'
    print(' [x] PeerProperties OK')

    # 2. SASL Handshake (cmd 18).
    body = send_recv(18)
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1
    print(' [x] SASL Handshake OK')

    # 3. SASL Authenticate (cmd 19) — server replies, THEN sends Tune.
    sock.sendall(req(19, next_corr(), encode_sasl_auth()))
    rcmd, _, body = recv_frame(sock)
    assert rcmd == 19
    rc = struct.unpack('>H', body[4:6])[0]  # skip correlation_id
    assert rc == 1, f'SASL auth rc={rc}'
    print(' [x] SASL Authenticate OK')

    # 4. Tune (cmd 20) — async, no correlation_id. Read server's, echo back.
    rcmd, _, body = recv_frame(sock)
    assert rcmd == 20, f'expected Tune(20), got {rcmd}'
    max_frame, heartbeat = struct.unpack('>ii', body[:8])
    sock.sendall(encode_frame(20, struct.pack('>ii', max_frame, heartbeat)))
    print(f' [x] Tune OK (max_frame={max_frame}, heartbeat={heartbeat})')

    # 5. Open (cmd 21) — payload: corr + vhost:str. Response: corr + rc + props.
    body = send_recv(21, write_str('/'))
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'Open rc={rc}'
    print(' [x] Open OK')

    # 6. Create stream (cmd 13).
    body = send_recv(13, encode_create_stream('smoke-stream'))
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'CreateStream rc={rc}'
    print(' [x] CreateStream OK')

    # 7. Declare publisher (cmd 1).
    body = send_recv(1, encode_declare_publisher(1, 'writer-1', 'smoke-stream'))
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'DeclarePublisher rc={rc}'
    print(' [x] DeclarePublisher OK')

    # 8. Publish 3 messages (cmd 2) — expect PublishConfirm (cmd 3), async.
    msgs = [(1, b'hello'), (2, b'world'), (3, b'streams')]
    sock.sendall(encode_frame(2, encode_publish(1, msgs)))
    rcmd, _, body = recv_frame(sock)
    assert rcmd == 3, f'expected PublishConfirm(3), got {rcmd}'
    pub_id = body[0]
    count = struct.unpack('>I', body[1:5])[0]
    assert count == 3, f'expected 3 confirms, got {count}'
    print(f' [x] Publish OK (confirmed {count} messages on publisher {pub_id})')

    # 9. Subscribe (cmd 7) — initial credit=10 carries with the request.
    body = send_recv(7, encode_subscribe(1, 'smoke-stream', credit=10))
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'Subscribe rc={rc}'
    print(' [x] Subscribe OK')

    # 10. Receive Deliver (cmd 8) — messages were already published, so the
    # subscribe credit triggers immediate delivery.
    rcmd, _, body = recv_frame(sock)
    assert rcmd == 8, f'expected Deliver(8), got {rcmd}'
    sub_id, offset, bodies = parse_deliver_chunk(body)
    assert len(bodies) == 3, f'expected 3 bodies, got {len(bodies)}'
    assert bodies[0] == b'hello' and bodies[2] == b'streams'
    print(f' [x] Deliver: sub={sub_id} chunk_first_offset={offset} count={len(bodies)}')
    for i, b in enumerate(bodies):
        print(f'   [{i}] offset={offset + i} body={b!r}')

    print('\nPASS: PeerProperties → Open → Create → Publish → Subscribe → Deliver')
    sock.close()
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception as e:
        print(f'FAIL: {e}')
        sys.exit(1)
