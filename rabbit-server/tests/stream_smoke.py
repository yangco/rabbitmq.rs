#!/usr/bin/env python
"""RabbitMQ Streams smoke test — raw TCP socket.

Tests: RIQP → PeerProperties → SASL → Tune → Open → Create → Publish → Subscribe → Deliver.

Run: python tests/stream_smoke.py
"""
import socket, struct, sys

HOST = '127.0.0.1'
PORT = 5552

def encode_frame(cmd_id, corr_id, payload=b'', key=0, version=1):
    size = 13 + len(payload)
    return struct.pack('>IHHBI', size, cmd_id, version, key, corr_id) + payload

def write_str(s):
    b = s.encode('utf-8')
    return struct.pack('>H', len(b)) + b

def encode_peer_properties():
    props = [(b'product', b'test'), (b'version', b'1.0')]
    p = struct.pack('>I', len(props))
    for k, v in props:
        p += write_str(k.decode()) + write_str(v.decode())
    return p

def encode_sasl_auth():
    resp = b'\x00guest\x00guest'
    return write_str('PLAIN') + struct.pack('>I', len(resp)) + resp

def encode_create_stream(name):
    return write_str(name)

def encode_declare_publisher(pub_id, writer_ref, stream):
    return bytes([pub_id]) + write_str(writer_ref) + write_str(stream)

def encode_publish(pub_id, messages):
    p = bytes([pub_id]) + struct.pack('>I', len(messages))
    for pub_id_msg, body in messages:
        p += struct.pack('>Q', pub_id_msg)
        p += struct.pack('>I', len(body)) + body
    return p

def encode_subscribe(sub_id, stream, offset_type=1):
    # offset_type: 1=FIRST, 2=LAST, 3=NEXT
    return bytes([sub_id]) + write_str(stream) + bytes([offset_type])

def encode_credit(sub_id, credit):
    return bytes([sub_id]) + struct.pack('>H', credit)

def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)
    sock.connect((HOST, PORT))

    # 1. RIQP handshake.
    sock.sendall(b'RIQP')
    resp = sock.recv(4)
    assert resp == b'RIQP', f'expected RIQP, got {resp}'
    print(' [x] RIQP handshake OK')

    corr = [0]
    def next_corr():
        corr[0] += 1
        return corr[0]

    def send_recv(cmd_id, payload=b''):
        c = next_corr()
        sock.sendall(encode_frame(cmd_id, c, payload))
        # Read response frame.
        hdr = sock.recv(13)
        size, rcmd, rver, rkey, rcorr = struct.unpack('>IHHBI', hdr)
        body = b''
        remaining = size - 13
        while remaining > 0:
            chunk = sock.recv(remaining)
            body += chunk
            remaining -= len(chunk)
        return rcmd, rkey, rcorr, body

    # 2. PeerProperties.
    _, _, _, body = send_recv(17, encode_peer_properties())
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'PeerProperties rc={rc}'
    print(' [x] PeerProperties OK')

    # 3. SASL Handshake.
    _, _, _, body = send_recv(18)
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1
    print(' [x] SASL Handshake OK')

    # 4. SASL Authenticate.
    _, _, _, body = send_recv(19, encode_sasl_auth())
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'SASL auth rc={rc}'
    print(' [x] SASL Authenticate OK')

    # 5. Tune — server sends proactively; client reads it and responds.
    # Read the server's Tune frame.
    hdr = sock.recv(13)
    size, rcmd, rver, rkey, rcorr = struct.unpack('>IHHBI', hdr)
    body = b''
    remaining = size - 13
    while remaining > 0:
        chunk = sock.recv(remaining)
        body += chunk
        remaining -= len(chunk)
    max_frame, heartbeat = struct.unpack('>II', body[:8])
    # Client responds with its own Tune.
    sock.sendall(encode_frame(20, 0, struct.pack('>II', max_frame, heartbeat), key=1))
    print(f' [x] Tune OK (max_frame={max_frame}, heartbeat={heartbeat})')

    # 6. Open.
    _, _, _, body = send_recv(21, write_str('/'))
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'Open rc={rc}'
    print(' [x] Open OK')

    # 7. Create stream.
    _, _, _, body = send_recv(13, encode_create_stream('test-stream'))
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'CreateStream rc={rc}'
    print(' [x] CreateStream OK')

    # 8. Declare publisher.
    _, _, _, body = send_recv(1, encode_declare_publisher(1, 'writer-1', 'test-stream'))
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'DeclarePublisher rc={rc}'
    print(' [x] DeclarePublisher OK')

    # 9. Publish 3 messages.
    msgs = [(1, b'hello'), (2, b'world'), (3, b'streams')]
    _, rkey, _, body = send_recv(2, encode_publish(1, msgs))
    # Should get PublishConfirm.
    assert rkey == 1  # response
    pub_id = body[0]
    count = struct.unpack('>I', body[1:5])[0]
    assert count == 3, f'expected 3 confirms, got {count}'
    print(f' [x] Publish OK (confirmed {count} messages)')

    # 10. Subscribe.
    _, _, _, body = send_recv(7, encode_subscribe(1, 'test-stream', offset_type=1))
    rc = struct.unpack('>H', body[:2])[0]
    assert rc == 1, f'Subscribe rc={rc}'
    print(' [x] Subscribe OK')

    # 11. Credit → receive Deliver.
    sock.sendall(encode_frame(9, next_corr(), encode_credit(1, 10)))
    # Read Deliver frame.
    hdr = sock.recv(13)
    size, rcmd, rver, rkey, rcorr = struct.unpack('>IHHBI', hdr)
    body = b''
    remaining = size - 13
    while remaining > 0:
        chunk = sock.recv(remaining)
        body += chunk
        remaining -= len(chunk)
    assert rcmd == 8, f'expected Deliver(8), got {rcmd}'
    sub_id = body[0]
    offset = struct.unpack('>Q', body[1:9])[0]
    credit = struct.unpack('>I', body[9:13])[0]
    msg_count = struct.unpack('>I', body[13:17])[0]
    print(f' [x] Deliver: sub={sub_id} offset={offset} count={msg_count}')

    # Parse messages from Deliver.
    pos = 17
    for i in range(msg_count):
        pub_id = struct.unpack('>Q', body[pos:pos+8])[0]
        msg_len = struct.unpack('>I', body[pos+8:pos+12])[0]
        msg = body[pos+12:pos+12+msg_len]
        pos += 12 + msg_len
        print(f'   [{i}] id={pub_id} body={msg!r}')

    print('\nPASS: Stream RIQP → Open → Create → Publish → Subscribe → Deliver')
    sock.close()
    return 0

if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception as e:
        print(f'FAIL: {e}')
        sys.exit(1)
