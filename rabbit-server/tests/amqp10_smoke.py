#!/usr/bin/env python
"""AMQP 1.0 smoke test — raw TCP socket.

Connects, sends AMQP 1.0 protocol header, verifies Open frame reply.
Uses raw sockets (no Python AMQP 1.0 library available on this system).

Run: python tests/amqp10_smoke.py
"""
import socket, struct, sys

HOST = '127.0.0.1'
PORT = 5672

def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)
    sock.connect((HOST, PORT))

    # 1. Send AMQP 1.0 protocol header.
    header = b'AMQP\x00\x01\x00\x00'
    sock.sendall(header)
    print(f' [x] Sent protocol header')

    # 2. Read response — server sends its own header + Open frame.
    resp = sock.recv(4096)
    if not resp:
        print('FAIL: no response from server')
        return 1

    print(f' [x] Received {len(resp)} bytes')

    # First 8 bytes should be the server's AMQP 1.0 protocol header.
    if resp[:8] != b'AMQP\x00\x01\x00\x00':
        print(f'FAIL: expected AMQP 1.0 header, got {resp[:8]!r}')
        return 1
    print(' [x] Server AMQP 1.0 header OK')

    # Skip header, check for Open frame.
    if len(resp) > 8:
        frame_data = resp[8:]
        if len(frame_data) >= 8:
            size, doff, ftype, channel = struct.unpack('>IBBH', frame_data[:8])
            print(f' [x] Frame: size={size}, doff={doff}, type={ftype}, channel={channel}')
            if ftype == 0 and size >= 8:
                body_offset = doff * 4
                if body_offset < len(frame_data):
                    body = frame_data[body_offset:]
                    print(f' [x] Frame body starts with: {body[:8]!r}')
                    if body[0] == 0x00:
                        print(f' [x] Described value (performative) detected')
                        print('PASS: AMQP 1.0 header + Open frame received from broker')
                        sock.close()
                        return 0

    print('FAIL: no Open frame in response')
    sock.close()
    return 1

if __name__ == '__main__':
    sys.exit(main())
