"""MQTT 3.1.1 wire format (OASIS standard, 2014): fixed header, variable-length
remaining length, UTF-8 strings, and the control packets the broker uses."""

from __future__ import annotations

import asyncio
import struct

CONNECT, CONNACK, PUBLISH, PUBACK = 1, 2, 3, 4
SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK = 8, 9, 10, 11
PINGREQ, PINGRESP, DISCONNECT = 12, 13, 14


class ProtocolError(ValueError):
    pass


def encode_length(n: int) -> bytes:
    if not 0 <= n <= 268_435_455:
        raise ProtocolError("remaining length out of range")
    out = bytearray()
    while True:
        byte, n = n % 128, n // 128
        out.append(byte | (0x80 if n else 0))
        if not n:
            return bytes(out)


def encode_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def decode_str(buf: bytes, i: int) -> tuple[str, int]:
    if i + 2 > len(buf):
        raise ProtocolError("truncated string")
    (n,) = struct.unpack_from("!H", buf, i)
    if i + 2 + n > len(buf):
        raise ProtocolError("truncated string")
    return buf[i + 2 : i + 2 + n].decode("utf-8"), i + 2 + n


def packet(ptype: int, flags: int, body: bytes) -> bytes:
    return bytes([(ptype << 4) | flags]) + encode_length(len(body)) + body


async def read_packet(reader: asyncio.StreamReader) -> tuple[int, int, bytes]:
    first = await reader.readexactly(1)
    mult, length = 1, 0
    for _ in range(4):
        b = (await reader.readexactly(1))[0]
        length += (b & 0x7F) * mult
        if not b & 0x80:
            break
        mult *= 128
    else:
        raise ProtocolError("malformed remaining length")
    body = await reader.readexactly(length) if length else b""
    return first[0] >> 4, first[0] & 0x0F, body


def publish(topic: str, payload: bytes, qos: int = 0, retain: bool = False, packet_id: int = 0, dup=False) -> bytes:
    body = encode_str(topic) + (struct.pack("!H", packet_id) if qos else b"") + payload
    return packet(PUBLISH, (int(dup) << 3) | (qos << 1) | int(retain), body)


def parse_publish(flags: int, body: bytes):
    qos = (flags >> 1) & 3
    if qos > 2:
        raise ProtocolError("invalid QoS")
    topic, i = decode_str(body, 0)
    pid = 0
    if qos:
        (pid,) = struct.unpack_from("!H", body, i)
        i += 2
    return topic, body[i:], qos, bool(flags & 1), pid


def topic_matches(filter_: str, topic: str) -> bool:
    """MQTT wildcard rules: '+' matches one level, '#' matches the rest (and the parent level)."""
    f, t = filter_.split("/"), topic.split("/")
    if topic.startswith("$") and f[0] in ("+", "#"):
        return False  # wildcards do not match $SYS-style topics
    for i, part in enumerate(f):
        if part == "#":
            return True
        if i >= len(t):
            return False
        if part != "+" and part != t[i]:
            return False
    return len(f) == len(t)


def valid_filter(f: str) -> bool:
    parts = f.split("/")
    if not f:
        return False
    for i, p in enumerate(parts):
        if "#" in p and (p != "#" or i != len(parts) - 1):
            return False
        if "+" in p and p != "+":
            return False
    return True
