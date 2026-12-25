"""Minimal asyncio MQTT client used by the sensor simulator and gateway."""

from __future__ import annotations

import asyncio
import itertools
import struct

from .codec import (CONNACK, CONNECT, DISCONNECT, PUBACK, PUBLISH, SUBACK, SUBSCRIBE, encode_str, packet,
                    parse_publish, publish, read_packet)


class Client:
    def __init__(self, client_id: str, keepalive: int = 60):
        self.client_id, self.keepalive = client_id, keepalive
        self.ids = itertools.count(1)
        self.messages: asyncio.Queue = asyncio.Queue()
        self._acks: dict[int, asyncio.Future] = {}

    async def connect(self, host="127.0.0.1", port=1883, will=None):
        self.reader, self.writer = await asyncio.open_connection(host, port)
        flags = 0x02
        payload = encode_str(self.client_id)
        if will:
            topic, msg = will
            flags |= 0x04
            payload += encode_str(topic) + struct.pack("!H", len(msg)) + msg
        body = encode_str("MQTT") + bytes([4, flags]) + struct.pack("!H", self.keepalive) + payload
        self.writer.write(packet(CONNECT, 0, body))
        await self.writer.drain()
        ptype, _, body = await read_packet(self.reader)
        if ptype != CONNACK or body[1] != 0:
            raise ConnectionError(f"connection refused, code {body[1] if len(body) > 1 else '?'}")
        self._task = asyncio.create_task(self._read_loop())
        return self

    async def _read_loop(self):
        try:
            while True:
                ptype, flags, body = await read_packet(self.reader)
                if ptype == PUBLISH:
                    topic, payload, qos, retain, pid = parse_publish(flags, body)
                    if qos == 1:
                        self.writer.write(packet(PUBACK, 0, struct.pack("!H", pid)))
                    await self.messages.put((topic, payload, retain))
                elif ptype in (PUBACK, SUBACK):
                    (pid,) = struct.unpack_from("!H", body)
                    fut = self._acks.pop(pid, None)
                    if fut and not fut.done():
                        fut.set_result(body[2:])
        except (asyncio.IncompleteReadError, ConnectionError):
            pass

    def _wait(self, pid):
        fut = asyncio.get_running_loop().create_future()
        self._acks[pid] = fut
        return fut

    async def subscribe(self, *filters: str, qos: int = 1):
        pid = next(self.ids)
        body = struct.pack("!H", pid) + b"".join(encode_str(f) + bytes([qos]) for f in filters)
        fut = self._wait(pid)
        self.writer.write(packet(SUBSCRIBE, 0x02, body))
        await self.writer.drain()
        return list(await asyncio.wait_for(fut, 5))

    async def publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False):
        pid = next(self.ids) if qos else 0
        fut = self._wait(pid) if qos else None
        self.writer.write(publish(topic, payload, qos, retain, pid))
        await self.writer.drain()
        if fut:
            await asyncio.wait_for(fut, 5)

    async def disconnect(self):
        self.writer.write(packet(DISCONNECT, 0, b""))
        await self.writer.drain()
        self.writer.close()
        self._task.cancel()

    def abort(self):
        """Drop the TCP connection without DISCONNECT (simulates a device failure)."""
        self.writer.transport.abort()
        self._task.cancel()
