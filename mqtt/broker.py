"""MQTT 3.1.1 broker on asyncio.

Supported: CONNECT/CONNACK (protocol level 4, client IDs, clean sessions),
PUBLISH with QoS 0 and 1 (PUBACK), SUBSCRIBE/UNSUBSCRIBE with '+' and '#'
wildcards, retained messages, last-will messages, keep-alive timeouts,
PINGREQ and DISCONNECT. QoS 2 subscriptions are downgraded to QoS 1, as the
standard allows.

    python -m mqtt.broker --port 1883
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import logging
import struct
from dataclasses import dataclass, field

from .codec import (CONNACK, CONNECT, DISCONNECT, PINGREQ, PINGRESP, PUBACK, PUBLISH, SUBACK, SUBSCRIBE,
                    UNSUBACK, UNSUBSCRIBE, ProtocolError, decode_str, packet, parse_publish, publish,
                    read_packet, topic_matches, valid_filter)

log = logging.getLogger("mqtt.broker")


@dataclass
class Session:
    client_id: str
    writer: asyncio.StreamWriter
    subs: dict = field(default_factory=dict)  # filter -> granted QoS
    will: tuple | None = None                 # (topic, payload, qos, retain)
    ids: itertools.count = field(default_factory=lambda: itertools.count(1))

    def next_id(self) -> int:
        return next(self.ids) % 65535 + 1


class Broker:
    def __init__(self):
        self.sessions: dict[str, Session] = {}
        self.retained: dict[str, tuple[bytes, int]] = {}
        self.stats = {"connections": 0, "messages_in": 0, "messages_out": 0}
        self.server: asyncio.base_events.Server | None = None
        self.writers: set = set()

    async def start(self, host="127.0.0.1", port=1883):
        self.server = await asyncio.start_server(self.handle, host, port)
        return self.server.sockets[0].getsockname()[1]

    async def stop(self):
        if self.server:
            self.server.close()
        for w in list(self.writers):  # close live connections first, or wait_closed blocks on them
            w.close()
        if self.server:
            await self.server.wait_closed()

    # ---------------------------------------------------------------- routing
    async def route(self, topic: str, payload: bytes, qos: int, retain: bool):
        self.stats["messages_in"] += 1
        if retain:
            if payload:
                self.retained[topic] = (payload, qos)
            else:
                self.retained.pop(topic, None)  # empty retained message clears it
        for s in list(self.sessions.values()):
            granted = [q for f, q in s.subs.items() if topic_matches(f, topic)]
            if granted:
                await self.deliver(s, topic, payload, min(qos, max(granted)), False)

    async def deliver(self, s: Session, topic, payload, qos, retain):
        try:
            s.writer.write(publish(topic, payload, qos, retain, s.next_id() if qos else 0))
            await s.writer.drain()
            self.stats["messages_out"] += 1
        except (ConnectionError, RuntimeError):
            pass

    # ------------------------------------------------------------ connections
    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        session = None
        clean_exit = False
        self.writers.add(writer)
        try:
            ptype, _, body = await asyncio.wait_for(read_packet(reader), timeout=10)
            if ptype != CONNECT:
                raise ProtocolError("first packet must be CONNECT")
            session, keepalive = self._connect(body, writer)
            if session is None:
                return
            self.stats["connections"] += 1
            timeout = keepalive * 1.5 if keepalive else None
            while True:
                ptype, flags, body = await asyncio.wait_for(read_packet(reader), timeout)
                if ptype == PUBLISH:
                    topic, payload, qos, retain, pid = parse_publish(flags, body)
                    if "+" in topic or "#" in topic:
                        raise ProtocolError("wildcards are not allowed in published topics")
                    if qos == 1:
                        writer.write(packet(PUBACK, 0, struct.pack("!H", pid)))
                    await self.route(topic, payload, min(qos, 1), retain)
                elif ptype == SUBSCRIBE:
                    await self._subscribe(session, flags, body)
                elif ptype == UNSUBSCRIBE:
                    (pid,) = struct.unpack_from("!H", body)
                    i = 2
                    while i < len(body):
                        f, i = decode_str(body, i)
                        session.subs.pop(f, None)
                    writer.write(packet(UNSUBACK, 0, struct.pack("!H", pid)))
                elif ptype == PINGREQ:
                    writer.write(packet(PINGRESP, 0, b""))
                elif ptype == DISCONNECT:
                    clean_exit = True
                    break
                elif ptype == PUBACK:
                    pass  # QoS 1 acknowledgement from a subscriber
                else:
                    raise ProtocolError(f"unsupported packet type {ptype}")
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.TimeoutError, ProtocolError) as e:
            log.debug("connection ended: %s", e)
        finally:
            if session and self.sessions.get(session.client_id) is session:
                del self.sessions[session.client_id]
                if session.will and not clean_exit:
                    await self.route(*session.will)
            self.writers.discard(writer)
            writer.close()

    def _connect(self, body: bytes, writer):
        name, i = decode_str(body, 0)
        level, cflags = body[i], body[i + 1]
        (keepalive,) = struct.unpack_from("!H", body, i + 2)
        i += 4
        if name != "MQTT" or level != 4:
            writer.write(packet(CONNACK, 0, b"\x00\x01"))  # unacceptable protocol version
            return None, 0
        client_id, i = decode_str(body, i)
        if not client_id:
            if not cflags & 0x02:
                writer.write(packet(CONNACK, 0, b"\x00\x02"))  # identifier rejected
                return None, 0
            client_id = f"auto-{id(writer):x}"
        will = None
        if cflags & 0x04:
            wtopic, i = decode_str(body, i)
            (wlen,) = struct.unpack_from("!H", body, i)
            wpayload = body[i + 2 : i + 2 + wlen]
            will = (wtopic, wpayload, (cflags >> 3) & 3, bool(cflags & 0x20))
        old = self.sessions.get(client_id)
        if old:  # a second connection with the same ID takes over (spec 3.1.4)
            old.will = None
            old.writer.close()
        session = Session(client_id, writer, will=will)
        self.sessions[client_id] = session
        writer.write(packet(CONNACK, 0, b"\x00\x00"))
        return session, keepalive

    async def _subscribe(self, s: Session, flags, body):
        if flags != 0x02:
            raise ProtocolError("SUBSCRIBE must have flags 0010")
        (pid,) = struct.unpack_from("!H", body)
        i, codes, new = 2, [], []
        while i < len(body):
            f, i = decode_str(body, i)
            q = body[i] & 3
            i += 1
            if not valid_filter(f):
                codes.append(0x80)
                continue
            granted = min(q, 1)
            s.subs[f] = granted
            codes.append(granted)
            new.append((f, granted))
        s.writer.write(packet(SUBACK, 0, struct.pack("!H", pid) + bytes(codes)))
        await s.writer.drain()
        for f, granted in new:  # send matching retained messages
            for topic, (payload, rq) in list(self.retained.items()):
                if topic_matches(f, topic):
                    await self.deliver(s, topic, payload, min(rq, granted), True)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=1883)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO)

    async def run():
        b = Broker()
        port = await b.start(args.host, args.port)
        log.info("MQTT broker listening on %s:%d", args.host, port)
        await asyncio.Event().wait()

    asyncio.run(run())


if __name__ == "__main__":
    main()
