"""IoT gateway: subscribe to sensor topics, validate, store in SQLite, raise alerts.

Topic layout:
    sensors/<room>/<kind>     JSON payload {"ts": float, "value": float}
    devices/<device>/status   "online" (retained) or "offline" (last will)
    alerts/<room>             published by the gateway when a reading leaves its range
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time

from .client import Client

RANGES = {"temperature": (10.0, 35.0), "humidity": (20.0, 80.0), "co2": (300.0, 1500.0)}

SCHEMA = """
CREATE TABLE IF NOT EXISTS readings (room TEXT, kind TEXT, ts REAL, value REAL);
CREATE TABLE IF NOT EXISTS device_status (device TEXT PRIMARY KEY, status TEXT, changed REAL);
CREATE TABLE IF NOT EXISTS alerts (room TEXT, kind TEXT, ts REAL, value REAL, reason TEXT);
CREATE TABLE IF NOT EXISTS rejected (topic TEXT, payload TEXT, reason TEXT, ts REAL);
"""


class Gateway:
    def __init__(self, db: str = ":memory:"):
        self.db = sqlite3.connect(db)
        self.db.executescript(SCHEMA)
        self.client = Client("gateway")

    async def start(self, host, port):
        await self.client.connect(host, port)
        await self.client.subscribe("sensors/#", "devices/+/status", qos=1)
        self.task = asyncio.create_task(self._loop())

    async def _loop(self):
        while True:
            topic, payload, _ = await self.client.messages.get()
            await self.handle(topic, payload)

    async def handle(self, topic: str, payload: bytes):
        parts = topic.split("/")
        now = time.time()
        if parts[0] == "devices" and len(parts) == 3:
            self.db.execute("INSERT OR REPLACE INTO device_status VALUES (?, ?, ?)",
                            (parts[1], payload.decode(errors="replace"), now))
        elif parts[0] == "sensors" and len(parts) == 3:
            _, room, kind = parts
            try:
                msg = json.loads(payload)
                value, ts = float(msg["value"]), float(msg.get("ts", now))
            except (ValueError, KeyError, TypeError):
                self.db.execute("INSERT INTO rejected VALUES (?, ?, ?, ?)",
                                (topic, payload[:200].decode(errors="replace"), "bad payload", now))
                self.db.commit()
                return
            self.db.execute("INSERT INTO readings VALUES (?, ?, ?, ?)", (room, kind, ts, value))
            lo, hi = RANGES.get(kind, (float("-inf"), float("inf")))
            if not lo <= value <= hi:
                reason = f"{kind} {value:.1f} outside [{lo}, {hi}]"
                self.db.execute("INSERT INTO alerts VALUES (?, ?, ?, ?, ?)", (room, kind, ts, value, reason))
                await self.client.publish(f"alerts/{room}", reason.encode(), qos=1)
        self.db.commit()

    def summary(self) -> dict:
        q = lambda sql: self.db.execute(sql).fetchall()  # noqa: E731
        return {
            "readings": q("SELECT COUNT(*) FROM readings")[0][0],
            "per_kind": {k: {"n": n, "mean": round(m, 2)} for k, n, m in
                         q("SELECT kind, COUNT(*), AVG(value) FROM readings GROUP BY kind")},
            "alerts": q("SELECT COUNT(*) FROM alerts")[0][0],
            "rejected": q("SELECT COUNT(*) FROM rejected")[0][0],
            "devices": dict(q("SELECT device, status FROM device_status ORDER BY device")),
        }
