"""End-to-end IoT demo: broker + gateway + simulated sensors (one fails mid-run).

    python -m mqtt.demo --seconds 5
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from pathlib import Path

from .broker import Broker
from .client import Client
from .gateway import Gateway

DEVICES = [("lab", "temperature", 22.0, 1.0), ("lab", "humidity", 45.0, 3.0),
           ("office", "temperature", 24.0, 0.8), ("office", "co2", 650.0, 60.0),
           ("server-room", "temperature", 19.0, 0.5)]


async def sensor(i, room, kind, mean, sd, port, seconds, rate, fail_after=None, seed=0):
    rng = random.Random(seed + i)
    dev = f"node-{i}"
    c = Client(dev, keepalive=10)
    await c.connect(port=port, will=(f"devices/{dev}/status", b"offline"))
    await c.publish(f"devices/{dev}/status", b"online", qos=1, retain=True)
    end = time.time() + seconds
    sent = 0
    while time.time() < end:
        value = rng.gauss(mean, sd)
        if rng.random() < 0.02:  # occasional fault reading
            value = mean + 25 * sd
        await c.publish(f"sensors/{room}/{kind}", json.dumps({"ts": time.time(), "value": round(value, 2)}).encode(), qos=1)
        sent += 1
        if fail_after and sent >= fail_after:
            c.abort()  # power loss: no DISCONNECT, so the broker publishes the last will
            return sent
        await asyncio.sleep(1 / rate)
    await c.publish(f"devices/{dev}/status", b"stopped", qos=1, retain=True)
    await c.disconnect()
    return sent


async def run(seconds=5.0, rate=20):
    broker = Broker()
    port = await broker.start(port=0)
    gw = Gateway()
    await gw.start("127.0.0.1", port)
    bad = Client("bad-node")
    await bad.connect(port=port)
    await bad.publish("sensors/lab/temperature", b"not json", qos=1)
    sent = await asyncio.gather(*[
        sensor(i, room, kind, mean, sd, port, seconds, rate, fail_after=30 if i == 4 else None)
        for i, (room, kind, mean, sd) in enumerate(DEVICES)])
    await asyncio.sleep(0.5)
    summary = gw.summary() | {"published": sum(sent) + 1, "broker": broker.stats}
    await bad.disconnect()
    await broker.stop()
    return summary


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=5)
    ap.add_argument("--rate", type=float, default=20, help="messages per second per sensor")
    args = ap.parse_args(argv)
    s = asyncio.run(run(args.seconds, args.rate))
    Path("results").mkdir(exist_ok=True)
    Path("results/demo.json").write_text(json.dumps(s, indent=2))
    print(json.dumps(s, indent=2))


if __name__ == "__main__":
    main()
