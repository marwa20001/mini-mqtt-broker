"""Throughput benchmark: P publishers -> broker -> 1 subscriber on localhost.

    python -m mqtt.bench
"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path

from .broker import Broker
from .client import Client


async def bench(publishers=4, messages=5000, qos=0, size=64):
    broker = Broker()
    port = await broker.start(port=0)
    sub = Client("sub")
    await sub.connect(port=port)
    await sub.subscribe("bench/#", qos=qos)
    pubs = [await Client(f"p{i}").connect(port=port) for i in range(publishers)]
    payload = b"x" * size
    total = publishers * messages
    start = time.perf_counter()

    async def pump(c, i):
        for _ in range(messages):
            await c.publish(f"bench/{i}", payload, qos=qos)

    await asyncio.gather(*(pump(c, i) for i, c in enumerate(pubs)))
    got = 0
    while got < total:
        await asyncio.wait_for(sub.messages.get(), 10)
        got += 1
    secs = time.perf_counter() - start
    for c in pubs + [sub]:
        await c.disconnect()
    await broker.stop()
    return {"publishers": publishers, "qos": qos, "messages": total, "seconds": round(secs, 2),
            "msgs_per_sec": round(total / secs)}


def main():
    rows = [asyncio.run(bench(p, 5000 // p * 2, q)) for q in (0, 1) for p in (1, 4)]
    Path("results").mkdir(exist_ok=True)
    Path("results/bench.json").write_text(json.dumps(rows, indent=2))
    for r in rows:
        print(r)


if __name__ == "__main__":
    main()
