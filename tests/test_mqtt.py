import asyncio
import threading

import pytest

from mqtt.broker import Broker
from mqtt.client import Client
from mqtt.codec import encode_length, topic_matches, valid_filter
from mqtt.demo import run as run_demo


@pytest.mark.parametrize("n,raw", [(0, b"\x00"), (127, b"\x7f"), (128, b"\x80\x01"), (16383, b"\xff\x7f"),
                                   (16384, b"\x80\x80\x01"), (2097151, b"\xff\xff\x7f"),
                                   (268435455, b"\xff\xff\xff\x7f")])
def test_remaining_length_examples_from_spec(n, raw):
    assert encode_length(n) == raw


@pytest.mark.parametrize("f,t,ok", [
    ("sport/tennis/player1/#", "sport/tennis/player1", True),
    ("sport/tennis/player1/#", "sport/tennis/player1/ranking", True),
    ("sport/tennis/player1/#", "sport/tennis/player1/score/wimbledon", True),
    ("sport/#", "sport", True),
    ("sport/tennis/+", "sport/tennis/player1", True),
    ("sport/tennis/+", "sport/tennis/player1/ranking", False),
    ("sport/+", "sport", False),
    ("+/+", "/finance", True),
    ("#", "$SYS/broker", False),
])
def test_topic_matching_examples_from_spec(f, t, ok):
    assert topic_matches(f, t) is ok


def test_filter_validation():
    assert valid_filter("a/+/c/#")
    assert not valid_filter("a/#/c")
    assert not valid_filter("a/b+")
    assert not valid_filter("")


def arun(coro):
    return asyncio.run(asyncio.wait_for(coro, 20))


async def with_broker(fn):
    b = Broker()
    port = await b.start(port=0)
    try:
        return await fn(b, port)
    finally:
        await b.stop()


def test_pub_sub_wildcards_and_qos1():
    async def scenario(b, port):
        sub = await Client("s").connect(port=port)
        assert await sub.subscribe("home/+/temp", "office/#", "bad/#/x") == [1, 1, 0x80]
        pub = await Client("p").connect(port=port)
        await pub.publish("home/kitchen/temp", b"21.5", qos=1)  # waits for PUBACK
        await pub.publish("home/kitchen/humidity", b"40")       # not subscribed
        await pub.publish("office/floor2/co2", b"700")
        got = [await asyncio.wait_for(sub.messages.get(), 2) for _ in range(2)]
        assert [(t, p) for t, p, _ in got] == [("home/kitchen/temp", b"21.5"), ("office/floor2/co2", b"700")]
        assert sub.messages.empty()
    arun(with_broker(scenario))


def test_retained_messages_and_clearing():
    async def scenario(b, port):
        pub = await Client("p").connect(port=port)
        await pub.publish("status/door", b"open", qos=1, retain=True)
        late = await Client("late").connect(port=port)
        await late.subscribe("status/#")
        topic, payload, retain = await asyncio.wait_for(late.messages.get(), 2)
        assert (topic, payload, retain) == ("status/door", b"open", True)
        await pub.publish("status/door", b"", qos=1, retain=True)
        assert "status/door" not in b.retained
    arun(with_broker(scenario))


def test_last_will_on_failure_but_not_on_clean_disconnect():
    async def scenario(b, port):
        watcher = await Client("w").connect(port=port)
        await watcher.subscribe("devices/+/status")
        d1 = await Client("d1").connect(port=port, will=("devices/d1/status", b"offline"))
        d1.abort()
        topic, payload, _ = await asyncio.wait_for(watcher.messages.get(), 2)
        assert (topic, payload) == ("devices/d1/status", b"offline")
        d2 = await Client("d2").connect(port=port, will=("devices/d2/status", b"offline"))
        await d2.disconnect()
        await asyncio.sleep(0.2)
        assert watcher.messages.empty()
    arun(with_broker(scenario))


def test_unsubscribe_and_takeover():
    async def scenario(b, port):
        c = await Client("same").connect(port=port)
        await c.subscribe("x/#")
        c2 = await Client("same").connect(port=port)  # takes over the client ID
        await asyncio.sleep(0.1)
        assert len(b.sessions) == 1 and b.sessions["same"].subs == {}
        await c2.disconnect()
    arun(with_broker(scenario))


def test_interoperates_with_paho_client():
    paho = pytest.importorskip("paho.mqtt.client")

    async def scenario(b, port):
        received = []
        done = threading.Event()

        def on_message(client, userdata, msg):
            received.append((msg.topic, msg.payload))
            done.set()

        def worker():
            c = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id="paho-sub")
            c.on_message = on_message
            c.connect("127.0.0.1", port)
            c.subscribe("lab/#", qos=1)
            c.loop_start()
            done.wait(5)
            c.loop_stop()
            c.disconnect()

        t = threading.Thread(target=worker)
        t.start()
        await asyncio.sleep(0.5)
        pub = await Client("ours").connect(port=port)
        await pub.publish("lab/temp", b"23.1", qos=1)
        await asyncio.get_running_loop().run_in_executor(None, t.join, 6)
        assert received == [("lab/temp", b"23.1")]
    arun(with_broker(scenario))


def test_gateway_demo_end_to_end():
    s = asyncio.run(run_demo(seconds=1.5, rate=20))
    assert s["readings"] == s["published"] - 1  # every valid reading stored
    assert s["rejected"] == 1                   # the malformed payload
    assert s["devices"]["node-4"] == "offline"  # last will after simulated power loss
    assert s["devices"]["node-0"] == "stopped"
