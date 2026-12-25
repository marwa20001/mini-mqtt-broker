# Mini MQTT Broker and IoT Gateway

An **MQTT 3.1.1 broker** written from the protocol specification on Python's `asyncio`, a small async client, and an **IoT gateway** that turns sensor messages into a SQLite database and alerts. It interoperates with the standard Eclipse Paho client and handles device failures through MQTT's last-will mechanism.

No runtime dependencies.

## Broker features

| Feature | Notes |
|---|---|
| CONNECT / CONNACK | protocol level 4, client IDs (generated for empty IDs with clean session), refusal codes, takeover when a client ID reconnects |
| PUBLISH | QoS 0 and QoS 1 with PUBACK; QoS 2 subscriptions are granted QoS 1, as the standard allows |
| SUBSCRIBE / UNSUBSCRIBE | `+` and `#` wildcards, invalid filters rejected with return code 0x80, `$`-topics hidden from wildcards |
| Retained messages | stored per topic, sent to new subscribers, cleared by an empty retained publish |
| Last will | published when a client disappears without DISCONNECT |
| Keep-alive | connection closed after 1.5 × keep-alive without traffic; PINGREQ / PINGRESP |

## IoT gateway and demo

`mqtt/gateway.py` subscribes to `sensors/#` and `devices/+/status`, validates each JSON reading, stores it in SQLite, records device status, stores malformed messages in a `rejected` table, and publishes to `alerts/<room>` when a value leaves its allowed range (temperature 10 to 35 °C, humidity 20 to 80%, CO₂ 300 to 1,500 ppm).

`python -m mqtt.demo --seconds 5` starts the broker, the gateway and five simulated sensor nodes (20 readings per second each, with 2% fault readings). Node 4 loses power after 30 readings: its TCP connection drops without a DISCONNECT. One extra client sends a malformed payload.

| Result | Value |
|---|---|
| Messages published | 423 |
| Valid readings stored | 422 (every one) |
| Malformed payloads rejected | 1 |
| Out-of-range alerts | 7 |
| Device status at the end | node-0 to node-3 `stopped`; node-4 `offline`, set by the broker from its last will |

## Benchmark

`python -m mqtt.bench`: publishers and one subscriber on the same laptop over localhost TCP, 64-byte payloads, 10,000 messages.

| QoS | Publishers | Messages per second |
|---|---|---|
| 0 | 1 | about 42,000 |
| 0 | 4 | about 39,000 |
| 1 | 1 | about 8,600 |
| 1 | 4 | about 12,000 |

QoS 1 is slower because each publisher in this client waits for the PUBACK before sending the next message; more publishers overlap those waits. Numbers depend on the machine and are meant only to show the order of magnitude.

## Run it

```bash
python -m mqtt.broker --port 1883              # a broker any MQTT client can use
python -m mqtt.demo --seconds 5
python -m mqtt.bench
pip install -r requirements-dev.txt pytest && pytest -q   # 23 tests, a few seconds
```

With the broker running, standard tools work, for example `mosquitto_sub -t 'sensors/#' -v`.

## Tests

* Remaining-length encoding and topic-matching examples taken from the MQTT 3.1.1 specification.
* Publish/subscribe with wildcards and QoS 1, retained messages and clearing, last will on failure but not on clean disconnect, client-ID takeover.
* **Interoperability**: an Eclipse Paho subscriber receives a message published through this broker.
* The full gateway demo: every valid reading stored, the bad payload rejected, the failed node marked offline.

## Limitations

* Clean sessions only: no persistent sessions, offline queues or QoS 1 redelivery after reconnect.
* No QoS 2 flow, TLS or authentication; run it only on a trusted network.

## License

MIT
