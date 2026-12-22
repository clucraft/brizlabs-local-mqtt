#!/usr/bin/env python3
"""End-to-end protocol verification for brizlabs_bridge.py using captured BrizLabs frames."""

import asyncio
import json
import struct
import urllib.request

import brizlabs_bridge
from brizlabs_bridge import (
    BrizLabsLocalServer,
    DeviceSession,
    HomeAssistantBridge,
    build_publish_packet,
    decode_mqtt_str,
    encode_mqtt_str,
    encode_remaining_length,
    read_remaining_length,
)


def build_connect_packet(client_id: str, username: str, password: str, keepalive: int = 50) -> bytes:
    body = bytearray()
    body.extend(encode_mqtt_str("MQTT"))
    body.append(0x04)  # MQTT 3.1.1
    body.append(0xC2)  # Clean session + username + password
    body.extend(struct.pack("!H", keepalive))
    body.extend(encode_mqtt_str(client_id))
    body.extend(encode_mqtt_str(username))
    body.extend(encode_mqtt_str(password))
    return b"\x10" + encode_remaining_length(len(body)) + bytes(body)


def build_subscribe_packet(packet_id: int, topics: list[str]) -> bytes:
    body = bytearray(struct.pack("!H", packet_id))
    for t in topics:
        body.extend(encode_mqtt_str(t))
        body.append(1)  # QoS 1
    return b"\x82" + encode_remaining_length(len(body)) + bytes(body)


async def read_mqtt_packet(reader: asyncio.StreamReader) -> tuple[int, int, bytes]:
    fixed = (await reader.readexactly(1))[0]
    pkt_type = (fixed >> 4) & 0x0F
    flags = fixed & 0x0F
    rem_len = await read_remaining_length(reader)
    body = await reader.readexactly(rem_len) if rem_len > 0 else b""
    return pkt_type, flags, body


async def run_test() -> None:
    mqtt_port = 18839
    web_port = 18088
    srv = BrizLabsLocalServer("127.0.0.1", mqtt_port, "127.0.0.1", web_port)
    server_task = asyncio.create_task(srv.run())
    await asyncio.sleep(0.25)

    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", mqtt_port)

        # 1. Exact CONNECT format used by BrizLabs rlink lights
        writer.write(
            build_connect_packet(
                client_id="rlink_ct01TESTDEVICE01|1700000000",
                username="ct01TESTDEVICE01|signMethod=hmacSha1,ts=1700000000",
                password="00112233445566778899aabbccddeeff00112233",
            )
        )
        await writer.drain()
        pkt_type, _, body = await read_mqtt_packet(reader)
        assert pkt_type == 2 and body == b"\x00\x00", f"Bad CONNACK: {pkt_type} {body!r}"

        # 2. SUBSCRIBE to rlink topics
        dev_id = "ct01TESTDEVICE01"
        writer.write(
            build_subscribe_packet(
                0x2B66,
                [
                    f"rlink/{dev_id}/thing/property/set",
                    f"rlink/{dev_id}/thing/property/report_response",
                    f"rlink/{dev_id}/thing/model/get_response",
                ],
            )
        )
        await writer.drain()
        pkt_type, _, body = await read_mqtt_packet(reader)
        assert pkt_type == 9 and body[:2] == struct.pack("!H", 0x2B66) and body[2:] == b"\x01\x01\x01"

        # 3. PUBLISH property/report (QoS 1) -> expect PUBACK + report_response
        report_payload = json.dumps({
            "header": {"version": "1.0.4", "msgType": "poweron", "pid": "MV2vjpcpei24Dj", "bind": True},
            "sys": {"ack": 1},
            "msgId": "30291581c6164ce",
            "ts": 1797621901,
            "data": {
                "switch_led": {"ts": 1797621901, "value": True},
                "work_mode": {"ts": 1797621901, "value": "white"},
                "bright_value": {"ts": 1797621901, "value": 100},
            },
        }).encode("utf-8")
        writer.write(build_publish_packet(f"rlink/{dev_id}/thing/property/report", report_payload, qos=1, packet_id=0x2B6C))
        await writer.drain()

        # Read PUBACK + report_response
        pkt1 = await read_mqtt_packet(reader)
        pkt2 = await read_mqtt_packet(reader)
        types = {pkt1[0], pkt2[0]}
        assert types == {4, 3}, f"Expected PUBACK(4) and PUBLISH(3), got {types}"
        pub_pkt = pkt1 if pkt1[0] == 3 else pkt2
        topic, idx = decode_mqtt_str(pub_pkt[2], 0)
        assert topic == f"rlink/{dev_id}/thing/property/report_response"
        resp_json = json.loads(pub_pkt[2][idx + 2 :].decode("utf-8"))
        assert resp_json["msgId"] == "30291581c6164ce" and resp_json["code"] == 0

        # 4. PUBLISH model/get -> expect PUBACK + model/get_response with 14 properties
        model_req = json.dumps({
            "msgId": "509f5f91c39f4c6",
            "ts": 1797621902,
            "data": {"format": "super_mini", "pid": "MV2vjpcpei24Dj"},
        }).encode("utf-8")
        writer.write(build_publish_packet(f"rlink/{dev_id}/thing/model/get", model_req, qos=1, packet_id=0x2B6D))
        await writer.drain()

        pkt1 = await read_mqtt_packet(reader)
        pkt2 = await read_mqtt_packet(reader)
        pub_pkt = pkt1 if pkt1[0] == 3 else pkt2
        topic, idx = decode_mqtt_str(pub_pkt[2], 0)
        assert topic == f"rlink/{dev_id}/thing/model/get_response"
        model_json = json.loads(pub_pkt[2][idx + 2 :].decode("utf-8"))
        assert model_json["code"] == 0 and len(model_json["data"]["properties"]) == 14

        # 5. PINGREQ -> PINGRESP
        writer.write(b"\xc0\x00")
        await writer.drain()
        pkt_type, _, body = await read_mqtt_packet(reader)
        assert pkt_type == 13 and body == b""

        # 6. Send Home Assistant command -> expect property/set delivered to light
        await srv.handle_ha_command(dev_id, "json", json.dumps({"state": "ON", "brightness": 50, "effect": "Effect 23"}))
        pkt_type, _, body = await read_mqtt_packet(reader)
        assert pkt_type == 3
        topic, idx = decode_mqtt_str(body, 0)
        assert topic == f"rlink/{dev_id}/thing/property/set"
        cmd_json = json.loads(body[idx + 2 :].decode("utf-8"))
        assert cmd_json["data"]["switch_led"] is True
        assert cmd_json["data"]["bright_value"] == 50
        assert cmd_json["data"]["scene_select"] == "2303e800000100000"

        # 7. Verify HTTP API (GET /api/devices & POST /api/devices/<id>/set)
        def http_get() -> dict:
            with urllib.request.urlopen(f"http://127.0.0.1:{web_port}/api/devices", timeout=3) as r:
                return json.loads(r.read().decode("utf-8"))

        info = await asyncio.to_thread(http_get)
        assert dev_id in info["devices"] and info["devices"][dev_id]["online"] is True

        def http_post() -> dict:
            req = urllib.request.Request(
                f"http://127.0.0.1:{web_port}/api/devices/{dev_id}/set",
                data=json.dumps({"switch_led": False}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3) as r:
                return json.loads(r.read().decode("utf-8"))

        post_res = await asyncio.to_thread(http_post)
        assert post_res["ok"] is True
        pkt_type, _, body = await read_mqtt_packet(reader)
        assert pkt_type == 3
        topic, idx = decode_mqtt_str(body, 0)
        assert topic == f"rlink/{dev_id}/thing/property/set"
        assert json.loads(body[idx + 2 :].decode("utf-8"))["data"]["switch_led"] is False

        writer.close()
        await writer.wait_closed()
        print("ALL PROTOCOL & API TESTS PASSED!")
    finally:
        server_task.cancel()
        try:
            await server_task
        except asyncio.CancelledError:
            pass


class FakePahoClient:
    """Records what the Home Assistant bridge publishes and subscribes to."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self.subscribed: list[str] = []

    def publish(self, topic: str, payload: str, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))

    def subscribe(self, topic: str) -> None:
        self.subscribed.append(topic)


class FakeMessage:
    def __init__(self, topic: str, payload: str) -> None:
        self.topic = topic
        self.payload = payload.encode("utf-8")


async def run_ha_resync_test() -> None:
    """Discovery and state must be re-sent after the broker or Home Assistant restarts.

    A Mosquitto broker without persistence forgets every retained message when it
    restarts. If the bridge does not publish them again, Home Assistant marks the
    lights unavailable and automations silently do nothing.
    """
    loop = asyncio.get_running_loop()
    dev = DeviceSession(device_id="ct01TESTDEVICE01", client_id="rlink_ct01TESTDEVICE01|1", peer_ip="127.0.0.1", writer=None)
    dev.state["switch_led"] = False
    ha = HomeAssistantBridge(
        host="unused", port=1883, username=None, password=None,
        discovery_prefix="homeassistant", base_topic="brizlabs", loop=loop,
        command_cb=lambda *a: None, devices_cb=lambda: [dev],
    )
    client = FakePahoClient()
    ha.client = client

    def topics() -> list[str]:
        return [t for t, _, _ in client.published]

    # A light that has not reported yet: it is announced, but no made-up state is sent
    ha._on_connect(client, None, None, 0)
    await asyncio.sleep(0.05)
    assert "homeassistant/light/brizlabs_ct01TESTDEVICE01/config" in topics(), topics()
    assert ("brizlabs/ct01TESTDEVICE01/availability", "online", True) in client.published
    assert "brizlabs/ct01TESTDEVICE01/state" not in topics(), topics()
    client.published.clear()
    dev.reported = True

    # First connection: device already known (e.g. broker restarted under a running bridge)
    ha._on_connect(client, None, None, 0)
    await asyncio.sleep(0.05)
    assert "homeassistant/status" in client.subscribed, client.subscribed
    assert "homeassistant/light/brizlabs_ct01TESTDEVICE01/config" in topics(), topics()
    assert ("brizlabs/ct01TESTDEVICE01/availability", "online", True) in client.published
    state = [json.loads(p) for t, p, _ in client.published if t == "brizlabs/ct01TESTDEVICE01/state"]
    assert state and state[-1]["state"] == "OFF", state

    # Home Assistant restarts and sends its birth message: everything is sent again
    client.published.clear()
    ha._on_message(client, None, FakeMessage("homeassistant/status", "online"))
    await asyncio.sleep(0.05)
    assert "homeassistant/light/brizlabs_ct01TESTDEVICE01/config" in topics(), topics()
    assert "brizlabs/ct01TESTDEVICE01/state" in topics(), topics()

    # Home Assistant going offline must not trigger anything
    client.published.clear()
    ha._on_message(client, None, FakeMessage("homeassistant/status", "offline"))
    await asyncio.sleep(0.05)
    assert client.published == [], client.published
    print("HA RESYNC TESTS PASSED!")


async def run_command_confirmation_test() -> None:
    """Commands must reach a light that drops packet IDs it has already seen.

    The fake light below behaves like the real ones: it remembers packet IDs across
    reconnects, ignores repeats, and answers every command it accepts.
    """
    mqtt_port = 18840
    dev_id = "ct01TESTDEVICE02"
    timeout, brizlabs_bridge.CONFIRM_TIMEOUT = brizlabs_bridge.CONFIRM_TIMEOUT, 0.15
    srv = BrizLabsLocalServer("127.0.0.1", mqtt_port, "127.0.0.1", 18089)
    server_task = asyncio.create_task(srv.run())
    await asyncio.sleep(0.25)

    seen_ids: set[int] = set()
    received: list[dict] = []
    light = {"switch_led": True, "bright_value": 20}
    deaf = 0  # how many of the next commands get lost

    def report(writer: asyncio.StreamWriter, keys: list[str]) -> None:
        data = {k: {"ts": 1, "value": light[k]} for k in keys}
        payload = json.dumps({"msgId": "1", "ts": 1, "data": data}).encode("utf-8")
        writer.write(build_publish_packet(f"rlink/{dev_id}/thing/property/report", payload, qos=1, packet_id=1))

    async def light_loop(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal deaf
        while True:
            pkt_type, _, body = await read_mqtt_packet(reader)
            if pkt_type != 3:
                continue
            topic, idx = decode_mqtt_str(body, 0)
            packet_id = struct.unpack("!H", body[idx : idx + 2])[0]
            if packet_id in seen_ids:
                continue
            seen_ids.add(packet_id)
            if topic.endswith("/property/set"):
                data = json.loads(body[idx + 2 :].decode("utf-8"))["data"]
                received.append(data)
                if deaf:
                    deaf -= 1
                    continue
                light.update(data)
                report(writer, list(data))

    async def connect() -> tuple[asyncio.StreamWriter, asyncio.Task]:
        reader, writer = await asyncio.open_connection("127.0.0.1", mqtt_port)
        writer.write(build_connect_packet(f"rlink_{dev_id}|1700000000", f"{dev_id}|ts=1700000000", "00"))
        report(writer, list(light))
        task = asyncio.create_task(light_loop(reader, writer))
        await asyncio.sleep(0.05)
        return writer, task

    tasks = []
    writers = []
    try:
        # A command after each of several reconnects: every one must be accepted at the first try
        for on in (False, True, False, True, False):
            writer, task = await connect()
            writers.append(writer)
            tasks.append(task)
            received.clear()
            await srv.handle_ha_command(dev_id, "json", json.dumps({"state": "ON" if on else "OFF"}))
            await asyncio.sleep(0.05)
            assert received == [{"switch_led": on}], (on, received)
            assert light["switch_led"] is on and srv.devices[dev_id].state["switch_led"] is on
            assert srv.devices[dev_id].pending == {} and srv.devices[dev_id].reported

        # A lost command: the old state is kept until the resent one is confirmed
        received.clear()
        deaf = 1
        await srv.handle_ha_command(dev_id, "json", json.dumps({"state": "ON"}))
        await asyncio.sleep(0.05)
        assert srv.devices[dev_id].state["switch_led"] is False, "state changed before the light confirmed"
        await asyncio.sleep(0.2)
        assert light["switch_led"] is True and srv.devices[dev_id].state["switch_led"] is True
        await asyncio.sleep(0.4)
        assert len(received) == 2, received

        # A newer command replaces the one still waiting, and is never undone by a resend
        received.clear()
        deaf = 2
        await srv.handle_ha_command(dev_id, "bright_value", "30")
        await srv.handle_ha_command(dev_id, "bright_value", "70")
        await asyncio.sleep(0.6)
        assert light["bright_value"] == 70 and received[2:] == [{"bright_value": 70}], received

        # Work modes: "custom" is commanded as "scene", and "music" is confirmed without a value
        for mode, answer in (("custom", {"ts": 1, "value": "custom"}), ("music", {"ts": 1}), ("white", {"ts": 1, "value": "white"})):
            deaf = 1  # the fake light can't translate modes, so answer by hand
            await srv.handle_ha_command(dev_id, "work_mode", mode)
            await asyncio.sleep(0.05)
            payload = json.dumps({"msgId": "1", "ts": 1, "data": {"work_mode": answer}}).encode("utf-8")
            writer.write(build_publish_packet(f"rlink/{dev_id}/thing/property/report", payload, qos=1, packet_id=1))
            await asyncio.sleep(0.05)
            assert srv.devices[dev_id].state["work_mode"] == mode, (mode, srv.devices[dev_id].state)
            assert srv.devices[dev_id].pending == {}

        # A light that never answers: three tries, and the state stays what the light last reported
        received.clear()
        deaf = 99
        await srv.handle_ha_command(dev_id, "json", json.dumps({"state": "OFF"}))
        await asyncio.sleep(0.8)
        assert len(received) == 3, received
        assert srv.devices[dev_id].state["switch_led"] is True and srv.devices[dev_id].pending == {}

        # A reconnect in the middle of a command: it is sent again on the new connection
        received.clear()
        deaf = 1
        await srv.handle_ha_command(dev_id, "json", json.dumps({"state": "OFF"}))
        await asyncio.sleep(0.05)
        writer, task = await connect()
        writers.append(writer)
        tasks.append(task)
        assert light["switch_led"] is True and srv.devices[dev_id].state["switch_led"] is True
        await asyncio.sleep(0.3)
        assert len(received) == 2, received
        assert light["switch_led"] is False and srv.devices[dev_id].state["switch_led"] is False

        # A command to a light that is gone expires: it must not fire when the light returns later
        await srv.handle_ha_command(dev_id, "json", json.dumps({"state": "ON"}))
        await asyncio.sleep(0.05)
        deaf = 1
        await srv.handle_ha_command(dev_id, "json", json.dumps({"state": "OFF"}))
        await asyncio.sleep(0.05)
        writer.close()
        await asyncio.sleep(0.8)
        assert srv.devices[dev_id].online is False and srv.devices[dev_id].pending == {}
        received.clear()
        writer, task = await connect()
        writers.append(writer)
        tasks.append(task)
        await asyncio.sleep(0.5)
        assert received == [] and light["switch_led"] is True, received
        print("COMMAND CONFIRMATION TESTS PASSED!")
    finally:
        brizlabs_bridge.CONFIRM_TIMEOUT = timeout
        for task in tasks:
            task.cancel()
        for writer in writers:
            writer.close()
        server_task.cancel()
        try:
            await server_task
        except asyncio.CancelledError:
            pass


async def main() -> None:
    await run_test()
    await run_ha_resync_test()
    await run_command_confirmation_test()


if __name__ == "__main__":
    asyncio.run(main())
