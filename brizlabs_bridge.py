#!/usr/bin/env python3
"""
BrizLabs / Rinocloud Local MQTT Server & Home Assistant Bridge
==============================================================
Replaces mqtt.brizlabs.com:1883 on your local network so BrizLabs Wi-Fi
Christmas lights (rlink MQTT 3.1.1 plaintext protocol) run 100% locally
and auto-discover into Home Assistant via MQTT Discovery.

Includes:
  - Lightweight asyncio MQTT 3.1.1 broker on port 1883 (accepts dynamic
    rlink HMAC credentials from the lights, handles QoS 0/1 & keepalives)
  - Full BrizLabs rlink protocol responder (report_response, model/get_response,
    sys/time/get_response, property/set commands)
  - Home Assistant MQTT Auto-Discovery client (connects to your existing HA
    Mosquitto broker, e.g. 192.168.1.100:1883)
  - Built-in local Web UI & JSON API on port 8088 for live testing & debugging
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import struct
import sys
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable

try:
    import paho.mqtt.client as paho_mqtt
except ImportError:
    paho_mqtt = None

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("brizlabs")

# Exact product model schema captured from mqtt.brizlabs.com for pid MV2vjpcpei24Dj
DEFAULT_MODEL_PROPERTIES = [
    {"b": "20", "s": {"true": "\u5f00", "false": "\u5173"}, "t": "bool", "i": "switch_led", "m": "rw"},
    {"b": "21", "s": {"enums": ["scene", "music", "schedule"]}, "t": "enum", "i": "work_mode", "m": "rw"},
    {"b": "22", "s": {"max": 100, "min": 1, "step": 1, "accuracy": 0}, "t": "int", "i": "bright_value", "m": "rw"},
    {"b": "25", "s": {"length": 255, "text": ""}, "t": "text", "i": "scene_data", "m": "rw"},
    {"b": "26", "s": {"max": 86400, "min": 0, "step": 1, "accuracy": 0}, "t": "int", "i": "countdown", "m": "rw"},
    {"b": "27", "s": {"length": 255, "text": ""}, "t": "text", "i": "music_data", "m": "rw"},
    {"b": "28", "s": {"length": 255, "text": ""}, "t": "text", "i": "control_data", "m": "w"},
    {"b": "101", "s": {"length": 255, "text": ""}, "t": "text", "i": "scene_list", "m": "r"},
    {"b": "102", "s": {"length": 255, "text": ""}, "t": "text", "i": "scene_select", "m": "rw"},
    {"b": "103", "s": {"length": 255, "text": ""}, "t": "text", "i": "scene_combine", "m": "rw"},
    {"b": "104", "s": {"max": 255, "min": 0, "step": 1, "accuracy": 1}, "t": "int", "i": "scene_factory", "m": "rw"},
    {"b": "105", "s": {"max": 3, "min": 0, "step": 1, "accuracy": 0}, "t": "int", "i": "device_music", "m": "rw"},
    {"b": "106", "s": {"max": 100, "min": 0, "step": 1, "accuracy": 0}, "t": "int", "i": "sensitivity", "m": "rw"},
    {"b": "107", "s": {"max": 100, "min": 1, "step": 1, "accuracy": 1}, "t": "int", "i": "color_mixture", "m": "rw"},
]

# Built-in Home Assistant effect presets mapped to scene_select hex prefixes
# Observed format: <mode_2hex><bright_0000_03e8><param_0000_03e8><tail_7_or_8_hex>
SCENE_EFFECTS: dict[str, str] = {
    "Steady (Warm/Mix)": "2003e803e80000000",
    "Steady (Color 1)": "2003e800000000000",
    "Effect 21": "2103e8000000000000",
    "Effect 22": "2203e800000000000",
    "Effect 23": "2303e800000100000",
    "Effect 24": "2403e800000000000",
    "Effect 25": "2503e800000000000",
    "Effect 26": "2603e800000000000",
    "Effect 27": "2703e800000000000",
    "Effect 28": "2803e800000000000",
}

# Work modes. The lights accept Tuya-style command names but report their own names back
# (observed on pid MV2vjpcpei24Dj): sending "white" reports "white", "colour" reports
# "dynamic", "scene" reports "custom", and "music" reports an entry with no value. Any other
# string is rejected and the light falls back to "white". Keys are the names the light
# reports (and Home Assistant shows); values are the commands that select them.
WORK_MODE_COMMANDS: dict[str, str] = {
    "white": "white",
    "dynamic": "colour",
    "custom": "scene",
    "music": "music",
}

# The lights answer every property/set with a property/report that repeats the same properties,
# even when nothing changed. No answer means the command was not applied, so it is sent again.
CONFIRM_TIMEOUT = 2.0  # seconds to wait for the answer
COMMAND_ATTEMPTS = 3


# ---------------------------------------------------------------------------
# Minimal MQTT 3.1.1 Wire Encoding / Decoding
# ---------------------------------------------------------------------------

def encode_remaining_length(length: int) -> bytes:
    out = bytearray()
    while True:
        encoded_byte = length % 128
        length //= 128
        if length > 0:
            encoded_byte |= 0x80
        out.append(encoded_byte)
        if length == 0:
            break
    return bytes(out)


async def read_remaining_length(reader: asyncio.StreamReader) -> int:
    multiplier = 1
    value = 0
    for _ in range(4):
        b = (await reader.readexactly(1))[0]
        value += (b & 0x7F) * multiplier
        if (b & 0x80) == 0:
            return value
        multiplier *= 128
    raise ValueError("Malformed MQTT remaining length")


def decode_mqtt_str(buf: bytes, offset: int) -> tuple[str, int]:
    if offset + 2 > len(buf):
        raise ValueError("Truncated MQTT string length")
    strlen = struct.unpack("!H", buf[offset : offset + 2])[0]
    offset += 2
    if offset + strlen > len(buf):
        raise ValueError("Truncated MQTT string body")
    return buf[offset : offset + strlen].decode("utf-8", errors="replace"), offset + strlen


def encode_mqtt_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def build_publish_packet(topic: str, payload: bytes, qos: int = 1, packet_id: int = 1) -> bytes:
    body = bytearray(encode_mqtt_str(topic))
    if qos > 0:
        body.extend(struct.pack("!H", packet_id & 0xFFFF or 1))
    body.extend(payload)
    header_byte = 0x30 | ((qos & 0x03) << 1)
    return bytes([header_byte]) + encode_remaining_length(len(body)) + bytes(body)


def make_rlink_command(data: dict[str, Any]) -> bytes:
    payload = {
        "msgId": str(uuid.uuid4().int)[:19],
        "ts": int(time.time()),
        "version": "1.0",
        "topic": None,
        "sys": None,
        "data": data,
        "code": 0,
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


# ---------------------------------------------------------------------------
# Device State & Local MQTT Client Session
# ---------------------------------------------------------------------------

def initial_packet_id() -> int:
    """First MQTT packet ID for a light this process has not seen yet.

    The lights silently drop a QoS 1 message whose packet ID they have already seen, and they
    remember IDs across reconnects. Starting from the clock, one step per 10 seconds, puts a
    restarted bridge well past the IDs the previous run used.
    """
    return int(time.time() // 10) % 65535 + 1


@dataclass
class DeviceSession:
    device_id: str
    client_id: str
    peer_ip: str
    writer: asyncio.StreamWriter
    pid: str = "MV2vjpcpei24Dj"
    version: str = "1.0.4"
    connected_at: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.time)
    online: bool = True
    subscriptions: set[str] = field(default_factory=set)
    state: dict[str, Any] = field(default_factory=lambda: {
        "switch_led": True,
        "bright_value": 100,
        "work_mode": "white",
        "color_mixture": 50,
        "scene_select": "2003e803e80000000",
        "scene_factory": 0,
        "scene_data": 1,
        "sensitivity": 50,
        "countdown": 0,
    })
    # False until the light has reported its real state; until then self.state is only defaults
    reported: bool = False
    # Commands the light has not confirmed yet
    pending: dict[str, Any] = field(default_factory=dict)
    _next_pid: int = field(default_factory=initial_packet_id)
    _confirm_task: asyncio.Task[None] | None = None

    def next_packet_id(self) -> int:
        pid = self._next_pid
        self._next_pid = (self._next_pid % 65535) + 1
        return pid

    async def send_publish(self, topic: str, payload: bytes, qos: int = 1) -> None:
        if not self.online or self.writer.is_closing():
            log.warning("[%s] Cannot publish to %s: device offline", self.device_id, topic)
            return
        pkt = build_publish_packet(topic, payload, qos=qos, packet_id=self.next_packet_id())
        self.writer.write(pkt)
        await self.writer.drain()

    async def send_property_set(self, data: dict[str, Any]) -> None:
        """Send a command and keep sending it until the light confirms it.

        self.state is left alone: it only ever holds what the light itself reported.
        """
        self.pending.update(data)
        self.watch_pending()
        await self._send_command(data)

    async def _send_command(self, data: dict[str, Any]) -> None:
        topic = f"rlink/{self.device_id}/thing/property/set"
        payload = make_rlink_command(data)
        log.info("[%s] TX property/set -> %s", self.device_id, payload.decode("utf-8"))
        await self.send_publish(topic, payload, qos=1)

    def watch_pending(self) -> None:
        self.stop_watching()
        self._confirm_task = asyncio.create_task(self._resend_until_confirmed())

    def stop_watching(self) -> None:
        if self._confirm_task is not None:
            self._confirm_task.cancel()
            self._confirm_task = None

    async def _resend_until_confirmed(self) -> None:
        for attempt in range(2, COMMAND_ATTEMPTS + 1):
            await asyncio.sleep(CONFIRM_TIMEOUT)
            if not self.pending:
                return
            log.warning("[%s] No answer to %s, sending it again (try %d of %d)",
                        self.device_id, self.pending, attempt, COMMAND_ATTEMPTS)
            try:
                await self._send_command(dict(self.pending))
            except OSError as exc:
                log.warning("[%s] Connection lost while sending: %s", self.device_id, exc)
        await asyncio.sleep(CONFIRM_TIMEOUT)
        # Always give up in the end: an old command must not fire when a light returns hours later
        if self.pending:
            log.warning("[%s] Light never confirmed %s; giving up", self.device_id, self.pending)
            self.pending.clear()

    def confirm(self, reported: dict[str, Any]) -> None:
        """Drop pending commands that this property/report data answers."""
        for key, entry in reported.items():
            if key not in self.pending:
                continue
            if isinstance(entry, dict) and "value" not in entry:
                # Accepted, but the light doesn't name the value (work_mode "music" is confirmed this way)
                self.state[key] = self.pending.pop(key)
                continue
            value = entry.get("value") if isinstance(entry, dict) else entry
            # Text properties can come back under another name (work_mode "scene" is reported as
            # "custom"), so for those any answer counts.
            if isinstance(self.pending[key], str) or value == self.pending[key]:
                del self.pending[key]


# ---------------------------------------------------------------------------
# Home Assistant MQTT Auto-Discovery Bridge
# ---------------------------------------------------------------------------

class HomeAssistantBridge:
    def __init__(
        self,
        host: str,
        port: int,
        username: str | None,
        password: str | None,
        discovery_prefix: str,
        base_topic: str,
        loop: asyncio.AbstractEventLoop,
        command_cb: Callable[[str, str, str], Any],
        devices_cb: Callable[[], list[DeviceSession]] | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.discovery_prefix = discovery_prefix.rstrip("/")
        self.base_topic = base_topic.rstrip("/")
        self.loop = loop
        self.command_cb = command_cb
        # Returns every light the bridge knows about, so discovery and state can be
        # re-sent after the broker or Home Assistant restarts.
        self.devices_cb = devices_cb
        self.ha_status_topic = f"{self.discovery_prefix}/status"
        self.client: Any = None
        self.connected = False
        self.discovered_devices: set[str] = set()

    def start(self) -> None:
        if not self.host:
            log.info("HA_MQTT_HOST not set; running without Home Assistant MQTT bridge (Web UI only).")
            return
        if paho_mqtt is None:
            log.warning("paho-mqtt is not installed; run 'pip install paho-mqtt' to enable Home Assistant bridge.")
            return

        if hasattr(paho_mqtt, "CallbackAPIVersion"):
            self.client = paho_mqtt.Client(
                callback_api_version=paho_mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"brizlabs_local_bridge_{uuid.uuid4().hex[:6]}",
            )
        else:
            self.client = paho_mqtt.Client(client_id=f"brizlabs_local_bridge_{uuid.uuid4().hex[:6]}")

        if self.username:
            self.client.username_pw_set(self.username, self.password)

        self.client.will_set(f"{self.base_topic}/bridge/status", "offline", retain=True)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        self.client.reconnect_delay_set(min_delay=2, max_delay=30)

        log.info("Connecting to Home Assistant MQTT broker at %s:%d ...", self.host, self.port)
        self.client.connect_async(self.host, self.port, keepalive=60)
        self.client.loop_start()

    def stop(self) -> None:
        if self.client is not None:
            try:
                self.client.publish(f"{self.base_topic}/bridge/status", "offline", retain=True)
                self.client.loop_stop()
                self.client.disconnect()
            except Exception:
                pass

    def _on_connect(self, client: Any, userdata: Any, flags: Any, rc: Any, properties: Any = None) -> None:
        if getattr(rc, "value", rc) == 0:
            self.connected = True
            log.info("Connected to Home Assistant MQTT broker (%s:%d)", self.host, self.port)
            client.publish(f"{self.base_topic}/bridge/status", "online", retain=True)
            client.subscribe(f"{self.base_topic}/+/set/+")
            client.subscribe(f"{self.base_topic}/+/set")
            # Home Assistant's birth message ("online" when it starts up)
            client.subscribe(self.ha_status_topic)
            # A broker without persistence forgets every retained discovery/state
            # message when it restarts, so send them all again for known lights.
            self.schedule_resync("connected to broker")
        else:
            log.error("Failed to connect to Home Assistant MQTT broker: rc=%s", rc)

    def _on_disconnect(self, client: Any, userdata: Any, *args: Any) -> None:
        self.connected = False
        log.warning("Disconnected from Home Assistant MQTT broker")

    def schedule_resync(self, reason: str) -> None:
        """Re-send discovery, availability and state for every known light.

        Called from paho's network thread; the work runs on the asyncio loop,
        which owns the device sessions.
        """
        self.discovered_devices.clear()
        if self.devices_cb is None:
            return
        try:
            self.loop.call_soon_threadsafe(self.resync_all, reason)
        except RuntimeError:
            pass  # event loop already closed (shutting down)

    def resync_all(self, reason: str) -> None:
        if self.devices_cb is None:
            return
        devices = list(self.devices_cb())
        if not devices:
            return
        log.info("Re-publishing Home Assistant discovery and state for %d light(s) (%s)", len(devices), reason)
        for dev in devices:
            self.publish_state(dev)

    def _on_message(self, client: Any, userdata: Any, msg: Any) -> None:
        try:
            topic = msg.topic
            payload = msg.payload.decode("utf-8", errors="replace").strip()
            if topic == self.ha_status_topic:
                if payload.lower() == "online":
                    self.schedule_resync("Home Assistant came online")
                return
            parts = topic[len(self.base_topic) + 1 :].split("/")
            if len(parts) >= 2 and parts[1] == "set":
                device_id = parts[0]
                prop = parts[2] if len(parts) >= 3 else "json"
                asyncio.run_coroutine_threadsafe(self.command_cb(device_id, prop, payload), self.loop)
        except Exception as exc:
            log.exception("Error handling HA MQTT message on %s: %s", msg.topic, exc)

    def publish_discovery(self, dev: DeviceSession) -> None:
        if not self.connected or self.client is None:
            return
        if dev.device_id in self.discovered_devices:
            return

        dev_id = dev.device_id
        short_id = dev_id[-4:]
        prefix = f"{self.base_topic}/{dev_id}"
        device_info = {
            "identifiers": [f"brizlabs_{dev_id}"],
            "name": f"BrizLabs Lights {short_id}",
            "manufacturer": "BrizLabs (Rinocloud Local)",
            "model": f"rlink ({dev.pid})",
            "sw_version": dev.version,
            "configuration_url": f"http://{os.environ.get('WEB_ADVERTISE_HOST', 'localhost')}:{os.environ.get('WEB_PORT', '8088')}",
        }
        availability = [
            {"topic": f"{self.base_topic}/bridge/status"},
            {"topic": f"{prefix}/availability"},
        ]

        configs: list[tuple[str, dict[str, Any]]] = [
            # Primary Light entity (JSON schema: on/off, brightness 1..100, effect)
            (
                f"{self.discovery_prefix}/light/brizlabs_{dev_id}/config",
                {
                    "unique_id": f"brizlabs_{dev_id}_light",
                    "name": None,
                    "schema": "json",
                    "state_topic": f"{prefix}/state",
                    "command_topic": f"{prefix}/set",
                    "availability": availability,
                    "availability_mode": "all",
                    "brightness": True,
                    "brightness_scale": 100,
                    "effect": True,
                    "effect_list": list(SCENE_EFFECTS.keys()),
                    "device": device_info,
                },
            ),
            # Color Mixture (warm white <-> multicolor blend, 1-100)
            (
                f"{self.discovery_prefix}/number/brizlabs_{dev_id}_color_mixture/config",
                {
                    "unique_id": f"brizlabs_{dev_id}_color_mixture",
                    "name": "Color Mixture",
                    "state_topic": f"{prefix}/prop/color_mixture",
                    "command_topic": f"{prefix}/set/color_mixture",
                    "availability": availability,
                    "availability_mode": "all",
                    "min": 1,
                    "max": 100,
                    "step": 1,
                    "mode": "slider",
                    "icon": "mdi:palette",
                    "device": device_info,
                },
            ),
            # Work Mode selector
            (
                f"{self.discovery_prefix}/select/brizlabs_{dev_id}_work_mode/config",
                {
                    "unique_id": f"brizlabs_{dev_id}_work_mode",
                    "name": "Work Mode",
                    "state_topic": f"{prefix}/prop/work_mode",
                    "command_topic": f"{prefix}/set/work_mode",
                    "availability": availability,
                    "availability_mode": "all",
                    "options": list(WORK_MODE_COMMANDS),
                    "icon": "mdi:lightbulb-auto",
                    "device": device_info,
                },
            ),
            # Factory Scene index (0-255)
            (
                f"{self.discovery_prefix}/number/brizlabs_{dev_id}_scene_factory/config",
                {
                    "unique_id": f"brizlabs_{dev_id}_scene_factory",
                    "name": "Factory Scene",
                    "state_topic": f"{prefix}/prop/scene_factory",
                    "command_topic": f"{prefix}/set/scene_factory",
                    "availability": availability,
                    "availability_mode": "all",
                    "min": 0,
                    "max": 255,
                    "step": 1,
                    "mode": "box",
                    "icon": "mdi:sparkles",
                    "device": device_info,
                },
            ),
            # Raw scene_select hex string (lets you send/inspect exact BrizLabs scene codes)
            (
                f"{self.discovery_prefix}/text/brizlabs_{dev_id}_scene_select/config",
                {
                    "unique_id": f"brizlabs_{dev_id}_scene_select",
                    "name": "Scene Select Hex",
                    "state_topic": f"{prefix}/prop/scene_select",
                    "command_topic": f"{prefix}/set/scene_select",
                    "availability": availability,
                    "availability_mode": "all",
                    "icon": "mdi:code-tags",
                    "device": device_info,
                },
            ),
        ]

        for topic, cfg in configs:
            self.client.publish(topic, json.dumps(cfg), retain=True)
        self.discovered_devices.add(dev_id)
        log.info("[%s] Published Home Assistant MQTT Auto-Discovery configs", dev_id)

    def publish_state(self, dev: DeviceSession) -> None:
        if not self.connected or self.client is None:
            return
        self.publish_discovery(dev)
        prefix = f"{self.base_topic}/{dev.device_id}"
        self.client.publish(f"{prefix}/availability", "online" if dev.online else "offline", retain=True)
        if not dev.reported:
            return  # after a bridge restart, don't show the defaults as if the light had sent them

        # Resolve current effect name if scene_select matches a known preset
        current_hex = str(dev.state.get("scene_select", ""))
        effect_name = next((name for name, hx in SCENE_EFFECTS.items() if hx == current_hex), None)

        light_state: dict[str, Any] = {
            "state": "ON" if dev.state.get("switch_led", False) else "OFF",
            "brightness": int(dev.state.get("bright_value", 100)),
        }
        if effect_name:
            light_state["effect"] = effect_name

        self.client.publish(f"{prefix}/state", json.dumps(light_state), retain=True)
        for prop in ("color_mixture", "work_mode", "scene_factory", "scene_select", "countdown", "sensitivity"):
            if prop in dev.state:
                self.client.publish(f"{prefix}/prop/{prop}", str(dev.state[prop]), retain=True)


# ---------------------------------------------------------------------------
# Local BrizLabs MQTT Broker + Web UI
# ---------------------------------------------------------------------------

class BrizLabsLocalServer:
    def __init__(self, mqtt_bind: str, mqtt_port: int, web_bind: str, web_port: int) -> None:
        self.mqtt_bind = mqtt_bind
        self.mqtt_port = mqtt_port
        self.web_bind = web_bind
        self.web_port = web_port
        self.devices: dict[str, DeviceSession] = {}
        self.recent_logs: list[str] = []
        self.ha: HomeAssistantBridge | None = None

    def record_log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        self.recent_logs.append(f"[{ts}] {msg}")
        if len(self.recent_logs) > 120:
            self.recent_logs = self.recent_logs[-120:]

    async def handle_ha_command(self, device_id: str, prop: str, payload: str) -> None:
        dev = self.devices.get(device_id)
        if not dev or not dev.online:
            log.warning("HA command for offline/unknown device %s (%s=%s)", device_id, prop, payload)
            return

        data: dict[str, Any] = {}
        if prop == "json":
            try:
                cmd = json.loads(payload)
            except json.JSONDecodeError:
                log.warning("Invalid JSON light command: %s", payload)
                return
            if "state" in cmd:
                data["switch_led"] = str(cmd["state"]).upper() == "ON"
            if "brightness" in cmd:
                bright = max(1, min(100, int(cmd["brightness"])))
                data["bright_value"] = bright
                # Also update brightness inside active scene_select hex if it matches the observed format
                cur_scene = str(dev.state.get("scene_select", ""))
                if len(cur_scene) in (17, 18) and cur_scene[:2].isalnum():
                    bright_1000 = int(round(bright * 10))
                    data["scene_select"] = f"{cur_scene[:2]}{bright_1000:04x}{cur_scene[6:]}"
            if "effect" in cmd and cmd["effect"] in SCENE_EFFECTS:
                data["scene_select"] = SCENE_EFFECTS[cmd["effect"]]
                data["switch_led"] = True
        elif prop == "switch_led":
            data["switch_led"] = payload.lower() in ("1", "true", "on")
        elif prop in ("bright_value", "color_mixture", "scene_factory", "countdown", "sensitivity", "device_music"):
            data[prop] = int(float(payload))
        elif prop == "work_mode":
            # Translate the reported name Home Assistant shows into the command the light accepts
            data["work_mode"] = WORK_MODE_COMMANDS.get(payload, payload)
        else:
            data[prop] = payload

        if data:
            # Home Assistant gets the new state when the light confirms it with a property/report
            await dev.send_property_set(data)
            self.record_log(f"HA -> {device_id}: {json.dumps(data)}")

    async def handle_mqtt_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        peer_ip = peer[0] if peer else "unknown"
        session: DeviceSession | None = None

        try:
            while True:
                fixed = await reader.readexactly(1)
                pkt_type = (fixed[0] >> 4) & 0x0F
                flags = fixed[0] & 0x0F
                rem_len = await read_remaining_length(reader)
                body = await reader.readexactly(rem_len) if rem_len > 0 else b""

                if pkt_type == 1:  # CONNECT
                    proto_name, idx = decode_mqtt_str(body, 0)
                    proto_lvl = body[idx]
                    connect_flags = body[idx + 1]
                    keepalive = struct.unpack("!H", body[idx + 2 : idx + 4])[0]
                    idx += 4
                    client_id, idx = decode_mqtt_str(body, idx)
                    username = ""
                    if connect_flags & 0x04:  # Will flag
                        _, idx = decode_mqtt_str(body, idx)
                        _, idx = decode_mqtt_str(body, idx)
                    if connect_flags & 0x80:  # Username flag
                        username, idx = decode_mqtt_str(body, idx)

                    # The official BrizLabs phone app also resolves mqtt.brizlabs.com and connects with
                    # client_id "app_<account>|<ts>". It is not a light, so refuse it instead of
                    # registering a phantom device in Home Assistant.
                    if client_id.startswith("app_"):
                        log.info("Refusing BrizLabs phone app connection from %s (client_id=%s)", peer_ip, client_id)
                        self.record_log(f"REFUSED app client ({peer_ip})")
                        writer.write(b"\x20\x02\x00\x05")  # CONNACK: not authorized
                        await writer.drain()
                        return

                    # Extract BrizLabs device ID from client_id ("rlink_<id>|<ts>") or username ("<id>|signMethod=...")
                    raw_id = client_id.split("|", 1)[0]
                    if raw_id.startswith("rlink_"):
                        dev_id = raw_id[len("rlink_") :]
                    elif username and "|" in username:
                        dev_id = username.split("|", 1)[0]
                    else:
                        dev_id = raw_id or f"dev_{peer_ip.replace('.', '_')}"

                    # Preserve prior cached state if reconnecting
                    old = self.devices.get(dev_id)
                    session = DeviceSession(
                        device_id=dev_id,
                        client_id=client_id,
                        peer_ip=peer_ip,
                        writer=writer,
                        pid=old.pid if old else "MV2vjpcpei24Dj",
                        version=old.version if old else "1.0.4",
                        state=dict(old.state) if old else DeviceSession(dev_id, client_id, peer_ip, writer).state,
                        reported=old.reported if old else False,
                        pending=dict(old.pending) if old else {},
                    )
                    if old:
                        # Continue the numbering: the light ignores packet IDs it has seen before
                        session._next_pid = old._next_pid
                        old.stop_watching()
                    self.devices[dev_id] = session
                    if session.pending:
                        session.watch_pending()  # a command was cut off by the reconnect
                    log.info(
                        "[%s] CONNECT from %s (proto=%s v%d, keepalive=%ds, client_id=%s)",
                        dev_id, peer_ip, proto_name, proto_lvl, keepalive, client_id,
                    )
                    self.record_log(f"CONNECT {dev_id} ({peer_ip})")

                    # Send CONNACK (accepted)
                    writer.write(b"\x20\x02\x00\x00")
                    await writer.drain()
                    if self.ha:
                        self.ha.publish_state(session)

                elif pkt_type == 8:  # SUBSCRIBE
                    packet_id = struct.unpack("!H", body[0:2])[0]
                    idx = 2
                    granted = bytearray()
                    while idx < len(body):
                        topic, idx = decode_mqtt_str(body, idx)
                        req_qos = body[idx]
                        idx += 1
                        if session:
                            session.subscriptions.add(topic)
                            session.last_seen = time.time()
                        granted.append(min(req_qos, 1))
                        log.debug("[%s] SUBSCRIBE %s (qos=%d)", session.device_id if session else peer_ip, topic, req_qos)
                    suback_body = struct.pack("!H", packet_id) + bytes(granted)
                    writer.write(b"\x90" + encode_remaining_length(len(suback_body)) + suback_body)
                    await writer.drain()

                elif pkt_type == 10:  # UNSUBSCRIBE
                    packet_id = struct.unpack("!H", body[0:2])[0]
                    writer.write(b"\xb0\x02" + struct.pack("!H", packet_id))
                    await writer.drain()

                elif pkt_type == 3:  # PUBLISH
                    qos = (flags >> 1) & 0x03
                    topic, idx = decode_mqtt_str(body, 0)
                    packet_id = None
                    if qos > 0:
                        packet_id = struct.unpack("!H", body[idx : idx + 2])[0]
                        idx += 2
                    payload_bytes = body[idx:]
                    if qos == 1 and packet_id is not None:
                        writer.write(b"\x40\x02" + struct.pack("!H", packet_id))
                        await writer.drain()

                    if session:
                        session.last_seen = time.time()
                        await self._handle_device_publish(session, topic, payload_bytes)

                elif pkt_type == 4:  # PUBACK
                    if session:
                        session.last_seen = time.time()

                elif pkt_type == 12:  # PINGREQ
                    if session:
                        session.last_seen = time.time()
                    writer.write(b"\xd0\x00")  # PINGRESP
                    await writer.drain()

                elif pkt_type == 14:  # DISCONNECT
                    log.info("[%s] Clean DISCONNECT", session.device_id if session else peer_ip)
                    break

                else:
                    log.debug("[%s] Ignoring MQTT packet type %d", session.device_id if session else peer_ip, pkt_type)

        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        except Exception as exc:
            log.warning("[%s] Connection error: %s", session.device_id if session else peer_ip, exc)
        finally:
            if session and self.devices.get(session.device_id) is session:
                session.online = False
                log.info("[%s] Offline (%s)", session.device_id, peer_ip)
                self.record_log(f"OFFLINE {session.device_id} ({peer_ip})")
                if self.ha:
                    self.ha.publish_state(session)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_device_publish(self, dev: DeviceSession, topic: str, payload_bytes: bytes) -> None:
        text = payload_bytes.decode("utf-8", errors="replace")
        log.info("[%s] RX %s -> %s", dev.device_id, topic, text[:300])
        self.record_log(f"RX {dev.device_id} {topic.split('/')[-2]}/{topic.split('/')[-1]}: {text[:180]}")

        try:
            msg = json.loads(text)
        except json.JSONDecodeError:
            return

        msg_id = msg.get("msgId", "")
        now_ts = int(time.time())

        if topic.endswith("/thing/property/report"):
            header = msg.get("header") or {}
            if "pid" in header:
                dev.pid = str(header["pid"])
            if "version" in header:
                dev.version = str(header["version"])

            data = msg.get("data") or {}
            for key, entry in data.items():
                if isinstance(entry, dict):
                    # Entries without a value (the light reports work_mode "music" this way) keep the cached state
                    if "value" in entry:
                        dev.state[key] = entry["value"]
                else:
                    dev.state[key] = entry
            if data:
                dev.reported = True
            dev.confirm(data)

            # Reply with report_response if ack requested
            if (msg.get("sys") or {}).get("ack") == 1:
                resp = {
                    "msgId": msg_id,
                    "ts": now_ts,
                    "version": "1.0",
                    "topic": None,
                    "sys": None,
                    "data": None,
                    "code": 0,
                }
                await dev.send_publish(
                    f"rlink/{dev.device_id}/thing/property/report_response",
                    json.dumps(resp, separators=(",", ":")).encode("utf-8"),
                    qos=1,
                )

            if self.ha:
                self.ha.publish_state(dev)

        elif topic.endswith("/thing/model/get"):
            pid = (msg.get("data") or {}).get("pid") or dev.pid
            dev.pid = str(pid)
            resp = {
                "msgId": msg_id,
                "ts": now_ts,
                "version": "1.0",
                "topic": None,
                "sys": None,
                "data": {
                    "profile": {"productId": dev.pid, "version": dev.version},
                    "properties": DEFAULT_MODEL_PROPERTIES,
                },
                "code": 0,
            }
            await dev.send_publish(
                f"rlink/{dev.device_id}/thing/model/get_response",
                json.dumps(resp, separators=(",", ":")).encode("utf-8"),
                qos=1,
            )

        elif topic.endswith("/sys/time/get"):
            resp = {
                "msgId": msg_id,
                "ts": now_ts,
                "version": "1.0",
                "data": {"ts": now_ts},
                "code": 0,
            }
            await dev.send_publish(
                f"rlink/{dev.device_id}/sys/time/get_response",
                json.dumps(resp, separators=(",", ":")).encode("utf-8"),
                qos=1,
            )

    # -----------------------------------------------------------------------
    # Minimal Built-in Web UI & REST API (zero extra dependencies)
    # -----------------------------------------------------------------------
    async def handle_http(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            req_line = (await reader.readline()).decode("utf-8", errors="replace").strip()
            if not req_line:
                return
            parts = req_line.split(" ")
            method, path = parts[0], parts[1] if len(parts) > 1 else "/"

            content_length = 0
            while True:
                hdr = (await reader.readline()).decode("utf-8", errors="replace").strip()
                if not hdr:
                    break
                if hdr.lower().startswith("content-length:"):
                    content_length = int(hdr.split(":", 1)[1].strip())

            body = await reader.readexactly(content_length) if content_length > 0 else b""

            if method == "GET" and path == "/api/devices":
                payload = {
                    "ha_connected": bool(self.ha and self.ha.connected),
                    "effects": SCENE_EFFECTS,
                    "devices": {
                        dev_id: {
                            "device_id": d.device_id,
                            "ip": d.peer_ip,
                            "pid": d.pid,
                            "version": d.version,
                            "online": d.online,
                            "last_seen": int(d.last_seen),
                            "state": d.state,
                        }
                        for dev_id, d in self.devices.items()
                    },
                    "logs": self.recent_logs[-40:],
                }
                await self._send_http(writer, 200, "application/json", json.dumps(payload).encode("utf-8"))
                return

            if method == "POST" and path.startswith("/api/devices/") and path.endswith("/set"):
                dev_id = path[len("/api/devices/") : -len("/set")]
                dev = self.devices.get(dev_id)
                if not dev or not dev.online:
                    await self._send_http(writer, 404, "application/json", b'{"error":"device offline or not found"}')
                    return
                data = json.loads(body.decode("utf-8"))
                await dev.send_property_set(data)
                self.record_log(f"WEB -> {dev_id}: {json.dumps(data)}")
                await self._send_http(writer, 200, "application/json", json.dumps({"ok": True, "state": dev.state}).encode("utf-8"))
                return

            if method == "GET" and path == "/":
                await self._send_http(writer, 200, "text/html; charset=utf-8", WEB_UI_HTML.encode("utf-8"))
                return

            await self._send_http(writer, 404, "text/plain", b"Not Found")
        except Exception as exc:
            log.debug("HTTP error: %s", exc)
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _send_http(self, writer: asyncio.StreamWriter, code: int, content_type: str, body: bytes) -> None:
        reason = {200: "OK", 404: "Not Found", 500: "Error"}.get(code, "OK")
        headers = (
            f"HTTP/1.1 {code} {reason}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("utf-8")
        writer.write(headers + body)
        await writer.drain()

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        self.ha = HomeAssistantBridge(
            host=os.environ.get("HA_MQTT_HOST", "").strip(),
            port=int(os.environ.get("HA_MQTT_PORT", "1883")),
            username=os.environ.get("HA_MQTT_USER") or None,
            password=os.environ.get("HA_MQTT_PASS") or None,
            discovery_prefix=os.environ.get("HA_DISCOVERY_PREFIX", "homeassistant"),
            base_topic=os.environ.get("BRIDGE_BASE_TOPIC", "brizlabs"),
            loop=loop,
            command_cb=self.handle_ha_command,
            devices_cb=lambda: list(self.devices.values()),
        )
        self.ha.start()

        mqtt_srv = await asyncio.start_server(self.handle_mqtt_client, self.mqtt_bind, self.mqtt_port)
        web_srv = await asyncio.start_server(self.handle_http, self.web_bind, self.web_port)

        log.info("BrizLabs local MQTT broker listening on %s:%d", self.mqtt_bind, self.mqtt_port)
        log.info("BrizLabs local Web UI listening on http://%s:%d", self.web_bind, self.web_port)

        stop_event = asyncio.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

        try:
            async with mqtt_srv, web_srv:
                await stop_event.wait()
        except asyncio.CancelledError:
            pass
        finally:
            if self.ha:
                self.ha.stop()


WEB_UI_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>BrizLabs Local Control</title>
<style>
  body { font-family: system-ui, sans-serif; background: #0f172a; color: #e2e8f0; max-width: 900px; margin: 24px auto; padding: 0 16px; }
  h1 { font-size: 1.5rem; margin-bottom: 4px; }
  .sub { color: #94a3b8; font-size: 0.9rem; margin-bottom: 20px; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 16px; margin-bottom: 16px; }
  .row { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; margin: 10px 0; }
  button { background: #2563eb; color: #fff; border: 0; border-radius: 6px; padding: 8px 14px; cursor: pointer; font-weight: 600; }
  button.off { background: #475569; }
  input[type=text], select { background: #0f172a; color: #e2e8f0; border: 1px solid #475569; border-radius: 6px; padding: 6px 10px; }
  .badge { font-size: 0.78rem; padding: 3px 8px; border-radius: 999px; background: #065f46; color: #a7f3d0; }
  .badge.off { background: #7f1d1d; color: #fecaca; }
  pre { background: #020617; padding: 12px; border-radius: 8px; overflow-x: auto; font-size: 0.8rem; max-height: 260px; }
</style>
</head>
<body>
  <h1>BrizLabs Local MQTT Bridge</h1>
  <div class="sub" id="status">Loading...</div>
  <div id="devices"></div>
  <div class="card">
    <strong>Recent Protocol Log</strong>
    <pre id="logs"></pre>
  </div>
<script>
async function sendCmd(id, data) {
  await fetch('/api/devices/' + encodeURIComponent(id) + '/set', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data)
  });
  setTimeout(refresh, 1200);  // give the light time to confirm
}
async function refresh() {
  const res = await fetch('/api/devices');
  const json = await res.json();
  document.getElementById('status').textContent =
    'Home Assistant MQTT: ' + (json.ha_connected ? 'Connected' : 'Not connected (configure HA_MQTT_HOST)') +
    ' | Devices: ' + Object.keys(json.devices).length;
  const wrap = document.getElementById('devices');
  const devs = Object.values(json.devices);
  if (!devs.length) {
    wrap.innerHTML = '<div class="card">Waiting for BrizLabs lights to connect to port 1883 (point <code>mqtt.brizlabs.com</code> here via UniFi Local DNS and power-cycle a light string)...</div>';
  } else {
    wrap.innerHTML = devs.map(d => {
      const s = d.state || {};
      const opts = Object.entries(json.effects).map(([k,v]) =>
        `<option value="${v}" ${s.scene_select===v?'selected':''}>${k} (${v})</option>`).join('');
      return `<div class="card">
        <div class="row">
          <strong>${d.device_id}</strong> <span>(${d.ip})</span>
          <span class="badge ${d.online?'':'off'}">${d.online?'ONLINE':'OFFLINE'}</span>
        </div>
        <div class="row">
          <button onclick='sendCmd("${d.device_id}", {switch_led: true})'>Turn ON</button>
          <button class="off" onclick='sendCmd("${d.device_id}", {switch_led: false})'>Turn OFF</button>
          <label>Brightness (${s.bright_value ?? 100}%):
            <input type="range" min="1" max="100" value="${s.bright_value ?? 100}"
              onchange='sendCmd("${d.device_id}", {bright_value: Number(this.value)})' />
          </label>
          <label>Color Mix (${s.color_mixture ?? 50}%):
            <input type="range" min="1" max="100" value="${s.color_mixture ?? 50}"
              onchange='sendCmd("${d.device_id}", {color_mixture: Number(this.value)})' />
          </label>
        </div>
        <div class="row">
          <select onchange='sendCmd("${d.device_id}", {scene_select: this.value, switch_led: true})'>${opts}</select>
          <input type="text" id="hex_${d.device_id}" value="${s.scene_select ?? '2003e803e80000000'}" size="22" />
          <button onclick='sendCmd("${d.device_id}", {scene_select: document.getElementById("hex_${d.device_id}").value})'>Send scene_select</button>
        </div>
      </div>`;
    }).join('');
  }
  document.getElementById('logs').textContent = (json.logs || []).join('\\n');
}
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    srv = BrizLabsLocalServer(
        mqtt_bind=os.environ.get("MQTT_BIND", "0.0.0.0"),
        mqtt_port=int(os.environ.get("MQTT_PORT", "1883")),
        web_bind=os.environ.get("WEB_BIND", "0.0.0.0"),
        web_port=int(os.environ.get("WEB_PORT", "8088")),
    )
    try:
        asyncio.run(srv.run())
    except KeyboardInterrupt:
        sys.exit(0)
