# BrizLabs Local MQTT Bridge for Home Assistant

Replaces `mqtt.brizlabs.com:1883` locally on your LAN so BrizLabs / Rinocloud (`44:4a:d6`, `rlink`) Wi-Fi Christmas lights run **100% locally** and auto-discover into **Home Assistant** via MQTT Discovery—no cloud account, no soldering, no reflashing.

## How It Works
1. Your router / local DNS server overrides DNS for `mqtt.brizlabs.com` to point at the host running this bridge.
2. When the lights connect to port `1883`, `brizlabs_bridge.py` accepts their dynamic `hmacSha1` MQTT credentials, replies to `property/report` ACKs and `model/get` schema queries, and tracks their live state.
3. The bridge connects as a standard MQTT client to your existing Home Assistant Mosquitto broker and publishes **Home Assistant MQTT Auto-Discovery** configs for every connected light string (`light` entity with power/brightness/effects, plus `Color Mixture`, `Work Mode`, `Factory Scene`, and raw `Scene Select Hex` entities).
4. A built-in Web UI on port `8088` lets you test commands and inspect live protocol messages immediately.

---

## Quick Test (Python)

1. Install the single dependency:
   ```bash
   pip install -r requirements.txt
   ```
2. Start the bridge (pointing `HA_MQTT_HOST` at your Home Assistant Mosquitto broker, or leave blank for Web UI-only mode):
   ```powershell
   $env:HA_MQTT_HOST="192.168.1.100"
   $env:HA_MQTT_USER="your_mqtt_user"   # omit if anonymous
   $env:HA_MQTT_PASS="your_mqtt_pass"   # omit if anonymous
   python brizlabs_bridge.py
   ```
3. Add a **Local DNS Record** on your router (e.g., UniFi *Settings → Routing → DNS*, Pi-hole, or AdGuard Home):
   - **Domain Name:** `mqtt.brizlabs.com`
   - **IP Address:** `<IP running brizlabs_bridge.py>`
4. **Power-cycle a light string.**
   - Within ~5 seconds it connects locally, appears at **`http://localhost:8088`**, and auto-discovers inside **Home Assistant → Settings → Devices & Services → MQTT**.

---

## Permanent Deployment (Docker)

1. Copy `.env.example` to `.env` and fill in your Home Assistant Mosquitto broker IP and credentials:
   ```bash
   cp .env.example .env
   ```
2. Start the container:
   ```bash
   docker compose up -d --build
   ```
   *(If your Docker host already binds host port `1883` for Mosquitto, uncomment the `macvlan` section in `docker-compose.yml` to assign this container its own LAN IP on port `1883`, or deploy on a host where port `1883` is free.)*
3. Point your router's Local DNS record for `mqtt.brizlabs.com` to the container/host IP and power-cycle the lights.

> **Reverting to cloud:** Deleting the `mqtt.brizlabs.com` Local DNS override and power-cycling the lights immediately restores the official BrizLabs app.

## Customizing Scene Presets
- Use the **Scene Select Hex** entity in Home Assistant (or the Web UI at port `8088`) to test hex codes such as `2003e803e80000000` (Steady), `2103e8000000000000`, `2303e800000100000`, etc.
- Edit `SCENE_EFFECTS` near the top of `brizlabs_bridge.py` to name your favorite presets for the Home Assistant Effects dropdown.
