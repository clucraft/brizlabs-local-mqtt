# BrizLabs Local MQTT Bridge for Home Assistant

Run BrizLabs Wi-Fi Christmas lights **entirely on your own network** and control them from **Home Assistant**. There's no cloud, no soldering and no reflashing. The lights keep their stock firmware: you point one DNS name at this bridge, and it takes the place of BrizLabs' cloud server.

As far as the author knows, this is the only local-control option for these lights.

- [Is this for my lights?](#is-this-for-my-lights)
- [How it works](#how-it-works)
- [What you need](#what-you-need)
- [Setup](#setup)
- [What you get in Home Assistant](#what-you-get-in-home-assistant)
- [Controlling the lights: what we've learned](#controlling-the-lights-what-weve-learned)
- [The BrizLabs app and account](#the-brizlabs-app-and-account)
- [Blocking the lights from the internet (optional)](#blocking-the-lights-from-the-internet-optional)
- [Troubleshooting](#troubleshooting)
- [Reverting to the cloud](#reverting-to-the-cloud)
- [Protocol reference](#protocol-reference)
- [Known limitations and open questions](#known-limitations-and-open-questions)
- [Development](#development)

---

## Is this for my lights?

These are BrizLabs Wi-Fi Christmas light strings, set up through the BrizLabs phone app. They run on Rinocloud's "rlink" IoT platform. You can recognise them on your network by:

| What | Value |
|---|---|
| MAC address prefix | `44:4A:D6` (registered to Shenzhen Rinocloud). Some routers' vendor lookup labels them as something else; one UniFi console showed "BYD". |
| Wi-Fi hostname | `wlan0` |
| Device ID (in the bridge and Home Assistant) | `ct01` followed by 12 characters |
| Product ID (pid) | `MV2vjpcpei24Dj` |
| Firmware | `1.0.4` |
| Cloud server | `mqtt.brizlabs.com`, port `1883`, plain MQTT (no TLS) |

Everything below was tested on two strings with the pid and firmware above. Other BrizLabs products with a different pid may use different data points. If you try one, please open an issue with what the bridge logs.

---

## How it works

```
 BrizLabs light ──(DNS: mqtt.brizlabs.com → bridge IP)──► this bridge :1883 (acts as the cloud broker)
                                                               │
                                                               ▼
                         Home Assistant ◄──── your existing MQTT broker (e.g. Mosquitto)
```

1. Your router or local DNS server answers `mqtt.brizlabs.com` with the IP of the machine running this bridge.
2. The lights connect to that IP on TCP `1883`, the same as they would to the cloud. The bridge acts as a small MQTT 3.1.1 broker:
   - It accepts the lights' login. Their HMAC password isn't checked.
   - It answers their protocol requests: report acknowledgements, data-model queries and time requests.
   - It keeps track of each light's live state.
3. The bridge also connects as an ordinary client to the MQTT broker Home Assistant already uses. There it publishes **Home Assistant MQTT Discovery** configs, so each light string appears as a device automatically.
4. Commands from Home Assistant are translated into the lights' own `property/set` messages.
5. A small web UI and JSON API on port `8088` let you watch protocol traffic and send raw commands.

---

## What you need

- **Lights already set up on your Wi-Fi with the BrizLabs app.** The bridge can't do Wi-Fi setup or pairing.
- **A machine on the same LAN that can accept TCP 1883 on its IP address.** The lights always use port 1883. You can't change it, so the bridge has to own port 1883 on whatever IP `mqtt.brizlabs.com` points to. If that machine already runs an MQTT broker on 1883, see [Port 1883 is already in use](#port-1883-is-already-in-use).
- **An MQTT broker that Home Assistant uses,** with the MQTT integration set up in Home Assistant. The bridge connects to it with plain MQTT over TCP. A broker that only has a WebSockets listener won't work; see [step 2](#2-make-sure-the-bridge-can-reach-your-mqtt-broker).
- **Local DNS you control:** a router with local DNS records (UniFi, OPNsense, pfSense, OpenWrt, and so on), Pi-hole, or AdGuard Home. The lights use the DNS server they get from DHCP, so the override has to be on that server.
- **Docker,** or Python 3 with `paho-mqtt`. The Docker image uses Python 3.12.

---

## Setup

### 1. Run the bridge

#### Docker (recommended)

```bash
git clone https://github.com/clucraft/brizlabs-local-mqtt.git
cd brizlabs-local-mqtt
cp .env.example .env      # then edit .env (see the settings table below)
docker compose up -d --build
docker logs -f brizlabs-local-bridge
```

Settings (environment variables):

| Variable | Default | Purpose |
|---|---|---|
| `HA_MQTT_HOST` | *(empty)* | Your Home Assistant MQTT broker. If empty, only the web UI runs (no Home Assistant). |
| `HA_MQTT_PORT` | `1883` | Broker port. It must be a plain MQTT listener, not WebSockets. |
| `HA_MQTT_USER` / `HA_MQTT_PASS` | *(empty)* | Broker login. Leave empty for anonymous access. |
| `HA_DISCOVERY_PREFIX` | `homeassistant` | Home Assistant's discovery prefix. |
| `BRIDGE_BASE_TOPIC` | `brizlabs` | Topic prefix for the bridge's own state and command topics. |
| `MQTT_BIND` / `MQTT_PORT` | `0.0.0.0` / `1883` | Where the lights connect. Leave the port at 1883. |
| `WEB_BIND` / `WEB_PORT` | `0.0.0.0` / `8088` | Web UI and API. |
| `WEB_ADVERTISE_HOST` | `localhost` | Host used for the "Visit device" link in Home Assistant. Set it to the bridge's LAN IP. |
| `LOG_LEVEL` | `INFO` | `DEBUG` also logs subscribes and pings. |

`docker-compose.yml` sets `WEB_PORT` directly. To change it, or anything else specific to your machine, put a `docker-compose.override.yml` next to it. Compose picks that file up automatically, and git doesn't track it. For example, to move the web UI to 8089 when 8088 is taken:

```yaml
services:
  brizlabs-local-bridge:
    environment:
      WEB_PORT: "8089"
      WEB_ADVERTISE_HOST: "192.168.1.50"   # this machine's LAN IP
    ports: !override                       # needs Docker Compose 2.24 or newer
      - "1883:1883"
      - "8089:8089"
```

#### Python (quick test)

```bash
pip install -r requirements.txt
HA_MQTT_HOST=192.168.1.100 python brizlabs_bridge.py      # PowerShell: $env:HA_MQTT_HOST="192.168.1.100"; python brizlabs_bridge.py
```

### 2. Make sure the bridge can reach your MQTT broker

Open `http://<bridge-ip>:8088/api/devices`. `"ha_connected": true` means the bridge is logged in to your broker.

If it stays `false`, check `docker logs brizlabs-local-bridge`. One common cause is a broker that only listens for **WebSockets** on that port; Home Assistant's own clients can work that way, but this bridge can't. With Mosquitto, add a plain listener and point `HA_MQTT_PORT` at it:

```
# mosquitto.conf
listener 1884
protocol mqtt
```

Home Assistant itself must have the **MQTT integration** set up against the same broker (*Settings → Devices & services → Add integration → MQTT*). Otherwise the discovered devices won't appear.

### 3. Point `mqtt.brizlabs.com` at the bridge

Add a local DNS record (an A record) for **`mqtt.brizlabs.com` → the bridge's LAN IP**:

- **UniFi Network 9.x** (tested on a Dream Router 7): *Settings → Policy Engine → Policy Table → Create New Policy → DNS*, type **Host (A)**. Older UniFi versions have this under *Settings → Routing → DNS*.
- **Pi-hole:** *Local DNS → DNS Records*.
- **AdGuard Home:** *Filters → DNS rewrites*.

Check it from any machine on the LAN:

```bash
nslookup mqtt.brizlabs.com <your-router-or-dns-ip>     # should return the bridge's IP
```

### 4. Power-cycle each light string

Unplug each string's controller and plug it back in. Strings that are already running keep their existing connection to the real cloud until they restart. In testing, a string connected to the bridge about **25 seconds after power-on**.

Each string then shows up:

- in the bridge's web UI at `http://<bridge-ip>:8088`
- in Home Assistant, as a device called **BrizLabs Lights XXXX** (the last 4 characters of its device ID), under *Settings → Devices & services → MQTT*

To find out which physical string is which, toggle one from Home Assistant and look. Then rename the devices or entities in Home Assistant, for example to "Porch lights" and "Garage lights".

---

## What you get in Home Assistant

Each string becomes one device with these entities (`xxxx` is the last 4 characters of the device ID, lowercase):

| Entity | Type | What it does |
|---|---|---|
| `light.brizlabs_lights_xxxx` | Light (JSON schema) | On/off, brightness 1–100 %, and an **effect** list (`Steady (Warm/Mix)`, `Steady (Color 1)`, `Effect 21` … `Effect 28`). |
| `select.brizlabs_lights_xxxx_work_mode` | Select | `white`, `dynamic`, `custom`, `music`. See [Work modes](#work-modes). |
| `number.brizlabs_lights_xxxx_color_mixture` | Number 1–100 | Blend between warm white and multicolor. |
| `number.brizlabs_lights_xxxx_factory_scene` | Number 0–255 | Factory scene index. |
| `text.brizlabs_lights_xxxx_scene_select_hex` | Text | Raw `scene_select` code. Read or send exact scene codes; see [scene_select format](#scene_select-format). |

Availability follows two things: whether the bridge is connected (`brizlabs/bridge/status`) and whether that string is connected to the bridge.

---

## Controlling the lights: what we've learned

### Work modes

The lights **accept one set of names and report back another.** The bridge hides this: Home Assistant shows the names the light reports, and the bridge sends the matching command.

| Home Assistant option (what the light reports) | Command the bridge sends | Notes |
|---|---|---|
| `white` | `white` | Steady white. The normal mode. |
| `dynamic` | `colour` | The light's colour mode. |
| `custom` | `scene` | Plays the scene in `scene_select`, which is how **effects** run. |
| `music` | `music` | Sound-reactive mode. The light reports it as an entry with no value. |

The lights **reject any other string** and fall back to `white`.

### Effects need work mode `custom`

Choosing an effect on the light entity only changes `scene_select`. The string keeps reporting work mode `white` until you also set **Work Mode** to `custom`. In an automation:

```yaml
actions:
  - action: light.turn_on
    target:
      entity_id: light.brizlabs_lights_xxxx
    data:
      effect: "Effect 22"
  - action: select.select_option
    target:
      entity_id: select.brizlabs_lights_xxxx_work_mode
    data:
      option: custom
```

To go back to steady white, select the effect `Steady (Warm/Mix)`, then set Work Mode back to `white`.

The effect names `Effect 21`–`Effect 28` are the scene numbers; they haven't been matched to the names in the BrizLabs app yet. You can rename them, or add your own codes, in `SCENE_EFFECTS` at the top of `brizlabs_bridge.py`.

### scene_select format

`scene_select` is a hex string, for example `2000c803e80000000`:

| Part | Example | Meaning |
|---|---|---|
| Characters 1–2 | `20` | Mode: `20` = steady; `21`–`28` = built-in effects. |
| Characters 3–6 | `00c8` | Brightness, `0000`–`03e8` (0–1000). `00c8` = 200 = 20 %. |
| Characters 7–10 | `03e8` | Parameter. For steady mode, `03e8` (non-zero) = warm/mix and `0000` = colour 1. |
| The rest | `0000000` | 7–8 characters; meaning unknown. |

When you change brightness, the bridge also rewrites the brightness digits of the current `scene_select`, so the scene keeps the new level. Examples seen on real strings:

- `2000c803e80000000`: steady warm white at 20 %
- `2003e803e80000000`: steady warm white at 100 %
- `2203e800000000000`: effect 22 at 100 %

### Schedules and timers

**Timers set in the BrizLabs app stop working once the lights are local.** The lights' data model has no schedule data point. The only timer on the device is `countdown`, a one-shot timer of up to 86,400 seconds. So app schedules appear to run in BrizLabs' cloud, which sends the on and off commands, and those can't reach the lights any more.

Rebuild them as Home Assistant automations instead. For example:

```yaml
- alias: Christmas lights on at 5:30 PM
  triggers:
    - trigger: time
      at: "17:30:00"        # or: trigger: sun / event: sunset
  actions:
    - action: light.turn_on
      target:
        entity_id:
          - light.brizlabs_lights_aaaa
          - light.brizlabs_lights_bbbb

- alias: Christmas lights off at 7:30 AM
  triggers:
    - trigger: time
      at: "07:30:00"
  actions:
    - action: light.turn_off
      target:
        entity_id:
          - light.brizlabs_lights_aaaa
          - light.brizlabs_lights_bbbb
```

`light.turn_on` with no brightness brings a string back at its last brightness and mode.

---

## The BrizLabs app and account

- **At home, the app stops working for control.** The phone app also looks up `mqtt.brizlabs.com`, so on your Wi-Fi it connects to the bridge too. It logs in with a client ID like `app_<account>|<timestamp>`. The bridge refuses these connections; older versions registered the app as a phantom light with fake values.
- **Away from home, the app reaches the real cloud,** where your strings show as offline.
- **Keep your BrizLabs account and the app**, even if you uninstall the app for now. You need them to:
  - put a string back on Wi-Fi after a factory reset or a Wi-Fi name or password change
  - add (pair) new strings
  - design custom scenes, and use anything else the bridge doesn't expose

  Using the app for these with the bridge in place hasn't been tested. The safe way is to remove the DNS record temporarily ([Reverting to the cloud](#reverting-to-the-cloud)), do what you need in the app, then put the record back and power-cycle the strings.

---

## Blocking the lights from the internet (optional)

Once the strings use the bridge, you can block their internet access entirely. That way they can't reach the cloud even if the DNS override fails.

**What was tested:** a router firewall rule that drops all internet traffic (LAN → WAN, IPv4 and IPv6) from the strings' MAC addresses. LAN traffic, including DNS from the router and the connection to the bridge, was left alone. On UniFi Network 9.x this is *Policy Table → Create New Policy → Firewall*, with:

- Source zone **Internal**, source type **MAC**: each string's address
- Action **Block**
- Destination zone **External**

**Result:** the lights keep working.

- A string power-cycled with the block in place reconnected to the bridge about 25 seconds after power-on. It got the time from the bridge, came back on with the same brightness and mode, and accepted commands from Home Assistant.
- **The only internet traffic the strings tried was NTP** (time servers), both at startup and periodically while running: `time.cloudflare.com`, `izattime.xtrageo.xtracloud.cn`, `pool.ntp.org`, `stdtime.gov.hk` and `time.facebook.com`. No other cloud traffic appeared in the router's flow logs. Their DNS lookups went to the local resolver, so those aren't in this list.
- The strings don't need NTP. They ask the bridge for the time (`sys/time/get`) when they connect.

**One quirk:** after that power-cycle, the first two commands (about 2 minutes after startup) each made the string close its connection and reconnect about 2 seconds later. Both commands still took effect. The light logged `rlink_mqtt.c|mqtt_yield_thread(397): Something goes error: -605`, and later commands were fine. It was only seen once, on one string, and it's not known whether the block caused it.

---

## Troubleshooting

### A string never shows up
- Check that `nslookup mqtt.brizlabs.com` returns the bridge's IP when you ask the DNS server the lights use.
- Power-cycle the string. Strings that are already running don't look up the name again.
- Make sure nothing blocks TCP 1883 to the bridge, such as a host firewall or a VLAN rule.
- Watch `docker logs -f brizlabs-local-bridge` for a `CONNECT from ...` line.

### Entities show "unavailable"
- Check `ha_connected` at `http://<bridge-ip>:8088/api/devices`. If it's false, see [step 2](#2-make-sure-the-bridge-can-reach-your-mqtt-broker).
- Check that the string shows `"online": true` there.

### Work mode jumps back to `white`
- The light got a mode name it doesn't accept. Use the options in Home Assistant, or the commands in the [Work modes](#work-modes) table.

### An effect is selected but the string stays plain white
- Set Work Mode to `custom`; see [Effects need work mode `custom`](#effects-need-work-mode-custom).

### A phantom "BrizLabs Lights XXXX" device that never changes
- An older version of the bridge registered the BrizLabs phone app as a light. Update the bridge, then delete the device in Home Assistant: open the device page under the MQTT integration and choose *Delete*.
- If it comes back, clear its retained discovery topics on the broker, for example `mosquitto_pub -r -n -t homeassistant/light/brizlabs_<id>/config`. Also clear the matching `number/…_color_mixture`, `select/…_work_mode`, `number/…_scene_factory` and `text/…_scene_select` topics.

### An unplugged string still shows as available
- This is a known limitation. The bridge doesn't yet enforce the MQTT keepalive, so a string that loses power stays "available" until it reconnects or its old TCP connection errors out.

### Port 1883 is already in use
- The lights must reach the bridge on port 1883 at the IP the DNS record points to. Choose one:
  - Give the container its own LAN IP using the commented-out `macvlan` example in `docker-compose.yml`.
  - Run the bridge on another machine.
  - Move your existing broker to a different port or IP.

---

## Reverting to the cloud

1. Delete the `mqtt.brizlabs.com` DNS record, and the internet block if you added one.
2. Power-cycle the strings.

They reconnect to BrizLabs' cloud and the official app works normally again.

---

## Protocol reference

For anyone extending the bridge. Everything here was observed from real strings with pid `MV2vjpcpei24Dj`, firmware `1.0.4`.

**Connection**
- MQTT 3.1.1 over plain TCP to `mqtt.brizlabs.com:1883`, keepalive 50 s.
- Client ID: `rlink_<deviceId>|<timestamp>`. Username: `<deviceId>|signMethod=hmacSha1…`. Password: an HMAC, which the bridge accepts without checking.
- The light's clock starts at `1609459200` (2021-01-01 00:00 UTC) at power-on until it's synced. So the timestamp in the client ID is roughly the seconds since boot.
- The light syncs its clock through `sys/time/get` and tries NTP as well.

**Topics: light → broker**

| Topic | Payload and reply |
|---|---|
| `rlink/<id>/thing/property/report` | `{"msgId","ts","data":{"<code>":{"ts","value"}}}`. The first report after boot has `header: {msgType:"poweron", pid, version, bind}`. If `sys.ack == 1`, the broker replies on `…/thing/property/report_response`. |
| `rlink/<id>/thing/model/get` | `{"data":{"format":"super_mini","pid":…}}`. The broker replies on `…/thing/model/get_response` with the data-point list below. |
| `rlink/<id>/sys/time/get` | The broker replies on `…/sys/time/get_response` with `{"data":{"ts":<unix seconds>}}`. |
| `rlink/<id>/sys/log/set` | The light's own error log lines, e.g. `ERR|<time>|mqtt_client_yield.c|_handle_reconnect(111): attempt to reconnect success.` |
| `rlink/<id>/sys/event/trigger_response` | Sent after connecting; contents unknown. |

**Topics: broker → light**

- `rlink/<id>/thing/property/set`, QoS 1, with `{"msgId","ts","version":"1.0","topic":null,"sys":null,"data":{"<code>":<value>,…},"code":0}`.
- The light applies the change and confirms it with a `property/report`. It confirms every property in the command, even one that did not change.
- The light silently ignores a QoS 1 message whose MQTT packet ID it has seen before, and it remembers IDs across reconnects. The bridge therefore never restarts its numbering when a light reconnects. It resends a command that isn't confirmed within 2 seconds, up to 3 tries in total, and only reports a new state to Home Assistant once the light has confirmed it.

**Data points** (the `thing/model/get` response, captured from the real cloud):

| DP | Code | Type | Range | Access | Notes |
|---|---|---|---|---|---|
| 20 | `switch_led` | bool | | rw | Power |
| 21 | `work_mode` | enum | | rw | The model lists `scene`/`music`/`schedule`, but the real names differ; see [Work modes](#work-modes). |
| 22 | `bright_value` | int | 1–100 | rw | Brightness % |
| 25 | `scene_data` | text | | rw | Unknown; reports `1` |
| 26 | `countdown` | int | 0–86400 | rw | One-shot timer in seconds. No Home Assistant entity; untested. |
| 27 | `music_data` | text | | rw | Unknown |
| 28 | `control_data` | text | | w | Unknown |
| 101 | `scene_list` | text | | r | Unknown |
| 102 | `scene_select` | text | | rw | See [scene_select format](#scene_select-format) |
| 103 | `scene_combine` | text | | rw | Unknown |
| 104 | `scene_factory` | int | 0–255 | rw | Factory scene index |
| 105 | `device_music` | int | 0–3 | rw | Unknown; probably the music mode variant |
| 106 | `sensitivity` | int | 0–100 | rw | Probably microphone sensitivity for music mode |
| 107 | `color_mixture` | int | 1–100 | rw | Warm white ↔ multicolor blend |

**Bridge topics on your broker** (`BRIDGE_BASE_TOPIC`, default `brizlabs`):

| Topic | Direction | Content |
|---|---|---|
| `brizlabs/bridge/status` | bridge → | `online` / `offline` (retained, last will) |
| `brizlabs/<id>/availability` | bridge → | `online` / `offline` |
| `brizlabs/<id>/state` | bridge → | Light JSON: `{"state":"ON","brightness":20,"effect":…}` |
| `brizlabs/<id>/prop/<code>` | bridge → | `color_mixture`, `work_mode`, `scene_factory`, `scene_select`, `countdown`, `sensitivity` |
| `brizlabs/<id>/set` | → bridge | Light JSON command: `state`, `brightness`, `effect` |
| `brizlabs/<id>/set/<code>` | → bridge | One data point, e.g. `brizlabs/<id>/set/color_mixture` with `40` |

**Web UI and API** (no authentication, so keep it on your LAN):
- `GET /`: web UI with live state, buttons and the protocol log.
- `GET /api/devices`: JSON with each device's state, `ha_connected` and recent log lines.
- `POST /api/devices/<id>/set`: send raw data points, e.g. `{"switch_led": true, "bright_value": 40}`.

---

## Known limitations and open questions

- Tested only on pid `MV2vjpcpei24Dj` with firmware `1.0.4`.
- These data points haven't been decoded:
  - colour selection in `dynamic` mode
  - custom scenes (`scene_data`, `scene_combine`, `control_data`)
  - music mode details (`music_data`, `device_music`)
- `Effect 21`–`28` aren't matched to the names in the app.
- `countdown` and `sensitivity` have no Home Assistant entities.
- There's no keepalive timeout, so unplugged strings keep showing as available.
- The web UI and API have no authentication.
- The lights only speak plain MQTT, so traffic on your LAN isn't encrypted. This is the same as with the official cloud.
- It's unknown whether app features like firmware updates or pairing work while the bridge is in place.

Issues and pull requests with new findings are welcome, especially logs from other BrizLabs products.

---

## Development

`test_bridge.py` runs an end-to-end protocol test against a local bridge on 127.0.0.1 using captured BrizLabs frames: connect, power-on report, model query, commands, and the web API. It doesn't need Home Assistant or a broker:

```bash
python test_bridge.py      # prints "ALL PROTOCOL & API TESTS PASSED!"
```
