# rs-matter-server

[![CI](https://github.com/mrfyda/rs-matter-server/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mrfyda/rs-matter-server/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/mrfyda/rs-matter-server)](https://github.com/mrfyda/rs-matter-server/releases)

**A small Matter server for Home Assistant, written in Rust.**

[Matter](https://www.home-assistant.io/integrations/matter/) is a standard for
smart home devices. Lights, plugs, locks and sensors of many brands use it, and
they work over your own network. Home Assistant does not talk to these devices
itself. It needs a *Matter server*: a program in the background that adds the
devices, controls them and reports their changes.

The usual one is [matterjs-server](https://github.com/matter-js/matterjs-server).
This project does the same job and has the same API, so Home Assistant can use it
without changes. The difference is memory: **about 11 MiB instead of 200 MiB**
([how we measured](#memory-and-speed)). That matters on a small computer that is
always on, such as a Raspberry Pi.

## Get started

You need:

- a 64-bit Linux computer with Docker, on the same network as your devices.
  Docker Desktop on a Mac or on Windows does not work: it runs containers in a
  virtual machine, where they cannot find the devices
- IPv6 turned on in that computer. Your internet connection does not need it
- Home Assistant
- for Thread devices, a Thread border router, such as a HomePod mini, a Nest Hub
  (2nd gen) or Home Assistant's own

> [!IMPORTANT]
> A new server does not know the devices of your current Matter server. If you
> have one, read [Move from matterjs-server](#move-from-matterjs-server) first.

### 1. Start the server

```bash
mkdir rs-matter-server && cd rs-matter-server
curl -O https://raw.githubusercontent.com/mrfyda/rs-matter-server/main/docker-compose.yml
docker compose up -d
```

Then ask the server how it is:

```bash
curl http://localhost:5580/health
```

```json
{"nodes":0,"schema_version":13,"status":"ok"}
```

`nodes` is the number of devices it knows. In the log, `Bluetooth is unavailable`
is normal on a computer without an adapter.

### 2. Connect Home Assistant

1. In Home Assistant, open **Settings** > **Devices & services**.
2. Add the **Matter** integration.
3. If Home Assistant asks for the connection method, clear **Use the official
   Matter Server Supervisor app**.
4. Enter `ws://<address of the server>:5580/ws` as the URL.

### 3. Add your first device

You need the Home Assistant app on your phone, with Bluetooth turned on.

1. In the app, open **Settings** > **Connectivity** > **Matter**.
2. Select **Add device**.
3. If the device is already in Apple Home or Google Home, select **Yes. It's
   already in use.** You can then control it from both.
4. Follow the instructions in the app.

The phone connects to a new device over its own Bluetooth, so the server does not
need an adapter. Home Assistant's
[Matter guide](https://www.home-assistant.io/integrations/matter/#adding-a-matter-device-to-home-assistant)
has more detail.

### If something does not work

Read the log first: `docker compose logs`.

| What you see | What to do |
|---|---|
| `Address already in use`, and the server restarts again and again | Another Matter server on the computer uses port 5540 or 5580. Stop it, or set `MATTER_PORT` and `LISTEN_ADDRESS`. |
| Home Assistant cannot connect | From the computer that runs Home Assistant, open `http://<address of the server>:5580/health`. If there is no answer, look for a firewall. |
| A device is not found | Make sure that the device and the server are on the same network, and that IPv6 is on. If the computer has several networks, set `MDNS_INTERFACES`. |
| `docker exec ... sh` fails | The image has no shell. Use `docker compose logs`. |

Still stuck? [Open an issue](https://github.com/mrfyda/rs-matter-server/issues)
with the log. Set `LOG_LEVEL: debug` for more detail, and remove anything private
before you post it.

## Move from matterjs-server

This server can take over the devices of a matterjs-server installation. You do
not have to add them again, and Home Assistant keeps its devices and entities.

> [!WARNING]
> **After the move, you cannot add new devices yet.** Adding one fails with
> `NoFabricId`, while the devices you had keep working. The fix waits for
> [a release of rs-matter](docs/ROADMAP.md#commissioning-into-an-imported-fabric).

The steps are in [docs/MIGRATING.md](docs/MIGRATING.md). Your old data is only
read, so you can go back.

## Your data

The server keeps everything in one place: the `rs-matter-data` volume, or
`STORAGE_PATH` without Docker. It has your devices, Wi-Fi and Thread credentials,
settings, and the keys that your devices trust.

- **Back it up.** Without it, you have to add every device again.
- **Keep it private**, like a password. Do not commit it.
- If you use a folder on the host in place of the volume, run
  `chown -R 65532:65532` on it. The container does not run as root.

Three things are gone after a restart: when a sleeping device last checked in,
the collected Thread diagnostics, and firmware images that you uploaded.

## Configuration

The defaults are right for most people. To change one, set the environment
variable under `environment:` in `docker-compose.yml`, or use the flag.

| Flag | Environment | Default | What it does |
|---|---|---|---|
| `--listen` | `LISTEN_ADDRESS` | `0.0.0.0:5580` | WebSocket and HTTP listen address |
| `--storage-path` | `STORAGE_PATH` | `/data` | Fabric, nodes, credentials, config |
| `--matter-port` | `MATTER_PORT` | `5540` | The port Matter traffic is answered on and advertised to devices |
| `--mdns-interfaces` | `MDNS_INTERFACES` | all | Comma-separated interfaces mDNS runs on (e.g. `eth0,wlan0`). Bridge members are left out unless named. Not supported on macOS |
| `--import-matterjs` | `IMPORT_MATTERJS` | — | Adopt a matterjs-server installation on first start |
| `--import-matterjs-namespace` | `IMPORT_MATTERJS_NAMESPACE` | — | Which storage namespace to import, for a multi-fabric source |
| `--import-matterjs-dry-run` | — | — | Report what would be imported, then exit |
| `--log-level` | `LOG_LEVEL` | `info` | `error`, `warning`, `info`, `debug` |
| `--poll-interval-secs` | `POLL_INTERVAL_SECS` | `30` | How often a node that does not accept a subscription is re-read. The others report changes themselves |
| `--default-fabric-label` | `DEFAULT_FABRIC_LABEL` | — | Pin the fabric label, ignoring clients |
| `--disable-ota` | `DISABLE_OTA` | off | Turn off update checks and the upload endpoint |
| `--disable-thread-diagnostics` | `DISABLE_THREAD_DIAGNOSTICS` | off | Turn off Thread discovery |
| `--disable-auto-subscription` | `DISABLE_AUTO_SUBSCRIPTION` | off | Leave subscribing to the clients. For certification tests: nothing is known of a device that no client has asked for |
| `--enable-time-sync` | `ENABLE_TIME_SYNC` | off | Send UTC to devices with a Time Synchronization cluster — see [PARITY.md](PARITY.md#time-synchronization) |
| `--disable-bluetooth` | `DISABLE_BLUETOOTH` | off | Turn off Bluetooth commissioning where an adapter exists |
| `--enable-test-net-dcl` | `ENABLE_TEST_NET_DCL` | off | Also query the CSA test ledger |
| `--health-check` | — | — | Probe a running server and exit; used by the container health check |
| `--version` | — | — | Print the version and exit |

## Memory and speed

Both servers with no devices: idle, then after 1000 read-only commands from five
connections.

| | matterjs-server | rs-matter-server | |
|---|---|---|---|
| RSS, idle | 199.6 MiB | **11.4 MiB** | 17.5x smaller |
| RSS, after the workload | 200.6 MiB | **13.8 MiB** | 14.5x smaller |
| Throughput | 1505 req/s | **3365 req/s** | 2.2x faster |

We measured this with the first version of this server, on an Apple Silicon Mac.
Look at the ratios, not at the exact numbers. Two things to keep in mind:

- The reference does more at startup. It loads certificates and a list of
  vendors, where this server has a fixed list and asks only for what is missing.
- The commands (`server_info`, `get_nodes`, `diagnostics`, `get_all_credentials`
  and `get_vendor_names`) are answered from memory. The speed says nothing about
  how fast a device reacts.

## API

- `ws://<host>:5580/ws` is the WebSocket API of matterjs-server, which
  [documents it](https://github.com/matter-js/matterjs-server/blob/main/docs/websockets_api.md).
  The server sends `server_info` when you connect, and events after
  `start_listening`. This server is at schema version 15, like matterjs-server.
  [PARITY.md](PARITY.md) compares them command by command.
- `POST /ota-upload/<id>` takes a local `.ota` firmware image. Get the id from
  `initiate_ota_upload` first.
- `GET /health` is an addition of this server, for container health checks.

[`tools/ws.py`](tools/ws.py) sends commands from a shell and needs only Python:
`tools/ws.py server_info`.

## Versions and releases

Every commit on `main` that passes its tests becomes a release. Before 1.0, a
minor version can break compatibility. A patch is not meant to.

| Image tag        | Points at                                    |
| ---------------- | -------------------------------------------- |
| `0.1.4`          | that release, permanently                    |
| `0.1`            | the newest patch of that series              |
| `latest`         | the newest release                           |
| `main`           | the same, for anyone already pulling it      |
| `sha-1a2b3c4`    | the build from that commit                   |

All tags are for `linux/amd64` and `linux/arm64`.
[docs/DEVELOPMENT.md](docs/DEVELOPMENT.md#releases) explains how releases are
made.

## Learn more

| To learn about | Read |
|---|---|
| What works, what does not, and what was tested on real devices | [PARITY.md](PARITY.md) |
| What comes next | [docs/ROADMAP.md](docs/ROADMAP.md) |
| Moving from matterjs-server | [docs/MIGRATING.md](docs/MIGRATING.md) |
| Building, testing and releasing | [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md) |
| How the code is organized, and why | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) |
| Testing with real devices | [docs/HARDWARE-TESTING.md](docs/HARDWARE-TESTING.md) |
| Comparing every cluster with matterjs-server | [conformance/README.md](conformance/README.md) |

## Help the project

You do not have to write Rust. Much of what is left needs a device that we do not
have: a border router, a battery sensor, a camera.
[docs/HARDWARE-TESTING.md](docs/HARDWARE-TESTING.md) says what to try, and an
issue with the result helps, also if everything worked.

For code, start with [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md).

## Licence

Apache-2.0, the same as [rs-matter](https://github.com/project-chip/rs-matter),
which this server is built on, and matterjs-server.
