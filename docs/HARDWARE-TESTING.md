# Hardware testing

What is still unproven against a device, and how to prove it. For what
hardware has already shown, see [PARITY.md](../PARITY.md).

## The rig

Most of this needs no purchase: connectedhomeip's example apps run as ordinary
Linux processes on the same network and behave like real devices. There are no
prebuilt arm64 images for them, so on a Pi that means building the tree from
source — hours, once.

| Piece | What it is for |
|---|---|
| A Linux host on the same L2 network as the devices | mDNS does not cross subnets |
| [connectedhomeip](https://github.com/project-chip/connectedhomeip) built for Linux | `all-clusters-app`, `lock-app`, `thermostat-app`, `ota-requestor-app`, `camera-app` |
| Home Assistant | The client the contract exists for |
| A second ecosystem controller — Apple Home or Google Home | A change made by another ecosystem, and the multi-admin paths |
| An **open** border router: a Pi with an nRF52840 dongle running `ot-br-posix`, or HA's OTBR add-on | Thread diagnostics over REST, and over MeshCoP |
| An Apple or Google border router: a HomePod, an Apple TV 4K, a Nest Hub | Whether it accepts MeshCoP, which nobody has shown |
| [matter.js](https://github.com/matter-js/matter.js) | Virtual devices on any host: a button (`switch`), a sleepy sensor (`icd-management`) and an OTA requestor (`ota-software-update-requestor`). What they have shown is in PARITY.md |
| A battery Thread contact or motion sensor | A check-in over a radio, from a device that really sleeps |
| A Matter button or switch | Real `Switch` cluster events |
| An ESP32 or nRF52840 dev board | OTA over a radio, with images you signed |

**The Matter port is what a migration hits first.** This server binds and
advertises a real one (5540, `--matter-port` to move it). If another Matter
server still holds it, this one refuses to start rather than advertise an
address nothing answers on. That refusal is correct and looks like a failure.

## Driving it

[`tools/ws.py`](../tools/ws.py) speaks the protocol with no dependencies —
copy it next to the device and run it against stock Python. It prints the
greeting, the request, the reply, and every event that follows, each stamped
with milliseconds since the connection opened.

```bash
tools/ws.py server_info
tools/ws.py --listen                                  # stream until Ctrl-C
tools/ws.py --listen interview_node node_id=1         # listen, then act
tools/ws.py --listen --count interview_node node_id=1 # tally instead of print
```

Listen *before* the command: events caused by a command arrive after it, and a
client that was not listening never sees them.

`key=value` parses the value as JSON when it can, so a numeric-looking string
arrives as a number and the server rejects it. Pass those through
`--arg-json '{"code":"13870711089"}'`.

Raise the server's log level with `set_loglevel console_loglevel=debug`. The
argument is `console_loglevel`; a name it does not know is ignored and still
reports success. Most of what the monitor does is at `debug`, so at the
default level a node in trouble produces silence.

## What to prove

### `node_event` carries real events

Proven with a virtual button, not with a real one. Hardware: a Matter button or
switch, best of all one on a battery.

```bash
tools/ws.py --listen --for 300
```

A pass is `node_event` with the endpoint, cluster, event id, number, priority
and timestamp the device sent, the fields of `data` by name, and
`MultiPressComplete` (event 6) within a second of the last press. Press the
button several times in one burst: the second and later events in a single
report may carry a **delta-encoded** timestamp, which matter.js never sends on
its own. The virtual button had its reports rewritten to do so; what a real
device sends is what this run adds.

### An update is fetched and applied

Proven with a virtual requestor and an uploaded image, not with a real device.
Hardware: an ESP32 or nRF52840 dev board, to see it over a radio.

```bash
tools/ws.py initiate_ota_upload
curl --data-binary @firmware.ota http://127.0.0.1:5580/ota-upload/<id>
tools/ws.py check_node_update node_id=1
tools/ws.py --listen --for 600 update_node node_id=1 software_version=2
```

A pass is `attribute_updated` on the requestor's `UpdateState` walking through
querying → downloading → applying, and the new version after the reboot.
matter.js shows the steps as `StateTransition` events (cluster 42, event 0)
instead: it only commits the attribute at the end of the download, and answers
a read with the old value until then.

The image store is in memory, so a server restarted between the upload and the
update has nothing to serve: upload again. One restarted during the download
leaves the device waiting for its BDX timeout, five minutes at least, before it
listens to another `update_node`. How a real device recovers from that, and how
long a download takes over Thread, is what this run adds.

Then the same without the upload, against a product whose vendor publishes
an image in the ledger: `check_node_update` must report it with
`update_source: "main-net-dcl"`, and `update_node` must fetch it before
answering, which is visible as the call taking as long as the download and
as a `Stored OTA image ... from the ledger` line in the log. A pass is the
same `UpdateState` walk afterwards. The fetch is verified against a local
server only; a real CDN that redirects, throttles, or serves a file whose
header disagrees with the ledger is what this run adds. Aqara's
`4447/8194` is one product with a published image, though its entry is
marked invalid and so is not offered.

### Nested payload fields resolve by name

Rig: `lock-app` or `thermostat-app`.

```bash
tools/ws.py device_command node_id=1 endpoint_id=1 cluster_id=257 \
    command_name=SetCredential \
    payload='{"OperationType":0,
              "Credential":{"CredentialType":1,"CredentialIndex":1},
              "CredentialData":"MTIzNDU2",
              "UserIndex":1,"UserStatus":1,"UserType":0}'
```

`Credential` is the nested struct: a pass is the device acting on it, with its
members addressed by name rather than numeric TLV tag. Name matching ignores
case and separators, so `credentialType` resolves too.

### Discovery answers over IPv6

Rig: any device. rs-matter's example light already answers with its IPv6
addresses; a real device has only ever been seen with its IPv4 one.

```bash
tools/ws.py discover
tools/ws.py get_node_ip_addresses node_id=1
```

A pass is IPv6 addresses in both answers, and `get_node_ip_addresses` leading
with the link-local one, as it promises. The stronger test is an IPv6-only
network, or a Thread device behind a border router: neither has an IPv4
address to answer with, so anything found there was found over IPv6. The
query goes out once per interface that holds an IPv6 address; a host with
several is the case worth trying, since a wrong interface produces silence,
not an error.

### mDNS runs on every interface

Hardware: a host with two networks, Ethernet and Wi-Fi say, and a Matter device
on each. At startup, a pass is one `Using interface … for mDNS` line per
network. Commission both devices, then:

```bash
tools/ws.py get_node_ip_addresses node_id=1
tools/ws.py ping_node node_id=1
```

A pass is an address and `true` for each. The device to watch is one with only
a link-local address: it is reachable only if its answer was tied to the
interface it arrived on. Running with `--mdns-interfaces` naming one of the two
should then find only that network's device.

### A rebooted device pings as unreachable

Rig: `all-clusters-app`, killed and restarted with the same KVS so it keeps
the fabric — which is what a real device does when it loses power.

```bash
tools/ws.py ping_node node_id=1                 # true, while it runs
# restart the app, then, without restarting this server:
tools/ws.py --listen ping_node node_id=1
```

A pass is `false` for every address, and a `node_updated` with
`available: false`. The ping reads one attribute over the session rather than
trusting that a session exists, so the rebooted device — which has forgotten
the session this server still holds — no longer pings as reachable.

### A rebooted device comes back without a server restart

Rig: as above. This is PARITY.md's gap 2. Restart the app and leave this
server running:

```bash
tools/ws.py --listen ping_node node_id=1
```

rs-matter logs `Peer did not acknowledge; marking the session as expired`, and
the node goes `available: false`. A pass is a `node_updated` with
`available: true` on one of the monitor's next attempts, which come after 15
seconds and then at doubling intervals up to five minutes.

### Devices are sent the time

Hardware: a device with a Time Synchronization cluster, such as the IKEA
ALPSTUGA. Run the server with `--enable-time-sync` on a host whose clock is
NTP-synchronized. About 30 seconds after startup, a pass is one line:

```
Set the time on node 1 (endpoint 0)
```

What is left to show is the rest of the triggers: power-cycle the device, and
the same line should follow its return to `available: true`.

### A quiet subscription is logged and re-established

Rig: `all-clusters-app`, stopped for longer than the subscription's keepalive
and the grace on top. The server asks for about a minute and allows 40 seconds
more, so stop it for three minutes. A sleepy device is asked for five minutes
and given twice that.

At the default log level, a pass is one line:

```
Node 1 stopped reporting; will re-subscribe
```

followed by a re-subscribe attempt on the next pass. Before this, the entry
was forgotten just ahead of the sweep that would have named it, so the line
could never be logged and a subscription dying silently left no trace at
`info`. Restarting the app before the three minutes are up is the second
half: the priming report of the new subscription should arrive and the node
should return to `available: true`.

### The interview does not overflow its own client

A first interview publishes one event per attribute into a 256-slot channel,
on a connection that is not draining it while its own command runs. A
two-endpoint plug produced 184. Point `all-clusters-app` at it — anything past
256 should drop the commissioning client from the event stream and close it.

```bash
tools/ws.py --listen --count commission_with_code code=<code>
```

The tally is the measurement. `dropped from the event stream` in the log is
the symptom.

### ICD check-ins fill in `awake`

Proven with a virtual sensor, not with a real one. Hardware: a battery Thread
contact or motion sensor with the ICD Management cluster.

```bash
tools/ws.py register_icd node_id=1
tools/ws.py get_icd_state node_id=1
```

A device only checks in while it has no subscription, so take the battery out
for a moment and wait for one idle period. A pass is `Node 1 checked in` in the
log with `Node 1 is reporting on subscription` right after it, and `awake`
tracking the device's real active window.

Both fields are `null` until the device has checked in since this server
started, and check-ins are not persisted across a restart.
`next_expected_checkin` is only given while there is no subscription, so it is
`null` again as soon as the device has been subscribed to.

What this run adds is time: a real device may be awake for only a few seconds,
and a session that was given up while it slept has to be opened again, address
and all, before it can be subscribed to. That took more than 2 s on one machine
without a radio.

### A camera plays

Rig: a Matter camera and Home Assistant, or `camera-app`. Matter cameras barely
exist.

No real camera has been used so far. The virtual ones do the signalling and keep
streams, but send no video. What a real one adds is its own limits, its own TCP
stack, its session descriptions, and a stream that plays.

The best run is Home Assistant with the camera on a dashboard: it plays, it still
plays when a second browser opens it, and a snapshot appears. Without it, ask what
the camera has and take a picture:

```bash
tools/ws.py camera_get_capabilities node_id=1 endpoint_id=1
tools/ws.py camera_snapshot node_id=1 endpoint_id=1
```

Then start a stream. Without an `sdp` the camera makes the offer:

```bash
tools/ws.py --listen --for 60 camera_start_stream node_id=1 endpoint_id=1 stream_usage=LiveView
```

A pass is an answer with a `webrtc_session_id` and a video stream, and then a
`webrtc_callback` with the camera's `offer`. The session ends when `ws.py` does,
and `camera_get_capabilities` then lists none.

Worth noting down if it fails: the whole answer of `camera_get_capabilities`, and
the log at `debug`. The server asks for less when a camera refuses, and which
request it took says what the camera did not state. A camera that does not announce
TCP (`T` in its operational mDNS record) is tried all the same, and the error says
so if it refuses.

### Thread diagnostics collect

Hardware: an **open** border router — a Pi with an nRF52840 dongle running
`ot-br-posix` with its REST server on, or Home Assistant's OTBR add-on —
with a few Thread devices joined to it, and a server that does not have the
network's dataset: with it, the server uses MeshCoP, which is the next check.

```bash
tools/ws.py get_thread_border_routers
tools/ws.py --listen --for 60 get_thread_diagnostics ext_pan_id=<extendedPanIdHex>
```

A pass is the first answer within about five seconds — `in_progress` with
the nodes collected so far, or complete already on a small mesh — followed
by `thread_diagnostics_updated` events and a final batch with no
`partialReason` and one node per device, each with `extMacAddress`,
`rloc16` and whatever else the device answered. Everything here was built
against ot-br-posix's OpenAPI file and REST sources and a scripted stand-in,
and the client was run against `otbr-agent` with a simulated radio, so what
this run adds is a real mesh: how long a task takes to settle, which devices
stay silent for the 3 s of the first round and whether the 15 s of the second
catch them, and whether an older build is detected as the one-shot `GET
/diagnostics` API. A silent device's task ends `failed`, or on a border router
before v2026.11.0 `stopped` or `completed` without a result; all three are
asked again. A device that is gone stays listed until the border router
restarts, and must not delay the others by more than the 3 s: the final batch
follows some 18 s later for each one that is gone, and up to 15 s later still
while the border router has not yet noticed that a router has gone.
`Thread network <xp> has a REST border router at ...` in the log says which
API was detected; a mesh where every task fails logs `none answered a
diagnostic query`. The second ask within the hour must come back from the
cache; `force=true` must probe and collect again.

### Thread diagnostics over MeshCoP

Hardware: any Thread border router with a few devices joined to it. An Apple or
Google one is worth the most: nobody has shown that they accept this.

The server needs the network's dataset, which has the key that lets it in. Home
Assistant shows it under Settings > Devices & services > Thread, if it knows the
network. Anyone who has the dataset can join the network, so keep it out of
issues and logs.

```bash
tools/ws.py get_thread_border_routers
tools/ws.py set_thread_dataset dataset=<hex>
tools/ws.py --listen --for 60 get_thread_diagnostics ext_pan_id=<extendedPanIdHex> force=true
```

A pass is a final batch with `source: "meshcop"`, no `partialReason`, and one node
per device. A device that is asleep or gone is asked for 15 s before the batch
is complete. Otherwise `partialReason` says how far it got:

| `partialReason` | What happened |
|---|---|
| `border_router_unreachable` | Nothing answered at the advertised address and port |
| `dtls_failed` | The border router refused the key: the wrong dataset, or it takes no commissioner |
| `petition_rejected` | Something else is the network's commissioner; the log names it |
| `timeout` | The border router let the server in, and no device answered |

When MeshCoP fails and a border router serves REST, the batch comes from there,
and the reason is only in the log: `collection over Meshcop failed`. Whatever the
result, the border router's model and its software version are worth noting down.

### The migration is real

Two things nothing without hardware can settle: that a device commissioned by
matterjs-server accepts the imported identity, and that a device commissioned
*after* the import accepts a NOC signed by the imported CA.

```bash
cargo run --manifest-path server/Cargo.toml -- \
    --import-matterjs /path/to/matterjs/storage --import-matterjs-dry-run
```

Read the summary, then run it against a **copy**. A pass is the old devices
answering CASE without being re-commissioned, and a new device commissioning
onto the adopted fabric.

Note this needs a matter.js source. Home Assistant's own Matter add-on is
python-matter-server, whose storage this importer does not read.

### Home Assistant drives it end to end

The client the contract exists for. Point its Matter integration at
`ws://<host>:5580/ws`, commission a device, and check entity discovery and
control. Watch HA's log rather than only the server's: a contract mismatch
surfaces there as a parse error, not as anything this server would notice.
