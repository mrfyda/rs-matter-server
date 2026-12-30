# matterjs-server parity

The contract this server implements is the WebSocket API of
[`matter-js/matterjs-server`](https://github.com/matter-js/matterjs-server)
at **schema version 15** (minimum supported 11), which is that of 1.6.2 — the
same API Home Assistant's Matter integration speaks. Shapes below come from the
reference's own
[`docs/websockets_api.md`](https://github.com/matter-js/matterjs-server/blob/main/docs/websockets_api.md)
and
[`packages/ws-client/src/models/model.ts`](https://github.com/matter-js/matterjs-server/blob/main/packages/ws-client/src/models/model.ts)
rather than being inferred from traffic. Both are public: anything below that
says a shape is unknown is a shape nobody looked up.

"Parity" here means the wire contract: message shapes, command names, error
codes, lifecycle events, persistence, and observable behaviour. It does not
mean duplicating matter.js internals.

## Commands

All 58 commands of schema 15 are routed; none falls through to "unknown
command", and none is advertised that the reference does not have. The
`every_advertised_command_is_routed` contract test enforces that against
`api::COMMANDS`. What applies to more than one command is in
[Differences](#differences).

| Command | Status | Notes |
|---|---|---|
| `server_info` | ✅ | Real fabric id, compressed fabric id, fabric index and controller node id from the installed fabric. |
| `diagnostics` | ✅ | `{ info, nodes, events }` — the documented key names, with the last 25 Matter events. |
| `get_loglevel` / `set_loglevel` | ✅ | Accepts the matter.js aliases `fatal` and `warn`; applies the level to the running process. |
| `start_listening` | ✅ | Returns all nodes and turns on this connection's event stream. |
| `get_nodes` / `get_node` | ✅ | `only_available` honoured. Node data carries `endpoint_parents`, resolved from the PartsLists by the rules of matter.js. |
| `get_node_ip_addresses` | ✅ | `prefer_cache` answers from the record; without it the node's operational instance (`<compressed-fabric-id>-<node-id>._matter._tcp`) is resolved over mDNS, ordered as Matter dials them — link-local IPv6 first — and stored. A resolve nothing answers falls back to the record and a reachability check, so a node answering CASE is not reported as address-less. |
| `remove_node` | ✅ | Sends `RemoveFabric` to the device, then forgets it locally. A node that cannot be reached is still removed locally (and logged), so an unplugged device is not undeletable. |
| `interview_node` | ✅ | Wildcard read of every endpoint; publishes the attribute, endpoint and node events it produced. |
| `ping_node` | ✅ | Reads one attribute over CASE, with `attempts`; keyed by the node's known addresses. Updates availability. A cached session alone is not taken as proof: see gap 2. |
| `import_test_node` | ✅ | All three Home Assistant dump shapes; ids allocated from `0xFFFF_FFFE_0000_0000`. |
| `get_vendor_names` | ✅ | Serves the reference's static vendor table (1245 entries, decimal-keyed). A `filter_vendors` id the table does not cover is looked up in the ledger, which is where vendor ids are assigned — 161 assigned ids are missing from that table. Cached for an hour, negative answers included; an unreachable ledger drops that one id rather than failing the call. An unfiltered request answers from the table alone, where the reference merges the ledger's vendors into it. |
| `set_wifi_credentials` | ✅ | Named lists, write-only secrets, and the "omit the password only for an unchanged SSID" rule. |
| `set_thread_dataset` | ✅ | Hex validation; the dataset is decoded for the credential summary. |
| `remove_wifi_credentials` / `remove_thread_dataset` | ✅ | Clearing `default` zeroes it but keeps it listed. |
| `get_all_credentials` | ✅ | `{ wifi: [{id, ssid}], thread: [{id, networkName, extPanId}] }`, `default` always present. |
| `set_default_fabric_label` | ✅ | Per-connection ownership, `--default-fabric-label` pinning, null/blank resets to `HomeAssistant`, answers `null`. The label is pushed to commissioned nodes so other ecosystems display it. |
| `get_fabric_label` | ✅ | `{ fabric_label }`. |
| `commission_with_code` | ⚠️ | QR and manual codes, mDNS discovery, PASE → AddNOC → CASE → CommissioningComplete, first interview, `node_added`. Bluetooth is tried when mDNS finds nothing, on a Linux build with the `bluetooth` feature and an adapter present — see the gaps below. The search takes 15 seconds, and 30 more over Bluetooth; with `discovery_timeout_s` the two take turns until it is over, where the reference does both at once for 3 minutes. A node commissioned that way has no address of its own to record, so it is resolved from `_matter._tcp` once it has joined its network. |
| `commission_on_network` | ✅ | Explicit `ip_addr`, or `filter_type`/`filter` (none / short discriminator / long discriminator / vendor / device type), searched for 15 seconds or `discovery_timeout_s`. The reference searches as well when nothing answers at `ip_addr`; this server does not. |
| `open_commissioning_window` | ✅ | Enhanced window: a fresh passcode, a SPAKE2+ verifier computed here (validated against the Matter test vector), and manual + QR codes in the response, next to the discriminator, the vendor and product ids and how long the window is open. |
| `parse_onboarding_payload` | ✅ | Decodes a QR or manual pairing code without contacting a device. |
| `discover` / `discover_commissionable_nodes` | ✅ | Browses `_matterc._udp` directly and reports the full TXT record: discriminator, vendor, product, device type and name, pairing hint and instruction, MRP intervals, TCP support, addresses. Filters are applied to the results. |
| `read_attribute` | ✅ | Single path, lists, and wildcards. Values decode tag-based with base64 octet strings, matching the reference. Timestamps are passed on as the device counts them, from 2000-01-01, and Home Assistant converts them itself. |
| `read` | ✅ | Attributes and events in one request, with a status for each path that has no value, the data versions, and filters on both. Returned as the device gave them; the values reach other clients too, unless the fabric filter is off. |
| `subscribe` / `unsubscribe` | ✅ | Only with `--disable-auto-subscription`, as in the reference. A subscription belongs to its connection, and ends with it. |
| `enable_auto_subscription` / `disable_auto_subscription` | ✅ | The same mode only. Switches this server's own subscription to one node. |
| `write_attribute` | ✅ | Returns `[{ Path: { EndpointId, ClusterId, AttributeId }, Status, ClusterStatus? }]` — the capitalised shape the reference sends here (unlike ACL/binding writes), verified against a device. Both the plain and the timed (`timed_request_timeout_ms`) forms round-trip. Values encode by the attribute's declared type, inside lists and structs too: signed integers as signed TLV and floats in the width of the type, which strict devices insist on, and octet strings from base64. A write that must be timed is, like a command. The types of vendor attributes are the reference's. A path may have a wildcard for the endpoint, and is then written wherever the cluster is. |
| `write_atomic_attribute` | ✅ | Begin, write and commit for an attribute that needs it, such as the Thermostat's `Presets`; rolled back if the device refuses a part. Only a device that is made up has answered it so far. |
| `device_command` | ✅ | `command_name` and named payload fields resolve through cluster metadata generated from rs-matter's own definitions (153 clusters, 411 commands) and, for vendor clusters, from the reference's. Fields inside a nested struct — and inside a list of structs — resolve by name too. Signed integers and floats encode as they do in a write. A null for a field that may be left out but not be null is left out, as clients send one for every field they have no value for, and so is a null for a field this server does not know. A command that must be timed is sent as a timed request even if the client gives no timeout, with the 10 seconds the reference uses. Responses decode name-based via each command's declared response struct, so a shared response (`NOCResponse`) is still named correctly, and so are the structs inside it. |
| `batched_device_commands` | ✅ | Several commands in one request, up to what the node takes at once, with a status and a response for each. |
| `get_matter_fabrics` | ✅ | Reads `OperationalCredentials.Fabrics`, decorated with vendor names. |
| `remove_matter_fabric` | ✅ | `RemoveFabric` invoke. |
| `set_acl_entry` | ✅ | Writes the fabric-scoped ACL; returns the snake_case `AttributeWriteResult`. |
| `set_node_binding` | ✅ | Writes the endpoint's binding list; a target must name a node or a group, not both. |
| `get_icd_state` | ✅ | From `IcdManagement`, or what the device last reported when it is asleep; a node without the cluster reports `supported: false`. `awake` and `next_expected_checkin` are derived from the device's own check-ins, against `ActiveModeDuration` and `IdleModeDuration`; both are `null` until it has checked in since this server started, and for a device this server is not registered with. The second is also `null` while the device is subscribed to, because it then reports instead of checking in, and once a check-in is overdue. |
| `register_icd` | ✅ | Rejects other-vendor administrators with error 100 and the vendor list unless `allow_multi_admin`. The check-in key is kept, with the other credentials, because it is the only thing that can read — or attribute — a check-in from that device. |
| `unregister_icd` | ✅ | `force` skips the peer round-trip. The stored check-in key is dropped once the device confirms, or at once with `force`. |
| `resync_icd` | ✅ | Registers again with a new key, if this server was registered, and reconnects; answers `null`. |
| `check_node_update` | ✅ | Locally uploaded images first, then the CSA Distributed Compliance Ledger (cached for an hour). Test vendor ids use the test ledger only with `--enable-test-net-dcl`. A version with no published image is not reported as an update. |
| `update_node` | ⚠️ | Invokes `AnnounceOTAProvider` on the node; the device then queries this server's OTA Provider cluster, where it is offered the version asked for and no other, downloads over BDX, and applies on its own schedule — visible as `attribute_updated` on the requestor's `UpdateState`. An image uploaded here is served as is. One only the ledger knows about is fetched from the vendor URL the ledger publishes, checked against the ledger's SHA-256 digest and its own OTA header, and stored before the device is told — so the call takes as long as that download. A mismatch on either check is refused with error 11 and a reason. |
| `initiate_ota_upload` | ✅ | Single-use, client-bound, expiring ticket; the HTTP endpoint parses the OTA header and stores the image. Since 1.6.0 the reference refuses this without `--enable-test-net-dcl`, because it serves local images only with that flag; here neither needs it. |
| `get_thread_border_routers` | ✅ | Passive `_meshcop._udp` browse reporting extended address, extended PAN id, network name, host name, addresses and vendor/model. |
| `get_thread_diagnostics` | ⚠️ | Both forms answer in the reference's shape: `ext_pan_id` starts or joins that network's collection, waits up to 5 s, and returns the batch as it stands (or `null` when no discovered Border Router claims the network); the bare form returns the cache for every known network at once and refreshes behind it. Collection is over MeshCoP when the network's dataset is stored, and otherwise, or when that fails, over a Border Router's OpenThread REST API on port 8081: the task API or the older one-shot `GET /diagnostics`. Both stream `in_progress` batches as `thread_diagnostics_updated` and a complete one at the end. The reference also reads a missing dataset from the REST API; this server then collects over REST. `force` bypasses the cache and re-probes, and only a *complete* batch is ever a cache hit. A network with neither source answers `source: "none"`, `partialReason: "no_credentials"`, as the reference does. Not yet run against a physical Border Router: see the gaps below. |
| `get_network_topology` | ✅ | Real graph derived from the nodes' Thread and Wi-Fi diagnostics: roles, neighbour links with per-direction LQI/RSSI, route-table fallback edges, unknown Thread neighbours, and synthetic Wi-Fi access points. `refresh` re-reads the diagnostics clusters. |
| `camera_get_capabilities` | ⚠️ | What the camera states, the streams and the sessions that it has. The ⚠️ of the camera commands is for all of them: they have only met virtual cameras, see gap 7. |
| `camera_start_stream` | ⚠️ | Picks a video and an audio stream that suit the offer, the client's limits and the camera's free encoders: one that is there, a new one, or a lesser one. The rules are the reference's, and so is every request that the camera gets. Frees idle streams for room, and puts back what it did not need. |
| `camera_provide_answer` / `camera_provide_ice_candidates` | ⚠️ | Candidates may name the session by the client's own key, and then wait for it to open. |
| `camera_stop_stream` | ⚠️ | By id or by key, also while the session is being opened. Sessions also end with their connection, with the server, and at the first report after a start if an earlier run has left them. |
| `camera_snapshot` | ⚠️ | From a stream that is there or a new one. The picture can have up to 64,000 bytes, which is what Matter allows. |
| `camera_release_stream` | ⚠️ | |
| `send_webrtc_provider_command` | ⚠️ | The reference's four commands, over TCP, with the same checks of the payload. The camera's reply arrives on the `WebRTCTransportRequestor` cluster this node hosts and reaches the client as `webrtc_callback`. The reference ends a new session that names no usage or no stream; here the camera decides. |
| `subscribe_attribute` | ❌ | Error 9, as the reference answers. |

## Differences

- `interaction_timeout_ms` is checked and has no effect: rs-matter's limit for an
  answer is fixed.
- A group as the target of `write_attribute` or `device_command` is always error
  0, as it is with the reference: neither has a command that gives it a group's
  key.
- A failed commissioning never has the `reason` `attestation-rejected`, as this
  server accepts any device certificate. `passcode-mismatch` can also mean a
  device that takes no session now, such as one another controller is adding:
  rs-matter gives the same error for both, and the reference says `other` for the
  second.
- An error has no `status` where the device refused the whole request at once,
  and not the one command or attribute in it: rs-matter turns that status into an
  error code of its own, which several of them share.
- What a device refuses is error 7 here and error 0 with the reference.
- The reference pings its WebSocket clients every 30 seconds, so that a proxy
  does not close an idle connection. This server does not.

## Events

| Event | Status | Notes |
|---|---|---|
| `node_added` | ✅ | After commissioning's first interview, and on test-node import. |
| `node_updated` | ✅ | Interviews, reported and polled changes, and availability transitions. |
| `node_removed` | ✅ | Bare node id as the payload. |
| `attribute_updated` | ✅ | `[node_id, path, value]`. Produced by a node's own subscription reports, and by reads, writes, interviews and polling. |
| `endpoint_added` / `endpoint_removed` | ✅ | Derived from the endpoints an interview or poll reports, and from a node's subscription reports: an endpoint that is taken off the root endpoint's `PartsList` is removed. |
| `subscription_report` / `subscription_ended` | ✅ | To the one connection that has subscribed. |
| `server_info_updated` | ✅ | After credential and fabric-label changes. |
| `server_shutdown` | ✅ | Published before the listener closes. |
| `node_event` | ✅ | Emitted from the event reports a node's subscription produces, with the endpoint, cluster, event id, number, priority and timestamp the device sent. The fields of `data` have names, except those of events that neither rs-matter nor the reference's vendor clusters define, which keep their TLV tags. A delta-encoded timestamp is resolved against the previous event in the same report. Events are asked for as urgent, so a device sends them at once. What happened while a node was not subscribed to is announced with the next subscription, but not after a start of this server. |
| `thread_diagnostics_updated` | ⚠️ | Published for each network as its batch is produced, gated as the reference gates it: `in_progress` as nodes arrive, then complete, or empty for a network with no source. Not yet run against a physical one. |
| `network_topology_updated` | ✅ | Published when a node change moves the graph — a node added or removed, one coming or going, or a poll bringing back different Thread or Wi-Fi diagnostics. A rebuild that produces the same graph is not announced, and `collected_at` is excluded from that comparison so a rebuild alone is not a change. |
| `webrtc_callback` | ⚠️ | Raised for each of the four commands a camera invokes on the hosted `WebRTCTransportRequestor`: `offer`, `answer`, `ice_candidates` and `end`. Those of a session opened with `camera_start_stream` go to its connection alone, and never before the response that names the session. An answer is narrowed to the media directions of its offer. |
| `camera_session_ended` | ⚠️ | To the client of the session, unless it ended it itself: by another client, the camera, its restart, or the removal of the node. |
| `camera_stream_evicted` | ⚠️ | A stream was freed to make room for another. |

Event gating matches the reference. Nothing is delivered before
`start_listening`, and the Thread and topology events additionally require the
connection to have issued the corresponding command — which latches even when
that command returns an error. The events of cameras and of a client's own
subscriptions need no `start_listening`, only one of their commands.

## Time synchronization

`--enable-time-sync` (`ENABLE_TIME_SYNC`) sends `SetUTCTime` to every node with
a Time Synchronization cluster. Like the reference's flag of the same name
([matterjs-server#440](https://github.com/matter-js/matterjs-server/pull/440)),
it is off by default, adds no command and changes no schema. When it is on, the
time is sent when a node is added or comes back after being unreachable, when
the device raises `TimeFailure` or reports `Granularity` as
`NoTimeGranularity`, and daily otherwise. A device that declines (it holds a
better source) is not asked again until the next trigger.

Two choices are this server's own. Only UTC is sent: a time zone and DST
schedule say where the device is, which a client knows and this server does
not, so they stay with `device_command` and are never overwritten. And nothing
is sent while the kernel reports the host clock unsynchronized, because a
wrong time pushed to every device is worse than none. A synchronized clock is
offered at millisecond granularity, and one whose state cannot be read at
second granularity.

An IKEA ALPSTUGA has been seen to take the time after a server start. The other
triggers are unproven on hardware: see docs/HARDWARE-TESTING.md.

## Migration

`--import-matterjs` adopts a matterjs-server installation's fabric so that its
devices do not have to be re-commissioned. What crosses over, and what does
not:

| matter.js | here | |
|---|---|---|
| `Fabric.Config` — root certificate, controller NOC, ICAC, operational key, IPK, fabric and node ids | the rs-matter fabric | ✅ Installed as-is; rs-matter re-derives the node, fabric and compressed fabric ids from the certificates and cross-checks them against what the source announced. |
| the CA's root key, or its intermediate key and certificate | `controller-icac-key.bin` | ⚠️ Imported, with or without an ICAC, but commissioning a *new* device then fails with `NoFabricId`: rs-matter wants a fabric id in the root certificate, and matter.js leaves it out. The import tests miss this because their certificates have one. See the roadmap. |
| `nodes/commissionedNodes` and the per-node commissioning state | `nodes.json` | ✅ Node ids, commissioning dates, last known addresses, and the fabric index the device assigned this controller. |
| the `config` namespace | `config.json` | ✅ Fabric label, node-id counter, and the Wi-Fi and Thread credential lists. |
| the cached attribute values | — | ⚠️ Not copied, by decision. matter.js stores them decoded into its own object model; each node is re-read instead, on its first poll after startup, and reports unavailable with no attributes until then — a window of one poll interval on the first boot after the import, and nothing after. Not worth teaching this importer matter.js's object model. |
| sessions and CASE resumption records | — | ❌ Dropped; a fresh CASE handshake replaces them. |
| subscription state | — | ❌ Dropped; this server subscribes again. |

The `wal`, `file` and `json` storage drivers are read; `sqlite` is not, and is
reported with the command that converts it. The source directory is never
written to, and not read again once the import is complete, so the flag is safe
to leave in a compose file.

Two things this cannot verify without hardware, both stated plainly: that a
device commissioned by matterjs-server accepts the imported identity, and that
a device commissioned *after* the import accepts a NOC signed by the imported
CA. Everything that decides those outcomes is asserted in `tests/migrate.rs`
against certificates rs-matter generates, but the devices themselves are the
only real proof.

## Known gaps

What is left to build is in [docs/ROADMAP.md](docs/ROADMAP.md); the hardware
runs that would prove the rest are in
[docs/HARDWARE-TESTING.md](docs/HARDWARE-TESTING.md).

1. **Node events have only met virtual devices.** Every node is subscribed to —
   a wildcard subscription over attributes *and* events, established by
   `crate::monitor`, its reports consumed by `responder::reports`. The attribute
   half is proven on hardware: the plug accepts the subscription and a change
   made at the device arrives as `attribute_updated` with no poll involved.

   The event half is proven with matter.js's virtual button only: see
   [Virtual devices](#virtual-devices). No real button or switch has been tried.

   Polling remains for the two cases where it is the answer: a node that will
   not subscribe, and a subscription that has gone silent.
   Changes this controller *caused* are left to the device's own report, and
   read back only if none comes within two seconds. Reading back at once raced
   the report, and a stale answer that landed last stayed. A node without a
   subscription is still read back at once.

   What the first hardware run cost, recorded because it is the argument for
   doing this sooner: a report carries only what changed and was being applied
   as though it were a poll's wildcard read. One button press reduced the node
   from 179 attributes to the 2 in the report and announced endpoint 0 as
   removed. The priming report *is* a full read, which is why establishing a
   subscription always looked right and 324 tests missed it. Absent paths now
   mean different things depending on where the values came from; see
   `storage::nodes::Coverage`.

2. **A device that reboots is reached again without a restart, but not yet
   seen on hardware.** A rebooted device forgets its CASE session. When MRP
   gives up on a message sent over one, rs-matter marks the session expired
   (`Peer did not acknowledge; marking the session as expired`, logged at
   `warn`), and the next operation resolves the device again and establishes a
   fresh one. Expect the operation in flight when the device went away to fail,
   and the node to come back on one of the monitor's next attempts: 15 seconds
   after being marked unavailable, then at doubling intervals up to
   `offline_interval` (five minutes). A device that remembers its subscription
   over the reboot reports on it, and is then the next to be visited.

   Seen with rs-matter's example light, restarted under a running server:
   controllable again after 10 s. The run that proves it on a device is in
   docs/HARDWARE-TESTING.md. It matters more than it looks: every firmware
   update ends in a reboot, and so does every power cut.

   `ping_node` still reads one attribute over the session rather than
   trusting that the session exists, so a node that has gone away answers
   `false` and is marked unavailable either way.

3. **Bluetooth commissioning connects to nothing.** Everything up to the radio
   works, proven against a factory-reset plug on a Linux host with a real
   adapter: mDNS finds nothing and the fallback fires, the scan matches on the
   short discriminator derived from the pairing code and reads the right
   vendor, product and discriminator off the advertisement, a BTP session and
   exchange are created, and the handshake is composed and sent.

   The device never sees it. An HCI capture over a 194-second attempt holds
   **no connection attempt and no ACL data at all** — zero `LE Create
   Connection`, zero ATT packets. The adapter spends the attempt scanning: 37
   `Start Service Discovery` commands, one every ~10.5 s. That scanning is
   ours; it stops when the process does, and runs while the server is idle.

   The log claims otherwise, which is what made it hard to see. `Discovered
   Matter GATT characteristics C1/C2, ATT MTU: Some(247)` is BlueZ answering
   from its *cached* GATT database, and the handshake is then written into a
   connection that does not exist.

   Upstream, in `rs_matter::transport::network::btp::gatt::bluez`. Two
   unknowns closed on the way: the D-Bus permission gate the compose file
   warns about was not the problem (Debian 13 let an ordinary user start
   discovery with no `bluetooth` group, and `bluetooth_enabled` was accurate),
   and macOS remains out of reach because the BTP Central backends are
   `target_os = "linux"`.

4. **The mDNS browser has not found a device over IPv6 on hardware.** It asks
   over both families, and `discover` returns the IPv4, unique local and
   link-local addresses of rs-matter's example light. Every hardware run so far
   saw IPv4 addresses alone, because on Linux the IPv6 socket could not be
   opened. A Thread device has no IPv4 address at all and is only found through
   its border router's advertisement, so that is the run left to do.
5. **Thread diagnostics have not met a Border Router.** Collection over the
   OpenThread REST API is built — probe `/node` on each Border Router's
   routable addresses, refresh the device directory, one
   `getNetworkDiagnosticTask` per device with the type names that build of
   ot-br-posix takes (two were renamed in v2026.08.0), read each result item
   as it completes, and fall back to the older `GET /diagnostics` on a build
   that predates the task API — and it streams, publishing `in_progress`
   batches as nodes arrive and a complete one when the sweep ends. All of it
   is exercised against a scripted stand-in for the Border Router. The task
   API client was also run against `otbr-agent` itself, built from v2026.06.0,
   v2026.12.0 and a later commit, with a simulated radio and a mesh of four
   simulated devices, one of them sleepy and one of them killed. No physical
   Border Router has been used, so real radio loss, large meshes and real
   sleepy devices are what is left. See docs/HARDWARE-TESTING.md.

   **Nobody has shown that Apple and Google Border Routers accept MeshCoP.**
   They expose no REST API, so for a mesh behind one it is the only way in. The
   client was run against `otbr-agent` 7c7c3bb with a simulated radio, where it
   finds the same devices as REST with the same values, less the Network Data
   and the channel pages, which the reference does not ask for either. Whether
   those Border Routers let a commissioner with the network's PSKc in is
   unknown. See docs/HARDWARE-TESTING.md.
6. **An update has only run against a virtual device.** `responder` hosts the
   OTA Software Update Provider cluster, `update_node` announces this server to
   the node, and the image goes out over BDX — for an image uploaded here through
   `POST /ota-upload/<id>` and for one the CSA ledger publishes, which is
   fetched from the vendor's URL, checked against the ledger's SHA-256 digest and
   its own OTA header, and stored as though it had been uploaded. Only SHA-256
   (`otaChecksumType` 1) is verified; a version published with any other type is
   refused rather than served unchecked.

   matter.js's virtual requestor takes an uploaded image: see
   [Virtual devices](#virtual-devices). No real device has been updated, over a
   radio or otherwise, and the fetch from the ledger has only met a local server
   standing in for a CDN. A real one may redirect, throttle, or serve something
   whose header disagrees with the ledger. See docs/HARDWARE-TESTING.md.

   Note that a Matter update is not the same thing as a vendor update: a device
   can be current in the ledger while the vendor's own app offers newer
   firmware over its own channel, which Matter cannot see.
7. **No real camera has been used.** The commands have met a virtual one of
   matter.js, which keeps streams and sessions and answers offers but has no
   video, next to matterjs-server 1.6.2: both asked the camera for the same
   streams with the same values, and told the client the same. Signalling also
   ran against one of rs-matter, in `server/tests/device.rs`. Matter cameras are
   rare; connectedhomeip's `camera-app` is the next thing to verify this against.

   Matter allows most of these commands over TCP only, whatever their size, and
   so does this server: the registry marks them, `device_command` included. A
   device that does not take TCP is an error. Known limits:

   - Eight devices can be connected over TCP at once, and a camera stays
     connected once it has been used. Commands to a ninth time out, and hold up
     those to other devices for seconds (`TCP_PEERS` in `server.rs`).
   - The first command to a camera takes a second or two longer, to find it
     again and to open a session over TCP next to the one over UDP.

   Media itself never touches this server; the reference relays signalling
   only, as does this.

## Hardware validation

What a device has actually shown, against a Shelly Plug S Gen3 (vendor 5264,
product 1) on a live network, plus a second controller on a Raspberry Pi 5.
Entries marked **fixed** failed on first contact; the gap they exposed is
above. What is still unproven, and how to prove it, is in
[docs/HARDWARE-TESTING.md](docs/HARDWARE-TESTING.md).

| Claim | What the device did |
|---|---|
| `commission_with_code` | PASE → CASE → CommissioningComplete → subscribe → interview. 5.4 s release, 6.9 s debug. Also against an *enhanced* window opened by another controller |
| `discover` | Full TXT record, `long_discriminator` 1612 matching the pairing code's own encoding, vendor, product, port, `commissioning_mode`. IPv4 address only, measured before the browser asked over IPv6 — gap 4 |
| A device accepts a wildcard subscription | Accepted, keepalive 300 s |
| A change made *at the device* | Button press → `attribute_updated`, on an exchange the device opened. The monitor skips subscribed nodes, so no poll was involved. This is also the proof a device can open a session *to* this node |
| The store survives a report | **fixed** — a report carries only what changed, and was applied as a full snapshot |
| `write_attribute` | **fixed** — every write omitted the mandatory `TimedRequest` field. Now `Status: 0`, value read back off the device, timed form too |
| The fabric label across two fabrics | **fixed** — labels must be unique per device, both controllers defaulted to the same one, and the `LabelConflict` status was discarded |
| `set_acl_entry` / `set_node_binding` | `status: 0` writing the admin entry back; `195` (`UNSUPPORTED_CLUSTER`) for a binding on an endpoint without the cluster — a per-path status in a real `WriteResponse` |
| `open_commissioning_window` | Locally computed SPAKE2+ verifier accepted, 102 ms. `discover` then showed `commissioning_mode: 2` under a *fresh* discriminator, and a timed `RevokeCommissioning` put both back |
| Multi-admin | Commissioned onto a second fabric from a different host; both controllers read the same two-fabric list and both drive the device |
| The fabric label reaches the device | Read back off the device's own `OperationalCredentials.Fabrics` |
| `device_command` | 110-144 ms including the read-back, and exactly one `attribute_updated` — the device's own report of the same change is correctly seen as no change |
| `ping_node` | 3.4 ms reachable against a 5.0 s timeout unreachable. Measured before the ping read an attribute over the session; a reachable ping now costs one read round trip more |
| `remove_node` | 1.2 s on a reachable device; on an unreachable one, removed locally after 10.0 s and logged |
| `interview_node`, already interviewed | 265 ms and 3 events, not 179: only what changed is republished |
| `read_attribute` | Single path, path lists, and wildcards, including live values such as RSSI |
| `check_node_update` | `null` in 178 ms cold, 3 ms cached — and correct: the ledger publishes exactly one version for this vid/pid, the one the device runs |
| `get_network_topology` | Real graph: Wi-Fi station at RSSI −47 edged to a synthetic AP whose BSSID is the router's LAN MAC plus one |
| `get_icd_state`, no cluster | `supported: false`, everything else null |
| Restart recovery | Node, attributes and addresses restored; CASE re-established from the persisted fabric |
| Two contending clients | Home Assistant claimed the fabric label first; the second connection was correctly ignored |
| Credentials are write-only | `get_all_credentials` returns the SSID and no password |

One measurement belongs with the gaps rather than the passes. Commissioning
published **184 events** into the 256-slot event channel, on a connection that
was also listening — which is what Home Assistant does. That is 72% of the
buffer for a *two-endpoint plug*, so the interview overflow is not a
bridge-only concern.

`matter_version` comes from `BasicInformation::SpecificationVersion`, which
only devices from 1.3 onwards report. Older ones fall back to
`DataModelRevision`: revision 17 reads as "1.2.0", anything lower as
"<1.2.0", and a higher revision reports nothing rather than guess at a version
it cannot map to one release.

## Virtual devices

What matter.js 0.18.2 has shown, playing the device on the same machine. These
runs prove the protocol, not the radio, the battery or a vendor's firmware: **no
real button, sleepy sensor or updating device has been tried.** Entries marked
**fixed** failed on first contact.

| Claim | What the virtual device did |
|---|---|
| `node_event` | Single, triple and long presses and a latching switch, 25 events, the same in every field as matterjs-server 1.6.2 sent for the same device. **fixed** — events were not asked for as urgent, so `MultiPressComplete` waited for the next report, and the fields of `data` had tags for names |
| Several events in one report | Eight events with delta timestamps in one report, on the epoch and on the system clock. matter.js sends no deltas itself; its reports were rewritten on the way out |
| Events between two subscriptions | **fixed** — presses made while the device had no subscription arrived with the next one, 111 s later. They were dropped before |
| `update_node` | Images of 20 kB, 5 MB and 40 MB (4,884 BDX blocks for 5 MB) downloaded, checked against their SHA-256, applied, and the new version reported after the reboot. 112 lamp commands sent during the 49 s download all succeeded |
| A server restarted during an update | Between upload and update: `update_node` answers error 11, as the images are gone. During the download: the device waits for the five minutes of its BDX timeout, reports `DownloadError`, and takes the image once it is uploaded and announced again |
| `register_icd` | **fixed** — refused with `InvalidCommand` for want of `ClientType` |
| Check-ins | A SIT and a LIT device, silent for 6 to 25 s, were subscribed to within 0.1 s of a check-in. After a command that failed meanwhile, which costs the session, it took from 0.7 s to more than 2 s. The press that woke the device was delivered |
| `get_icd_state` | `awake` true after a check-in, and false once the active period was over. **fixed** — `next_expected_checkin` named a time for a device that would not check in |
| `resync_icd`, `unregister_icd` | A check-in with the new key was read; after unregistering, none came |

| `camera_*` | 157 answers, requests to the camera and events compared with matterjs-server 1.6.2, in `conformance/`: sessions shared and ended by either side, a camera that refuses or is full, evictions that were needed or not, privacy, pictures up to 60 kB |

## Verifying

```bash
cargo test --manifest-path server/Cargo.toml
```

605 tests: protocol models and envelopes, TLV↔JSON round trips, the cluster and
wire-naming registry, the SPAKE2+ verifier against the Matter test vector, the
mDNS browser's message parsing, the update-ledger rules, storage and restart
recovery, every command handler, camera streams and sessions against a made-up
camera, 12 matterjs-server import tests that build a
source directory from real certificates and adopt it, 23 end-to-end contract
tests over a real WebSocket (including the HTTP endpoints), and two that open a
Matter exchange against the responder over a real round-trip — one on each
transport.

Four more are `#[ignore]`d and need `--ignored` to run: three query the CSA
ledger over the network, and `fabric_creation_is_not_flaky` loops fabric
creation enough times to be meaningful (see
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)).

Against real hardware on a live network, the release binary discovers a
commissionable Shelly plug over `_matterc._udp` with its full TXT record, and
completes the OTA flow end to end (reserve → HTTP upload → header parse →
`check_node_update`).
