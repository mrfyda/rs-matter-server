# Architecture

How the server is put together, and why. For what it implements against the
matterjs-server contract, see [PARITY.md](../PARITY.md).

```
WebSocket / HTTP client                     a Matter device
        |                                          |
   ws            connections, OTA upload     responder    the exchanges a
        |                                          |      device opens
   api           one module per area               |
        |                                          |
        +------------- updates, state -------------+
        |                      |
   matter::actor           storage
   the only way to         what survives
   reach a device          a restart
        |
   rs-matter     transport, commissioner, TLV
        |
   a Matter device
```

## Modules

A module only uses the ones below it in this list, and `protocol` uses none.
`camera` is the exception: `state` holds its records, and `updates` tells it of new
values.

- `server/src/server.rs` — startup and the run loop that owns the Matter stack:
  the transport (UDP, TCP and, on Linux, BTP chained together), mDNS, the
  responder, the actor and the listener, all as one future on one thread
  because `Matter` is `!Send`. The background loops get a thread each. If any
  of this ends on its own the process exits with an error, so that whatever
  supervises it starts it again.
- `server/src/ws/` — the listener, the WebSocket lifecycle and the HTTP
  endpoints. A connection has its own thread, on which its requests run beside
  each other and its events.
- `server/src/api/` — command handlers, one module per area of the protocol,
  plus the registry and the per-connection call context.
- `server/src/responder/` — the accept side: the exchanges a *device* opens,
  answered by rs-matter's own Interaction Model, Secure Channel and BDX handlers
  over a controller-shaped data model — one endpoint, hosting the OTA Provider
  cluster a device must reach to be updated and the WebRTC Requestor a camera
  answers to. Subscription reports and ICD check-ins arrive here too.
- `server/src/camera/` — what a client gets from a camera. `start` opens and ends
  sessions, `capture` takes pictures, and both get their streams from `streams`,
  which reuses, allocates and frees them. What to ask for is decided without a
  camera, in `policy`, `search`, `snapshots` and `sdp`. `sessions` knows every
  session until it ends and who hears of it, and `watch` compares that with what
  cameras report.
- `server/src/monitor.rs`, `confirm.rs`, `time_sync.rs` — background loops:
  keeping devices subscribed, or polled where they will not be; checking what a
  command did; sending devices the time.
- `server/src/updates.rs` — the one path by which a node's values are stored,
  saved and announced, whether a report, a poll, an interview, a read or a write
  brought them.
- `server/src/state/` — what the server knows while it runs, and what the
  modules above share: the context, the event bus, subscriptions, firmware
  images, and Thread diagnostics.
- `server/src/matter/` — the controller actor, commissioning, the Interaction
  Model client, the TLV↔JSON codec, the cluster registry, the SPAKE2+ verifier.
- `server/src/clients/`, `server/src/mdns/` — the update ledger, Thread
  border routers over MeshCoP and REST, and finding devices and being found.
- `server/src/migrate/` — reading a matterjs-server storage directory into that
  state: `value` decodes matter.js's tagged JSON, `store` normalises its three
  storage drivers into one context/key map, `model` extracts the fabric,
  nodes and settings, and `mod` writes them. Read-only towards the source.
- `server/src/storage/` — nodes, credentials, fabric label, node-id counter, and
  the store rs-matter keeps the fabric in.
- `server/src/protocol/` — the wire contract: envelopes, models, events, paths.
  No Matter or transport types appear here, which is what lets the command
  handlers be tested without a radio.
- `server/src/hex.rs` — bytes as hex text.

## Design decisions

**An import is a first start, not a mode.** `--import-matterjs` only supplies
the fabric that a first start would otherwise create; every later start takes
the ordinary path and the flag is ignored with a log line. That keeps the
migration out of the running server entirely, and a flag left in a compose file
cannot reset anything. A marker file covers the time between writing the fabric
and writing its nodes and settings: a start that finds it finishes the import
or, without the flag, refuses to run, so there is no half-migrated server.
The source is read before this server's storage is touched, so a source that
cannot be read leaves nothing behind to clean up before retrying.

**One actor owns Matter.** `Matter` is `!Send` — it holds a
`dyn DeviceAttestation` and its transport state — so it stays on one executor
thread, and everything else reaches it through a channel. Operations on
different nodes are interleaved there, so one that waits for a device does not
hold up the rest. Those on one node take turns, in order: rs-matter refuses more
than five exchanges with a node, and two at once can arrive swapped.
Nothing may block that thread: it also carries the transport and mDNS.

**A small op set.** The actor exposes read, write, invoke, and the lifecycle
operations that need the commissioner. Fabric lists, ACLs, bindings, ICD
registration and decommissioning are cluster operations composed from those in
`api`, so the actor never grows a case per protocol command.

**Cluster metadata is generated, not hand-written.**
`server/src/matter/clusters.json` is lifted from rs-matter's own generated
cluster definitions by `tools/build_registry.py`, so command ids and payload
field tags cannot drift from the stack that puts the bytes on the wire.
rs-matter has no vendor clusters, so `vendor_clusters.json` adds those of the
reference, generated from its npm package. Each file has one source and one
check: CI compares the first with rs-matter's output, and the conformance suite,
where that package is pinned, compares the second.

**Wire naming is ported, not approximated.** `server/src/matter/wire_naming.rs`
is a port of the reference's acronym rules and field-name overrides, because
clients index command payloads by exactly those names.

**Storage is separate from the wire model.** A node's cached addresses and the
fabric index the device assigned this controller are persisted but never
serialized into a `MatterNodeData`.

**Runtime.** async-io for timers and sockets, a thread per connection, and
`blocking` for HTTP requests. tokio appears only in the test harness, for
ergonomic async tests.

## A known upstream flake

Fabric creation retries. rs-matter's certificate generators fail with
`InvalidData` for a small fraction of randomly generated keys — measured at 16
failures in 3000 creations, split between the root and intermediate
certificates, with every input except the key material held constant. It
reproduces on x86_64 and has never been seen on aarch64, which points at a DER
encoding case that depends on the signature's random values.

Retrying is sound because nothing is persisted until the final step, so a
failed attempt leaves no fabric behind and the next one uses fresh key
material. Without it roughly one first boot in two hundred would fail. The
`fabric_creation_is_not_flaky` test loops `init_matter` and asserts that every
creation succeeds, which guards the retry. It is `#[ignore]`d because it needs
thousands of iterations to be meaningful, and the `flake-hunt` CI job runs it
on demand.

## Container

The runtime image is `gcr.io/distroless/cc-debian12` — glibc and libgcc, no
package manager and no shell — running as uid 65532.

No `ca-certificates` package is needed, even though the firmware update check
speaks HTTPS: the client is rustls with `webpki-roots`, so the Mozilla root
store is compiled into the binary and nothing reads certificate files at
runtime. That is what removes the main argument for a distro base.

`scratch` would be smaller still, but needs a musl target so the binary links
statically, and `ring` (via rustls) has C and assembly that must compile
against the musl toolchain. Distroless keeps glibc and avoids that risk while
still dropping the package manager and the shell. The health check is written
in exec form precisely so it works without a shell.

Image size does not affect resident memory, so none of this changes the
footprint figures; it is disk and attack surface.

## Bluetooth commissioning

Commissioning a factory-fresh wireless device happens over Bluetooth: the
device has no network yet, so the controller reaches it over BLE, hands it
Wi-Fi or Thread credentials, and only then talks to it over IP. Linux only —
rs-matter's BTP Central backends are `target_os = "linux"`, and macOS has no
CoreBluetooth backend — and behind the `bluetooth` cargo feature.

**The transport is chained, not switched.** `Btp` is created at startup and
joined to the Matter transport next to UDP with `ChainedNetwork`, keyed on
`Address::is_btp`. A device reached over Bluetooth is then just another
`Address` to everything above the transport, so the commissioning flow does not
branch on which one it is. Multicast stays on the UDP socket alone: `Btp` has
no `NetworkMulticast` impl, and mDNS has no business on a GATT link. This is
the one place a controller differs from a device — a device switches from BLE
to IP when commissioning ends, whereas a controller has to keep serving every
existing node over IP while commissioning a new one over BLE.

`Btp` is 4616 bytes and holds a single session, so it costs nothing worth
measuring and allows one Bluetooth commissioning at a time. rs-matter offers
`max-btp-sessions-{1,2,4,8}` if that ever needs to change.

**The pump and the flow are raced.** `bluez::run_central` holds the GATT
connection to one device and moves bytes between the adapter and `Btp`; the
commissioning flow's exchanges travel over `Btp`. Neither makes progress
without the other, so they run as two futures with the first to finish
deciding: the pump returning means the link dropped before commissioning was
done. (The backends live at `btp::bluez` and `btp::bluer` — `btp::gatt` itself
is private, and `btp` re-exports its public children.)

**Network provisioning sits between AddNOC and CASE**, where the Matter spec
puts it: the fail-safe is still armed and PASE is still the only way to talk.
`Exchange::initiate_pase` reuses the session the commissioner established,
keyed by peer address, so `AddOrUpdateWiFiNetwork` or
`AddOrUpdateThreadNetwork` followed by `ConnectNetwork` are further exchanges
on it rather than a second SPAKE2+ handshake. Which one is sent is decided by
reading the device's `NetworkCommissioning` feature map, because a controller
can hold both kinds of credentials and only the device knows which it can use.

**Phase 2 resolves over mDNS.** `Commissioner::complete_via_case_operational`
rather than `complete_via_case`: by then the device has left the GATT link for
its own network, and the address it will answer on is not known until it
announces itself.

**Finding the bus is the fiddly part in a container.** Two things bite. The
image sets `DBUS_SYSTEM_BUS_ADDRESS` because zbus otherwise falls back to the
spec's `/var/run/dbus/system_bus_socket`, and the distroless runtime has no
`/var/run` — it ships `run` and `var` but not Debian's symlink between them.
And under Docker-in-Docker the bind source is resolved by the inner daemon, so
the host's `/run/dbus` is out of reach; Docker creates an empty root-owned
directory at the destination and connecting to *that* fails with `EACCES`
rather than `ENOENT`, because the kernel checks write permission before it
checks the target is a socket. Only passing the bus into the DinD container
fixes it. Where the bus cannot be reached there is no fallback — the
`ble_proxy_enabled` field exists because the reference's model has it, and is
always `false`. Wi-Fi and Ethernet devices are unaffected; they commission
over mDNS.

**Where it stops.** It has run against a factory-reset device on a Linux host
with a real adapter, and no connection is ever issued: the scan matches and
the handshake is composed, but the adapter only ever scans, restarting
discovery every ten seconds. PARITY.md's gap 3 has the HCI capture. The D-Bus
permission gate feared here turned out not to be the obstacle — an ordinary
user drove the adapter with no `bluetooth` group.
