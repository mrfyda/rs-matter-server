# Roadmap

What is left. For what the server implements today and what hardware has
shown, see [PARITY.md](../PARITY.md); for how it is put together,
[ARCHITECTURE.md](ARCHITECTURE.md); for what landed and why, `git log`.

## Left to build

### Commissioning into an imported fabric

After `--import-matterjs`, devices that were already paired keep working, but
commissioning a new one fails with `Failed to prepare NOC issuance:
NoFabricId`. rs-matter reads the fabric id from the root certificate, where it
is optional and where matter.js leaves it out. The fix is upstream, in
[rs-matter#734](https://github.com/project-chip/rs-matter/pull/734); once that
is released, [#14](https://github.com/mrfyda/rs-matter-server/pull/14) brings
it here.

### Schemas 14 and 15

matterjs-server is at schema 15 and this server at 13. PARITY.md lists what is
missing. In order of use:

1. **The `camera_*` commands and their events.** Home Assistant creates a Matter
   camera only for a server at schema 14 or later. The signalling below them is
   built; what is left is choosing, reusing and freeing the camera's streams.
2. **The rest of the additions to existing commands**: writes to every endpoint
   at once and to a group, and `expiresInMs` on Thread diagnostics.
3. **`write_atomic_attribute`**, `batched_device_commands`,
   `parse_onboarding_payload` and `read`.
4. **`subscribe` and the commands around it**, which serve only the reference's
   `--disable-auto-subscription` mode.

Clients take `schema_version` as a promise of everything up to it, so it stays
at 13 until schema 14 is complete.

## Deferred

**MeshCoP as a second source for Thread diagnostics.** On hold until someone
has checked that an Apple or Google border router accepts a commissioner
holding the dataset's PSKc: reaching those is the point of the port, and
nobody has shown that they do.

Diagnostics are collected over a border router's OpenThread REST API: a
network's border routers are probed on port 8081, the mesh is queried one
node at a time through the task API (or in one read from an older build), and
the batch streams — `in_progress` as nodes arrive, then complete. That covers
an open border router: a Pi running `ot-br-posix`, or Home Assistant's OTBR
add-on.

It does not cover a mesh whose only border routers are Apple's or Google's,
which expose no REST API. The reference reaches those over **MeshCoP** — CoAP
over DTLS, authenticated with the `pskc` and `networkKey` of a Thread dataset
`set_thread_dataset` already stores — and prefers it even where REST exists,
because the border router's task API queries the mesh one node at a time.
Nothing in this dependency tree speaks CoAP or DTLS, and the DTLS is not the
ordinary kind: MeshCoP authenticates with `TLS_ECJPAKE_WITH_AES_128_CCM_8`,
a password-authenticated key exchange over the PSKc. No general-purpose DTLS
crate offers that cipher suite — `webrtc-dtls` does not, and neither does
OpenSSL; mbedTLS does, behind a C binding that complicates the arm64
cross-build. The reference took the other route and wrote its own: in
`@matter/thread-br-client`, about 3,000 lines of TypeScript for the DTLS
handshake, EC-JPAKE, the record layer and CoAP, on top of P-256, AES-CCM and
SHA-256 primitives this tree already has through rs-matter's crypto. Porting
that is the realistic path, and it is pure code; the collection state in
`state::thread_diagnostics` already takes any source that hands over nodes one
at a time. The protocol can be tested without hardware, against `otbr-agent`
with a simulated radio.

Verifying REST against a real border router is in
[HARDWARE-TESTING.md](HARDWARE-TESTING.md).

**Bluetooth commissioning needs a retest.** On rs-matter 0.3 it connected to
nothing: the scan matched the device and the handshake was composed, but no
connection was ever issued at the HCI level while the backend's own discovery
restarted every ten seconds. PARITY.md's gap 3 has the HCI capture. The BlueZ
backend in rs-matter 0.5.1 orders the handshake differently and has
commissioned real devices from Linux upstream, but has not been tried here.
Repeat the capture before looking for the fault again.

**Bluetooth anywhere but Linux.** rs-matter's BTP Central backends are
`target_os = "linux"`, so macOS needs a CoreBluetooth backend upstream — and
even with one, a plain CLI binary could not use it without an app bundle and
entitlements.

**matter.js's `sqlite` storage driver.** `--import-matterjs` reads the `wal`,
`file` and `json` drivers. A source written by `sqlite` is detected and
reported with the matter.js command that converts it to one of those, which
is a shorter path than teaching this reader SQL for a one-time import.
