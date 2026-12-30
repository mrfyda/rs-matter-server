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

### A time limit per command

`interaction_timeout_ms` lets a client wait longer for a slow device. It is
checked and has no effect: rs-matter's limit for an answer is fixed, so this
starts with a change there.

### Cameras on hardware

The camera commands are complete, and have only met virtual cameras. See
[HARDWARE-TESTING.md](HARDWARE-TESTING.md).

### Thread diagnostics on hardware

Both ways to collect them, MeshCoP and REST, have only met a simulated border
router. The open question is whether Apple and Google border routers accept
MeshCoP. See [HARDWARE-TESTING.md](HARDWARE-TESTING.md).

## Deferred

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
