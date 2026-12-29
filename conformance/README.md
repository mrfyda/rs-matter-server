# Conformance suite

Compares this server with the reference, matterjs-server, over every cluster in the Matter model of matter.js and every vendor cluster that the reference adds.

Each server gets two virtual devices of its own. Endpoint 1 of the first has all the clusters. It answers with sample values and records the TLV that it is sent. The second is a camera that keeps its streams and sessions, answers offers, and can be told to refuse. The suite then compares:

- every attribute in `get_node`, before and after the device reports a change
- every command: the TLV that the device received, and the answer that the client got
- every write to a writable attribute, in the same way
- every event, as `node_event`
- every status that a device can refuse a command or a write with, as the client gets it
- the parent of each endpoint in `get_node`
- the reason for a code that cannot be decoded, a device that is not there and a wrong passcode
- the description of an open commissioning window
- `read`, `batched_device_commands`, `write_atomic_attribute`, `parse_onboarding_payload`, and writes to every endpoint and to a group
- the `camera_*` commands: every answer, every request that the camera gets, and the events
- the two data models: which clusters, commands, attributes and fields only one side has

Each value is tried twice: once with every field and large values, and once with null for every field that can go without a value, as Home Assistant sends it.

## Run it

You need Node 22.13 or later and a release build of the server.

```sh
cargo build --release --manifest-path server/Cargo.toml
cd conformance
npm ci --ignore-scripts
npm test
```

It takes about half a minute, or a minute on a busy machine. Nothing in the build, in CI or in a release depends on it: `.github/workflows/conformance.yml` runs it every week, on demand, and for changes to this folder or to `vendor_clusters.json`.

| Variable | Default | |
|---|---|---|
| `CONFORMANCE_SERVER` | `../server/target/release/rs-matter-server` | The server to test |
| `CONFORMANCE_INTERFACE` | The first with an IPv4 address | The network interface for the devices |
| `CONFORMANCE_PORT` | `5700` | The first of the ports, up to 20 above it |
| `CONFORMANCE_DIR` | A temporary folder | Where to keep the logs and `facts.json`, which has every value that was compared |
| `CONFORMANCE_LOG` | `error` | The log level of the devices |

## When it fails

`known.mjs` lists every accepted difference with its reason and the number of times it occurs. The suite fails on a difference that is not in the list, and on an entry that occurs more or less often than it says. If you fix a bug from the list, remove its entry or correct its count.

A new difference is shown with the value that the model calls for, which tells which of the two servers is right.

## Vendor clusters

`server/src/matter/vendor_clusters.json` has the clusters, attributes, commands and events that the reference adds for vendors. `npm run vendor-clusters` generates it from `@matter-server/custom-clusters`, at the version that `package-lock.json` pins. Run it after a change of that version. `npm test` fails first if the file is out of date.

## What it does not cover

- Clusters, attributes and commands that only this server knows. They are counted under "the two data models disagree".
- Enum values that the model does not define, and values out of range.
- Access control, and `subscribe`, which needs another mode of the server.
- Bluetooth, Thread and Wi-Fi commissioning, and firmware updates.
