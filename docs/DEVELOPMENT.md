# Development

## Build and run

```bash
cargo build --manifest-path server/Cargo.toml --release
LISTEN_ADDRESS=0.0.0.0:5580 STORAGE_PATH=./data \
  ./server/target/release/rs-matter-server
```

## Test

```bash
cargo test --manifest-path server/Cargo.toml               # 468 tests
cargo test --manifest-path server/Cargo.toml -- --ignored  # the 4 ignored; 3 need the network
tools/linux-check.sh                                       # Linux-only paths
tools/linux-check.sh --features bluetooth                  # needs >8 GB
```

`tools/linux-check.sh` runs `cargo check` in an arm64 Linux container, because
a macOS build compiles nothing behind `cfg(not(target_os = "macos"))` — the
built-in mDNS responder, interface selection, socket binding, and the whole
Bluetooth transport. It needs Docker, and for the `bluetooth` feature a VM
larger than Docker Desktop's default; CI is the fallback for that one.

## Layout

The layout and the reasoning behind it are in
[ARCHITECTURE.md](ARCHITECTURE.md). Briefly: `protocol/` is the wire
contract with no Matter types in it, `api/` is one module per area of the
protocol, `matter/` reaches devices through a single-threaded actor,
`responder/` answers them, `state/` is what those share, `storage/` is the
persistent state, and `ws/` is the listener and connection lifecycle. A module
only uses the ones below it.

`server/src/matter/clusters.json` is generated — regenerate it with
`tools/build_registry.py` after upgrading rs-matter. `vendor_clusters.json`
beside it is generated from the reference's vendor clusters: see
[conformance/README.md](../conformance/README.md#vendor-clusters).

## Build the image

```bash
docker build -t rs-matter-server .
```

Then point `image:` in `docker-compose.yml` at that tag. The runtime image is
`gcr.io/distroless/cc-debian12`: glibc and libgcc, no package manager and no
shell.

Building needs a builder with roughly 4 GB of RAM and a few GB of free disk —
rs-matter's generated cluster code is large enough that a single `rustc` wants
more than 2 GB on its own. `--build-arg CARGO_JOBS=1` reduces peak memory at
the cost of build time. A host with that much memory builds its own
architecture without trouble; building for the other one under QEMU is slow
enough that pulling the published image is usually the better trade.

Bluetooth commissioning raises that bar sharply: rs-matter with the `zbus`
feature needs well over 8 GB in a single `rustc`, which no `CARGO_JOBS` value
avoids. It is in the default build because the published image is built by CI
on a 16 GB runner. To build the image on a smaller machine, leave it out with
`--build-arg CARGO_FEATURES=`; the result behaves exactly as a host with no
adapter does.

## Releases

Every commit that lands on `main` and passes CI is released: the version is
derived, the image is published, and a GitHub Release is cut listing the
commits since the last one. Nothing is tagged by hand, and a commit whose
tests fail is never released.

Every tag covers `linux/amd64` and `linux/arm64`, so `docker pull` gets the
host's architecture without being told which. Each is compiled on a runner of
that architecture and the two are joined under one tag — emulated builds are
slow enough to be impractical for a crate this size.

No bare `0` tag is published. While the major is 0 a minor bump may break the
API, so a tag moving across minors would promise a compatibility that does not
exist. From 1.0 on, `1` is published and follows that major.

Every release is a patch bump. To release a minor or major instead, bump
`version` in `server/Cargo.toml` and commit it — the next release takes that
version, and the automatic patches resume from there. The lockfile records
that version too, so refresh it in the same commit:

```bash
cargo metadata --manifest-path server/Cargo.toml --format-version 1 > /dev/null
```

That manifest version is the floor of the series rather than the released
version: the patch comes from the tag history at build time, and CI passes the
result into the build, so `rs-matter-server --version` and the `sdk_version`
Home Assistant displays both report exactly what the image is tagged with. A
build that is not a release — anything built locally — reports the manifest
version.

The mechanics are [tools/next_version.py](../tools/next_version.py), whose rules
are covered by `--self-test` in CI, and
[.github/workflows/release.yml](../.github/workflows/release.yml).
