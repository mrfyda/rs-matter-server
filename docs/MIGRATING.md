# Move from matterjs-server

This server can adopt the installation of a matterjs-server: its devices, Wi-Fi
and Thread credentials, and settings. You do not have to add the devices again.

> [!WARNING]
> **After the move, you cannot add new devices yet.** Adding one fails with
> `NoFabricId`, while the devices you had keep working. The fix waits for a
> release of rs-matter: see
> [the roadmap](ROADMAP.md#commissioning-into-an-imported-fabric).

## With Docker

1. Stop matterjs-server.
2. Back up its storage directory. It is the only copy of the identity that your
   devices trust.
3. Get the compose file, as in [Get started](../README.md#1-start-the-server), but
   do not start the server yet.
4. Add the old directory and `IMPORT_MATTERJS` to it:

   ```yaml
   services:
     rs-matter-server:
       volumes:
         - rs-matter-data:/data
         - /run/dbus:/run/dbus
         - /path/to/matter_server:/import:ro
       environment:
         IMPORT_MATTERJS: /import
   ```

5. Make sure that the user 65532 can read the old directory. The container runs as
   that user.
6. See what the server finds. This command changes nothing:

   ```bash
   docker compose run --rm rs-matter-server --import-matterjs-dry-run
   ```

7. Start the server: `docker compose up -d`.
8. Open `http://localhost:5580/health`. `nodes` is the number of your devices.

If the server has the same address as the old one, Home Assistant connects again
by itself. If the address is new, add the **Matter** integration again and enter
the new URL. Home Assistant then changes the entry that it has. Do not delete the
integration, because that deletes its devices too.

## Without Docker

```bash
rs-matter-server --storage-path /data \
  --import-matterjs /root/.matter_server --import-matterjs-dry-run
```

Run it again without `--import-matterjs-dry-run` to import and start. The dry run
prints this:

```
Namespace:              server
Fabric id:              0x1122334455667788
Controller node id:     0x000000000001b669 (112233)
Fabric label:           Living Room
Device NOCs signed by:  the root CA
Nodes:                  2
                        1 — 2 address(es), fabric index 3 on the device
                        2 — 0 address(es)
Wi-Fi credentials:      default (home-network), guest (guest-net)
```

## Why the devices stay

A Matter device recognises its fabric by the root public key and grants
administrative access to one controller node id, so this server presents the
identity the devices already trust: the same root certificate, the same
controller certificate and operational key, and the same IPK. Node ids, the
fabric label, the node-id counter, and the Wi-Fi and Thread credentials come
across too, so Home Assistant keeps its devices and entities.

What it does *not* copy is the cached attribute values. matter.js stores those
decoded into its own object model; the devices are the authority, so each node
is read afresh instead. Until a node answers that first read it is reported
unavailable and carries no attributes — normally a few seconds. Sleepy devices
take longer, exactly as they do after any restart.

## Good to know

- **The source directory is only read.** Stop matterjs-server first, then start
  this one. If you want to go back, point matterjs-server at that same
  directory: it is byte for byte as it was.
- **The import happens once.** After this server has a fabric of its own the
  flag is ignored with a log line and the source is not read, so it is safe to
  leave in the compose file or unit, even once the old directory is gone.
- **An interrupted import is finished by the next start.** That needs the flag
  and the source, so keep both until the server has started once. Without them
  it refuses to start rather than run without your nodes.
- **Every file-based storage driver is read** — matter.js's current `wal`
  format, the older one-file-per-key `file` format, and `json`. A directory written
  by the `sqlite` driver has to be converted first: start matterjs-server once
  with `MATTER_STORAGE_DRIVER=wal`, let it exit, then import.
- **A bad path costs nothing.** The source is read before this server's storage
  is touched, so a mistyped path fails with an error and leaves you able to
  retry rather than with a fabric of our own to delete.
- **An installation that came from the Python Matter Server works too.** Its
  certificates run through an intermediate CA, and that key comes across.
