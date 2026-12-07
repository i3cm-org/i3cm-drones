# Documentation

This repository holds the drones of [i3cm](https://github.com/i3cm-org/i3cm-base): programs
outside the kernel (the *core*) that fetch work from it, run tools on that work and write the
results back. The kernel's own documentation is in
[i3cm-base/docs](https://github.com/i3cm-org/i3cm-base/tree/main/docs).

Status: 0.2.0, under heavy development. Flags, file formats and module contracts change until 1.0.
Pin exact versions.

## Compatibility with the kernel

| This repository | Kernel | Files are handed over as |
|---|---|---|
| 0.2.x | 0.12 or later | pickup tickets (`POST /v1/upload-tokens`, then the upload address the kernel names) |
| 0.1.x | 0.11; 0.11.1 or later for deleting unassigned uploads | upload ids (`POST /v1/uploads`) |

The 0.2 drones and importers speak only pickup tickets, with no mode that serves both. On a
kernel without upload tokens they stop with `upload.kernel_too_old`; see
[decision 0013](decisions/0013-pickup-tickets-without-dual-mode.md). Kernel 0.11 is served by the
0.1.x releases only; these pages describe 0.2. Going back from 0.2 to 0.1.x needs the importers'
state files from before the switch: 0.1.x cannot read a 0.2 state file that has a `pending` entry
(see [operator/importers.md](operator/importers.md)).

| You want to | Read |
|---|---|
| Understand how tool, worker, drone and runner fit together | [architecture.md](architecture.md), then [decisions/](decisions/README.md) for why |
| Deploy drones and tool containers | [operator/README.md](operator/README.md), [operator/configuration.md](operator/configuration.md) |
| Look up a flag, a default or an exit code | [operator/configuration.md](operator/configuration.md) |
| Give drones a way out to mail servers, and a way to the core | [operator/egress.md](operator/egress.md) |
| Import a scan folder or a mailbox | [operator/importers.md](operator/importers.md) |
| Start drones from a container starter | [operator/manifest.md](operator/manifest.md) |
| Handle drone tokens and their rotation | [operator/tokens.md](operator/tokens.md) |
| Create drone accounts and watch them | [tenant-admin/README.md](tenant-admin/README.md) |
| Write a worker component | [developer/workers.md](developer/workers.md) |
| Write a module that drones serve | [developer/drone-modes.md](developer/drone-modes.md) |
| Drive a runner yourself | [developer/runner-protocol.md](developer/runner-protocol.md) |
| Use the client library for the core | [developer/core-client.md](developer/core-client.md) |

## Quickstart: from a drone account to a first rendered document

This uses the `text` drone, which needs no tool container. You need a running core (the module
`dms` is active in every tenant), a token of a tenant administrator, and the binary `i3cm-drone`
(`cargo build --release -p i3cm-drone`, or the image, see [operator/README.md](operator/README.md#the-image)).

**1. Create the drone account** (tenant administrator). The token is shown once.

```sh
export SERVER=https://i3cm.example H="Authorization: Bearer $ADMIN_TOKEN"
curl -s -H "$H" -H 'Content-Type: application/json' -X POST $SERVER/v1/drones \
  -d '{"name": "text-1", "profiles": ["dms:renderer"], "ttl": 90}'
# {"id": "<drone id>", "name": "text-1", "profiles": ["dms:renderer"],
#  "token": {"id": "...", "token": "<token>", "expiresAt": "..."}}
```

**2. Store the token in a file only you can read.** The drone refuses a token file that group or
others may read, and never takes a token on the command line.

```sh
(umask 077; printf '%s' '<token>' > drone.token)
```

**3. Start the drone.** It locks documents of the dms filter `needsMdText`, converts them inside
the drone and hands the result to `dms:render`.

```sh
i3cm-drone --core $SERVER --token-file drone.token \
           --filter @dms:needsMdText --worker text --out ./drone-data
```

**4. Add a document** (as any user who may write to the dms room), the way the kernel's
quickstart does it: an upload token, the upload, then an operation that names the pickup ticket:

```sh
UT=$(curl -s -H "$H" -X POST $SERVER/v1/upload-tokens)
TK=$(curl -s -H "Authorization: Upload $(echo "$UT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')" \
  -H 'X-Filename: note.txt' -X POST --data-binary @note.txt \
  "$(echo "$UT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["url"])')?single=1&mediaType=text/plain" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["ticket"])')
DMS=$(curl -s -H "$H" $SERVER/v1/rooms | python3 -c 'import json,sys; print(json.load(sys.stdin)["dms"])')
curl -s -H "$H" -H 'Content-Type: application/json' -X POST $SERVER/v1/orders -d '{"ops": [
  {"op": "create", "ref": "d", "room": "'$DMS'", "types": {"dms:Document": {"title": "Note"}}},
  {"op": "content", "id": "d", "ticket": "'$TK'"}]}'
```

The drone wakes on the filter's event and logs `core: <id>: rendered ok`.

**5. Read the rendition:**

```sh
curl -s -H "$H" $SERVER/v1/objects/<document id>/texts/md
```

For PDFs, scans and office files the drone drives a tool in its own container through
`i3cm-runner`. The steps are the same; the drone gets `--runner` and a tool network. See
[operator/README.md](operator/README.md).
