# Operator guide

The operator runs drones and the tool containers they drive, next to an i3cm core. Drone accounts
are created by a tenant administrator ([../tenant-admin/README.md](../tenant-admin/README.md)).

| Page | Content |
|---|---|
| this page | deploying drones and runners, isolation, the image, building |
| [configuration.md](configuration.md) | every flag, environment variable, default and exit code |
| [egress.md](egress.md) | the way out of a drone network, and the relay to the core |
| [importers.md](importers.md) | `i3cm-scan` and `i3cm-imap`: state files, idempotency, secrets |
| [manifest.md](manifest.md) | `deploy/drones.json` for container starters, tested tool images |
| [tokens.md](tokens.md) | the token file, rotation, exit codes |

## What runs where

| Container | Image | Networks | Volumes |
|---|---|---|---|
| tool, one or more per drone | the official tool image, unchanged, with `i3cm-runner` as entrypoint | the drone's internal tool network only | the runner, read-only; `/work` as `tmpfs` |
| drone | `ghcr.io/i3cm-org/i3cm-drone` | the tool network, and a way to the core (directly or through the relay) | its data volume (`--out`), its token file, secrets if any |
| egress / relay (optional) | `ghcr.io/i3cm-org/i3cm-drone` with entrypoint `/i3cm/i3cm-egress` | the drone network and the outside | none |

One drone serves one tool family (`--worker`) on its filters (`--filter`, in their order of
priority; the docling drone has three). Each `--runner` is one thread of the
drone, and a runner runs one task at a time: for more throughput, start more tool containers and
name each with its own `--runner`. The drone keeps its work directory in `--out` (downloads,
results, the SMTP journal, unfinished unpack finishes): give every drone its own data volume.

## A drone with a tool, step by step

The example runs the docling drone. Names in angle brackets are yours. The textlayer drone is set
up the same way, with the OCRmyPDF image as its tool (`docker.io/jbarlow83/ocrmypdf:v17.14.2`, for
its pdfminer), `--filter @dms:needsMdTextLayer --worker textlayer`.

```sh
# 1. An internal network for the tool: no way out, no published port.
docker network create --internal i3cm-tools-docling

# 2. The runner as a read-only volume, filled once from the drone image.
#    The volume must be new and empty, so it takes over the owner of /target.
docker run --rm --network none --entrypoint /i3cm/i3cm-runner \
  -v i3cm-runner:/target ghcr.io/i3cm-org/i3cm-drone:<tag> install /target

# 3. The official tool image, unchanged, with the runner as entrypoint.
docker run -d --name docling-1 --network i3cm-tools-docling --user 0:0 \
  --entrypoint /i3cm/i3cm-runner -v i3cm-runner:/i3cm:ro \
  --tmpfs /work:size=3g,mode=711 -e I3CM_RUNNER_SPOOL=/work/spool \
  ghcr.io/docling-project/docling-serve-cpu:v1.40.0

# 4. The drone: token file owned by uid 10001, mode 600 or 400.
docker run -d --name drone-docling --network i3cm-tools-docling \
  -v drone-docling-data:/data -v /srv/i3cm/docling.token:/run/secrets/token:ro \
  ghcr.io/i3cm-org/i3cm-drone:<tag> \
  --core https://i3cm.example --token-file /run/secrets/token \
  --filter @dms:needsMdDocling --filter @dms:needsMdDoclingAfter --filter @dms:needsMdDoclingBacklog \
  --worker docling --runner docling-1:8700,docling-1:8701 --out /data
docker network connect <network that reaches the core> drone-docling
```

The drone logs one line per object to stderr (`core: <id>: rendered ok (try 1)`). With nothing to
do it long-polls the first filter's events. On SIGTERM it releases the locks it holds and ends within 5 s.

`deploy/compose.example.yml` shows the tool side for `docling` and `convert` in one
internal network: the official images unchanged, the runner mounted read-only from `./bin` and set
as entrypoint, `user: "0:0"`, `/work` as `tmpfs` with `mode=711`, no published ports. It defines
no drone service; add one per tool family as in step 4.

## Isolation per task

Run the runner as root inside its container: no `--user`, or `--user 0:0` for images that set a
`USER` of their own (docling, `collabora/code`, OCRmyPDF). It then gives every task a fresh UID
(40000–59999, `I3CM_RUNNER_UID_BASE` moves the range) and the task's working directory below
`/work` with mode 700; the command runs under that UID with `no_new_privs`, and the spool is
root's with mode 700. Files the drone places are root's (directories 700, files 600) until their
task gets them.

A tool that reads files it was not given (TeX `\input`, office macros, crafted documents) then
sees neither other tasks nor what they uploaded. Files everybody may read, such as `/etc/passwd`,
stay readable. Mount `/work` as `tmpfs` with `mode=711`.

Without root (or with `I3CM_RUNNER_ISOLATE=0`) tasks share one user, and the runner warns at
start: then use one runner per drone and tenant.

| Rule | Why |
|---|---|
| never publish ports 8700 and 8701 | the runner has no authentication |
| one internal network per drone and its tools | only that drone reaches the runner |
| no Docker socket in any drone or tool container | drones never start containers |
| a container user namespace with fewer than 65,536 UIDs | keep the task UIDs inside it (`I3CM_RUNNER_UID_BASE`) |

## Pickup tickets in the log

Drones and importers hand over files as pickup tickets (kernel 0.12). The kernel has no way to take
a ticket back, so a ticket no operation took uses the account's staging space until it expires.
Each such ticket gets one log line on standard error, with the cause and the size, never the
ticket itself:

```
core: ticket forgotten: dms:render refused; 20480 bytes
cut: ticket forgotten: text ticket, read by mail without consuming; 812 bytes
i3cm-scan: upload interrupted: infrastructure: …; 1048576 bytes
```

`upload interrupted` marks an upload whose answer was lost: the kernel may hold a ticket the drone
never learnt. An upload that provably left nothing in the kernel (no connection, or the kernel
answered busy, syncing or staging space full) writes no such line. Summing the sizes of these lines accounts for the staging space a drone leaves
behind. Error texts are cleaned before they reach a log line, a note or a module: a pickup ticket
`tk_…` becomes `tk_[redacted]`, an upload token `utok_…` becomes `utok_[redacted]`, each up to the
next white space, quote, bracket, comma or semicolon (a `:` or `.` right before white space or the
end stays in the text).

## The image

`ghcr.io/i3cm-org/i3cm-drone` is built from `deploy/Containerfile` by
`.github/workflows/image.yml` on a version tag (`v<version>`, which must match the version of the `i3cm-runner` crate),
for amd64 and arm64. It holds:

| Path | What |
|---|---|
| `/i3cm/i3cm-drone` | the entrypoint |
| `/i3cm/i3cm-runner` | for `install` into a volume |
| `/i3cm/i3cm-egress` | for a relay or egress container (`--entrypoint /i3cm/i3cm-egress`) |
| `/i3cm/i3cm-scan`, `/i3cm/i3cm-imap` | the importers, from 0.7.7 (`--entrypoint /i3cm/i3cm-scan` or `/i3cm/i3cm-imap`); see [importers.md](importers.md) |
| `/i3cm/LICENSE` | Apache-2.0 |
| `/target` | empty, owned by 10001, mode 0755: a new volume mounted here takes this owner |
| `/data` | empty, owned by 10001, mode 0700: the drone's own volume |
| `/tmp` | mode 1777, for small temporary files; a starter usually mounts a `tmpfs` |

All binaries are static; the image has no shell and no CA bundle (the drone carries its TLS
roots; the runner speaks no TLS; `i3cm-imap` takes its roots from `SSL_CERT_FILE` or `SSL_CERT_DIR`,
so mount a CA bundle and set one of them). It runs as user 10001. The workflow refuses a dynamically linked
binary.

The first image is built with the first version tag after 0.1.5; the tag `v0.1.5` predates the
workflow.

### Verifying the image

The workflow signs the image by digest with cosign v2 and the organisation's key, without a
public transparency log, and verifies the signature against `deploy/cosign.pub` before it ends.
Verify the exact digest you run:

```sh
cosign verify --key deploy/cosign.pub --insecure-ignore-tlog=true \
  ghcr.io/i3cm-org/i3cm-drone@sha256:<digest>
```

* `--insecure-ignore-tlog=true` is deliberate: the signature is in no transparency log.
* Take the key from a trusted copy. SHA-256 of the file `deploy/cosign.pub`:
  `8838b4e2f29b68a294bb1a9dd23726758dac33780a323ddd84c1cdd96cf757ef`.
* A tag can be moved; the signature covers the digest only.
* Signatures lie under the tag `sha256-<digest>.sig`, where cosign v2 puts them.

### The runner install volume

`i3cm-runner install DIR` writes `DIR/i3cm-runner` (mode 0555) under a temporary name and renames
it, so the file appears complete or not at all. A second install replaces it. The owner of
`/target` carries over only to a volume that is new and empty when first mounted there; a volume
created elsewhere first belongs to root, and the install (as user 10001) fails with exit code 1.
Mount the volume read-only into the tool containers.

## Building from source

```sh
cargo test --workspace
CC_x86_64_unknown_linux_musl=musl-gcc \
  cargo build --release -p i3cm-drone -p i3cm-runner -p i3cm-egress --target x86_64-unknown-linux-musl
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld \
  cargo build --release -p i3cm-runner --target aarch64-unknown-linux-musl
```

The image workflow builds all three programs natively on amd64 and arm64 runners with
`musl-gcc` for the C parts of some dependencies.

The tests of `crates/worker-host` and `crates/drone` build the worker components under `workers/`
and need the target `wasm32-wasip2` (`rustup target add wasm32-wasip2`). The importers are not in
the image; build them with `cargo build --release -p i3cm-scan -p i3cm-imap`.
