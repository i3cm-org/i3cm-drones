# Architecture

Drones do the long-running work of i3cm outside the kernel: text recognition, conversion,
unpacking, mail import and mail sending. This page explains the parts and how they fit; the
details are in the developer and operator guides, the reasons in [decisions/](decisions/README.md).

```mermaid
flowchart LR
  subgraph Core["i3cm core (kernel + modules)"]
    API["REST API /v1<br/>locks, events, uploads,<br/>module operations"]
    F["named filters of modules<br/>(dms:needsMdDocling, …)"]
  end
  subgraph DroneNet["drone network (internal)"]
    D["i3cm-drone<br/>frame + worker"]
    subgraph Tool["official tool image, unchanged"]
      R["i3cm-runner<br/>(entrypoint, read-only)"]
      T["tool<br/>ocrmypdf, docling, soffice"]
    end
    E["i3cm-egress<br/>relay / SNI egress"]
  end
  I["i3cm-scan, i3cm-imap<br/>importers"]
  D -- "port A (HTTP), port B (files)" --> R
  R --> T
  D -- "token, HTTPS" --> E
  E -- relay --> API
  I -- "token, HTTPS" --> API
  E -. "allowed names only" .-> Ext["SMTP / IMAP servers"]
  F -.-> API
```

## Terms

* **Tool:** a program that knows nothing about i3cm (OCRmyPDF, docling, LibreOffice). It runs in
  its official container image and is always called directly and synchronously, never through a
  queue of its own.
* **Worker:** task in, rendition out. A worker knows its tool's command line and judges the
  result. Workers come in two forms (see [The worker host](#the-worker-host)):
  * built-in native workers of the frame for the ladder of renditions: `ocrmypdf`, `textlayer`,
    `docling`, `convert`, `text`; and the built-in executors `smtp`, `tnef`, `mail-cut`, `mail-recheck` and `op` of the job mode;
  * worker components: WebAssembly components of the WIT world `i3cm:worker`, signed packages
    such as `mdplain` and `archive-pdf` in `workers/`.
* **Drone:** `i3cm-drone`, a frame outside the core that finds work through a named filter, feeds
  a worker and writes the result back through the module's operation, under its own drone
  account.
* **Runner:** `i3cm-runner`, a static binary mounted read-only into the unmodified tool image and
  set as its entrypoint. It runs commands it is given and moves files; it has no tool logic.

| Program | Crate | What |
|---|---|---|
| `i3cm-drone` | `crates/drone` | the frame: core, files, job and unpack modes |
| `i3cm-runner` | `crates/runner` | task runner inside a tool container, static (musl) |
| `i3cm-egress` | `crates/egress` | way out of a drone network, relay to the core, static |
| `i3cm-scan` | `crates/scan-import` | scan folder importer |
| `i3cm-imap` | `crates/imap-import` | IMAP importer |
| library | `crates/core-client` | client for the core: uploads, idempotency, locks, events |
| library | `crates/worker-host` | host for worker components |
| library | `crates/unpack` | TNEF, ZIP, tar, gzip reader within counted limits |
| library | `crates/mailpage` | a mail (`.eml`) as one HTML page, input of `archive-pdf` |
| library | `crates/dms-version` | the version of dms the kernel names, its order, a watch that reads it again; what drone and scan importer send depends on it |
| library | `crates/token` | the bearer token while a program runs: token file read again on a timer, new token confirmed, previous one in reserve, exit code 4 |

Apart from the kernel repository (`i3cm-text`, pinned to a commit: the `md` → `mdplain` cutter,
the verdict on a rendition, HTML → Markdown within limits for untrusted HTML), the drones depend on
no other i3cm repository.

## The ladder of renditions

A document gets its text `md` from a ladder of tool families. **The ladder lives in the filters
of the module dms, not in the drone.** Each drone runs one tool family against an ordered list of its filters; when
its result is `poor` or `empty`, dms moves the document into the filter of the next family. The
filters belong to dms and may change with it; at the time of writing:

| dms filter | Drone kind (`--worker`) | Stage recorded | Takes |
|---|---|---|---|
| `needsMdTextLayer` | `textlayer` | `text` | PDFs not tried yet: their text layer, without OCR |
| `needsMdDocling` | `docling` | `docling` | images, DOCX, PPTX, XLSX, PDFs where no text layer drone runs (first in the docling drone's list) |
| `needsMdDoclingAfter` | `docling` | `docling` | PDFs whose text layer was `poor` or `empty`; records with text from an earlier stage (only `ok` replaces it) |
| `needsMdDoclingBacklog` | `docling` | `docling` | older records, offered only while `needsMdDoclingAfter` is empty |
| `needsMdConvert` | `convert` | `convert` | ODT, ODS, ODP, DOC, XLS, PPT, RTF |
| `needsMdText` | `text` | `text` | text, Markdown, HTML, CSV, text parts of mails |
| `needsUnpack` | `--mode unpack` | — | ZIP, tar, gzip archives |

Every attempt ends in one **outcome**: `ok`, `poor` (text produced, verdict below threshold),
`empty`, `skipped` (not for this tool, for example an encrypted PDF) or `failed`. The verdict is
judged from the output, not from exit codes: visible characters per page (at least 100),
replacement characters (at most 1 %), characters in total (at least 20). These are starting
values. Two refinements:

* **Relative floor.** On the rung that has a successor (`textlayer`), an `ok`
  result with fewer words per page than 0.333 × the median of this drone's last 200 `ok` results
  (once there are 30) becomes `poor`, so the next rung gets the document.
* **Weak text beats no text.** Where dms keeps it (`textlayer`, `convert`, `text`, and `docling` on a
  record without text), a `poor` result carries its text: search is better with weak text than
  with none. See [decision 0012](decisions/0012-weak-text-beats-no-text.md).

## The drone frame and its modes

`i3cm-drone` is one binary with these modes. Details and the contracts with modules are in
[developer/drone-modes.md](developer/drone-modes.md).

| Mode | Selected by | Work comes from | Result goes to |
|---|---|---|---|
| core | `--core` | objects of a dms filter, one lock per object | `dms:render` with the lock |
| files | `--queue` | a JSONL queue of local files | `md/`, `mdplain/`, `records.jsonl` in `--out` |
| job | `--mode job` | jobs of a module's filter; the module's input operation names worker, task and inputs | the module's done or fail operation |
| unpack | `--mode unpack` | unpacking records of `@dms:needsUnpack`, one lock per record; the ops name the record's archive | `dms:addParts` in groups of 50, closed by `dms:finishUnpack` |
| extract child | `--extract` (internal) | one TNEF or archive file, one image to flatten, or one mail to cut | numbered files and a JSON report for its parent drone; a flattened PNG |

Common rules of every mode:

* **Infrastructure never counts.** When a runner, tool or the core fails on infrastructure, the
  drone frees the lock at once and writes nothing; the object comes back. Only what the tool or
  worker decided becomes an outcome.
* **Errors are classified by `error_id`**, not by HTTP status alone: infrastructure (retry
  later), refusals for every object (stop, exit code 3), refusals of one object (leave it).
* **Every write carries an idempotency key** derived from the facts of the attempt, so a repeat
  after a broken connection sends the same body under the same key and gets the stored answer
  ([decision 0015](decisions/0015-idempotency-with-pickup-tickets.md)).
* **Files go as pickup tickets.** A file is uploaded right before the operation that names its
  ticket (`"ticket": "tk_…"`); a ticket is a capability and never appears in a log line, note or
  report. The kernel cannot take a ticket back: one that no operation took is forgotten with a log
  line naming the cause and the size, and expires
  ([decision 0013](decisions/0013-pickup-tickets-without-dual-mode.md)).
* **Locks are kept alive** at half their time while the work runs, and released by the module
  operation that commits the result (`I3cm-Lock-Release: true`).
* **On SIGTERM or SIGINT the drone gives back its locks and ends** (exit 128 + signal): from the
  signal on it takes no lock, begins no effect and reports nothing (so a child killed by the
  group's signal is not reported); the cut's mark goes, every lock it holds is released (in
  parallel, at most 5 s), and a second signal ends it at once. Workers may go on for those
  seconds on released locks without effect. A lock under a begun send is not released but left
  to expire, so no other drone sends the mail meanwhile. The kernel counts an expired lock taken
  through a filter on a processing type as a failed attempt, one released before it expires not. It is still built to be killed at any point; see
  [decision 0010](decisions/0010-built-to-be-killed.md).

## The runner and its isolation

The drone talks to a runner over two ports: port A (HTTP, default 8700) runs one task at a time
and serves files; port B (raw TCP, default 8701) takes one file per connection. Each task runs as
a fresh process group with a deadline; when it passes, the whole group gets SIGTERM, then SIGKILL
after 3 s. The runner reaps orphans and can run as PID 1.

**The runner has no authentication at all.** It can read and write any path its process may.
It therefore lives with its drone in an internal network and publishes no port
([decision 0002](decisions/0002-runner-without-authentication.md)).

Running as root inside its container, the runner gives every task a fresh UID (40000–59999) and
a working directory of mode 700 below `/work`, and runs the command with `no_new_privs`. A tool
that reads files it was not given (TeX `\input`, office macros, crafted documents) sees neither
other tasks nor the spool. The protocol is in
[developer/runner-protocol.md](developer/runner-protocol.md).

## The worker host

Worker components are WebAssembly components (wasmtime, component model) built against the WIT
world `i3cm:worker@0.1.0` (`wit/worker.wit`, a copy of the kernel's file). The component gets no
file system, no network and no environment. It reads inputs through `read-input`, hands over files
through `write-output`, and reaches tools only through `run-tool`, which the drone maps to a
runner of the tool's container. Each run has its own store with limits: 512 MiB of memory, a
wall-clock budget, 64 MiB and 32 files of output, 1 MiB of log.

The same component runs in the drone (with tools) and in the kernel's worker preview (without
tools; `run-tool` fails with `worker.needs_tools` there). Packages are signed with ed25519; the
drone checks the signature against its own trusted keys. See
[developer/workers.md](developer/workers.md) and
[decision 0003](decisions/0003-workers-as-webassembly-components.md).

The rungs of the ladder are still native workers in the frame. A worker component can serve a
rung only when its name is one of `textlayer`, `ocrmypdf`, `docling`, `convert`, `text` and it
reads the content; the job mode runs only components (or the built-in `smtp`, `tnef` and `mail-cut`).

## Egress and relay

A drone network is internal. Two ways lead out of it, both through `i3cm-egress` from the drone
image:

* **relay:** plain TCP from the drone network to the one address of the core. Nothing else.
* **egress:** TLS connections on ports 443, 465 and 993, passed on only when the server name
  (SNI) in the ClientHello and the port are on an allow list fixed at start, and only to public
  addresses of that name. TLS is not opened.

Each connection gives one JSON line, never content. See [operator/egress.md](operator/egress.md)
and [decision 0009](decisions/0009-egress-by-server-name.md).

## Importers

`i3cm-scan` brings files of a scan folder into dms (`dms:import`); `i3cm-imap` brings messages of
IMAP folders into mail (`mail:import`). Both are read-only towards their source: the scan importer
remembers what it took in a state file (or moves files to a receipt folder), the IMAP importer
opens folders with `EXAMINE` and fetches with `BODY.PEEK`. Every write carries an idempotency key
derived from business facts (scanner channel and SHA-256; mailbox, folder, UIDVALIDITY and UID), so a
retry after a break resends the same body with the same tickets, kept in the state file
([decision 0015](decisions/0015-idempotency-with-pickup-tickets.md)). Passwords stay in a local secrets file and can be bound
to hosts. See [operator/importers.md](operator/importers.md).

## Image and manifest

`ghcr.io/i3cm-org/i3cm-drone` holds `i3cm-drone` (the entrypoint), `i3cm-runner` and
`i3cm-egress`, static, for amd64 and arm64, without a shell, as user 10001. It is built on a
version tag and signed by digest with cosign. The runner reaches a tool container through a
read-only volume filled once from this image (`i3cm-runner install`).

`deploy/drones.json` describes each kind of drone for a container starter: drone image, tool
images and versions, data volume, secrets, stop grace and the profiles its account needs. The
drone's own settings (mode, worker, filter, operations) belong to the core, not to the manifest.
See [operator/README.md](operator/README.md) and [operator/manifest.md](operator/manifest.md).

## Trust boundaries

| Boundary | What is not trusted | Measure |
|---|---|---|
| Documents → tools | the content of every document | tools run in their own container, each task under a fresh UID in a directory of mode 700, with a deadline over the whole process group |
| Containers → drone | TNEF and archive files, mails to cut | parsed in a child process with limits on CPU time, address space, file size, open files and processes, with an emptied environment (only `I3CM_DRONE_PID`); its report is checked before use; paths from a container never reach the file system ([decision 0008](decisions/0008-untrusted-containers-in-a-limited-child.md)) |
| HTML and Markdown → core | HTML bodies, links in results | HTML → Markdown within limits; links and images to `data:`, `javascript:` and `vbscript:` taken out of `md`; no SVG images; names in tables of contents escaped |
| Drone → runner | nothing: the runner trusts every caller | the runner lives in an internal network without published ports; only its drone reaches it |
| Drone → core | the drone's own rights | one drone account per drone with tailored profiles; token in a file of mode 600, never in argv ([decision 0005](decisions/0005-own-account-and-token-file.md)) |
| Core → drone | data the core names (mail servers, credential references) | passwords stay local; a password bound to hosts goes only to those; `I3CM_BOUND_SECRETS_ONLY` refuses unbound ones |
| Drone network → internet | every outbound connection | `i3cm-egress`: allow list by server name and port, public addresses only |
| Supply chain | worker packages, the drone image | ed25519 signatures on worker packages, checked by the drone; cosign signature on the image digest ([decision 0011](decisions/0011-signed-images-and-worker-packages.md)) |

## Kernel 0.12

Version 0.2 needs kernel 0.12 and speaks only pickup tickets; on an older kernel it stops
(`upload.kernel_too_old`; [decision 0013](decisions/0013-pickup-tickets-without-dual-mode.md)).
The core client comes from the kernel repository (`i3cm-core-client`, pinned to a commit).
The importers keep each pickup ticket in their state file until an answer settles it, so a
repeat after a lost answer sends the same body under the same key; see
[operator/importers.md](operator/importers.md).

**Frozen objects.** Before a drone creates or uploads images or parts it reads `frozen` from the
object. The text ladder sends only the texts to a frozen object; the TNEF executor leaves it
alone. The unpacker unpacks a frozen archive like any other: dms 0.5 makes loose parts of its
files, so `--work-on-frozen` has no effect there. `--work-on-frozen` (off by default) turns this
off for a kind of drone whose module makes objects of their own for such results
([decision 0016](decisions/0016-frozen-objects.md)).

**Skip list.** Objects a drone cannot work on for a while (frozen, texts refused for lack of
`derive`, `ticket.invalid` twice, a render key that stays taken) go on a skip list kept on disk per
filter. Listed objects get no upload and no operation; their locks only make the filter hand out
the objects behind them. A filter that offers a full window of 50 listed objects three rounds in a
row ends the drone with exit code 5
([decision 0017](decisions/0017-skip-list-and-exit-code-5.md)).

**Token changes while running.** Drone and importers read their token file again every 60 s and
after a refused token, confirm a new token at once with `GET /v1/drones/me` and keep the previous
one until then, so a container starter's token bridge (a provisional token, valid together with the
old one until acknowledged) causes no refusal. With no token accepted they wait up to 120 s for a
new file and end with exit code 4
([decision 0014](decisions/0014-token-bridge-handling.md), [operator/tokens.md](operator/tokens.md)).
Open: whether the kernel counts the confirmation as the acknowledgement, the error id of an expired
provisional token, and how a drone outside a starter learns its expiry.

The kernel-side parts of this (the client's token swap and the bridge) live in the kernel
repository.
