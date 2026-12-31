# i3cm-drones

Due to limitations in my Claude plan, work on the next milestone is paused: this repo contains the current implementation plus the spec and decisions for the next milestone; its implementation will be delivered soon.

**i3cm brings agentic work to systems of record.** AI agents are fast, flexible and productive. Business software has to be traceable, true to its data and reliable. i3cm joins the two. Every change is a transaction and creates a new version, nothing is overwritten, and every state can be traced and restored. That makes it safe to let agents work directly on the data a business depends on. The same base scales from one person's knowledge store to replacing an ERP.

**Agents work the way they already do.** Today's agents are at home with Unix tools and file systems: `ls`, `cat`, `grep`, `find`, editors and pipes. i3cm meets them there instead of inventing a protocol of their own. The data appears as a file system, and Unix tools read and write it, with the same rights and the same versioning as the API. Agents need no adapter and no training on a new interface, so they work at full speed; our current tests confirm this.

**From notes to an application — if you want one.** Agents like to work in plain Markdown files: notes, decisions, task lists. In i3cm such a working folder is data from the first line — every file is an object with a type and a history — and it can stay that way: flexible, changed by agents and people as the work requires. When a way of working has proven itself, it can be turned into an application with rights, checks and a user interface, while the files remain the same objects. An existing wiki is brought in with one tool, and a mere pile of documents is first turned into such a wiki the way agents already do well.

**Quickstart.** One command starts i3cm on your machine: `podman run --rm -it -v $XDG_RUNTIME_DIR/podman/podman.sock:/run/podman.sock ghcr.io/i3cm-org/i3cm-start:<version> up single`. Details, Docker, macOS and Windows, and the start prompts for agents are in [i3cm-start](https://github.com/i3cm-org/i3cm-start) ([start prompts](https://github.com/i3cm-org/i3cm-start/tree/main/prompts)).

**Under heavy development.** i3cm is young and moves fast. Interfaces, data formats and module contracts are not stable yet, and by design they will change until 1.0. Pin exact versions and expect breaking changes.

**Built with agentic software engineering.** Agents write most of the code, tests and documentation. People set the direction, make the decisions and are responsible for the result. Agents built on other models than the one that wrote a change review it, and every design decision is recorded.

**Free as a base, open for business.** We believe that base software like this should be free: it opens up many possibilities and leaves users in control of their own systems. That is why i3cm is open source under Apache-2.0. We invite everyone to contribute general-purpose modules as open source too, and we also want specialised software on top of i3cm to be offered under commercial licenses. Apache-2.0 allows both, and its explicit patent grant protects everyone who uses or contributes to i3cm.

**Contributions welcome.** Ideas, questions, bug reports and code are all welcome. Topics where help is especially wanted are collected in the [Discussions](https://github.com/i3cm-org/i3cm-base/discussions). The [documentation](https://github.com/i3cm-org/i3cm-base/tree/main/docs) explains the concepts.

**This repository** holds the drones of [i3cm](https://github.com/i3cm-org/i3cm-base): programs outside the kernel (called the core below) that fetch work from it, run tools on that work and write the results back. Modules bring the business functions, such as tasks, documents and mail. The kernel provides objects, versions, rights and the interfaces for people and agents.

Helpers for i3cm: a static runner that drives unmodified official tool images, a generic drone frame, and workers for tools such as OCRmyPDF and docling.

Status: 0.7.7. Licensed under Apache-2.0. Works with kernel 0.13.0 or later (the pre-release 0.13.0-alpha.1 included) and hands over files as pickup tickets only; kernel 0.11 is served by the 0.1.x releases.

**Documentation:** [docs/](docs/README.md) holds the reference: architecture, operator and tenant administrator guides, developer references and the design decisions. Where this README and `docs/` differ, `docs/` is the more precise.

Workers: `ocrmypdf` (scans and images via `img2pdf`, an image with transparent pixels laid onto white first, in a child process with limits and keeping its resolution (PNG, WebP, GIF, BMP and single-page TIFF up to about 100 megapixels; a transparent multi-page TIFF or an animated GIF, WebP or PNG goes as it is, and so does an image whose flattening failed), with the text layer of digital pages), `docling` (PDF, DOCX, PPTX, XLSX with tables, and the images TIFF, JPEG, PNG, WebP, BMP and GIF as they are), `convert` (ODF, DOC, XLS, PPT, RTF through LibreOffice headless to HTML, then `htmd`; by default the LibreOffice core of the unchanged official `collabora/code` image, `--soffice PATH` otherwise), `text` (text, Markdown, HTML via `htmd`, CSV as a table, and the text parts of mails: delivery reports, headers, calendars, AMP as HTML; runs inside the drone, no runner), `textlayer` (the text layer of a PDF as it is, without OCR, via pdfminer in the OCRmyPDF image; the first rung for PDFs, stage `text` against `@dms:needsMdTextLayer`: a scan without a text layer comes out `empty` and goes on to OCR, a PDF locked by a password is `skipped` with `pdf.encrypted`).

## Terms

- **Tool:** a program that knows nothing about i3cm (docling, OCRmyPDF, Typst, ...). It is always called directly and synchronously, never through a queue of its own.
- **Worker:** task in, rendition out. It knows its tool's command line. A worker is either built into the frame in native Rust (the rungs of the text ladder: `ocrmypdf`, `textlayer`, `docling`, `convert`, `text`) or a signed WebAssembly component of the WIT world `i3cm:worker`, run by the frame's worker host (`--worker wasm:PKG` or `worker:NAME`; job mode always uses components).
- **Drone:** a frame outside the core that finds work, feeds a worker, and writes results back.
- **Runner:** `i3cm-runner`, a static binary mounted read-only into the official tool image and set as its entrypoint. It has no tool logic.

## Crates

| Crate | What |
|---|---|
| `crates/runner` | `i3cm-runner`, static (musl), amd64 and arm64 |
| `crates/drone` | `i3cm-drone`: queue → worker → `md`, `mdplain`, record; or objects of a dms filter by lock → worker → `dms:render` |
| `crates/mailpage` | a mail (`.eml`) as one HTML page: header, body with its `cid:` images resolved, attachments; scripts, frames and remote references taken out |
| `workers/archive-pdf` | worker component: a mail as an archive PDF (PDF/A-2) through LibreOffice (tool `soffice`, `collabora/code`) |
| `crates/worker-host` | host for worker components of the world `i3cm:worker` (`wit/worker.wit`, 0.1.0): no file system or network for the component, limits per run (memory, wall-clock budget, outputs, log), `run-tool` through the frame's runners |
| `i3cm-drone --worker wasm:PKG` | runs a worker package in the frame: signature checked against `--trusted` keys and those in `--trusted-file` (by default `/run/secrets/trusted-keys` if present; owned by the drone's user or root and not writable by group or others) (`--allow-unsigned` for development), tools of its manifest mapped to the thread's runner |
| `i3cm-drone --worker worker:NAME` | fetches the installed package from the core (`GET /v1/workers/NAME/package`, signature from `I3cm-Signature`) and checks it the same way; with `--core` it works on the core's objects, with `--queue … --packages URL` only on local files |
| `i3cm-drone --mode job` | jobs of a module's named filter: the module's input operation names worker, task and inputs, a worker component runs them, the result goes back through its done operation, a failure through its fail operation (`--input-op`, `--done-op`, `--fail-op`, or the same keys in the free settings of the drone's configuration); the drone runs only the worker it was given. Refusals named with `--closed-id` (`closedIds`) say the job is closed already: no report, the lock freed, the job done. With `--fail-with kernel --fail-type ns:Type` (`failWith`, `failType`) a failed attempt goes to the kernel's `POST /v1/objects/{id}/fail` instead of the fail operation and the kernel counts the attempts (kernel 0.13.0 or later; the default stays the module's fail operation); tpl 0.5's renderers need it. Warnings in the module's answer are logged and change nothing. For mail's archive PDFs (`mail:readyToArchive`, one `mail:ArchiveTask` per mail, the frozen mail as input) the manifest carries the whole setup |
| `i3cm-drone --mode job --worker smtp` | sends finished mails of a module (`mail:sendJob` → `mail:sent`, or any module with the same contract) over the SMTP access of their `mail:Mailbox`: the `.eml` unchanged, recipients from the job (Bcc only in the envelope), the password resolved locally through `credentialRef` in `--secrets FILE` (0600), exactly once through a journal per job, paced per mailbox (its `sendRate`, from the job or the mailbox; at least 1/min and at most `--smtp-rate-max`, default 600/min; without one `--smtp-rate`, default 30/min); one lane per mailbox, so a slow mailbox holds up only its own mails, at most `--smtp-connections` (default 4) SMTP connections at once and `--smtp-held` (default 500) send jobs locked at once (one thread keeps their leases; a lease is renewed right before its send, a job whose lease was lost is not sent); plain SMTP only to `--smtp-plain-hosts` |
| `i3cm-drone --mode job --worker tnef` | the parts of a TNEF attachment (`winmail.dat`) for mail (`mail:tnefJob` → `mail:addTnefParts`, failures through `mail:failTnef`): the attachments as parts with their names and media types (an embedded message as one part of type `application/vnd.ms-tnef`), the body (compressed RTF, encapsulated HTML or text) as `body.md`, outcome `ok`, `partial` or `skipped`; at most 50 parts, 64 MiB each, 256 MiB together |
| `i3cm-drone --mode job --worker mail-cut` | cuts a mail the mail module could not read itself (an original above 16 MiB) for mail (`mail:cutJob` → `mail:cutMail` in groups, failures through `mail:failCut`): headers, texts, parts and nested mails, read in a child process with the mail module's own reader (`mail-read`) and limits (three times the original plus 256 MiB of memory, 10 minutes) and reported in groups of at most 100 parts, 20 nested mails and 32 MiB of texts as tickets; originals up to `--max-mail-size` (512 MiB); a report whose answer was lost goes again with the same key and tickets |
| `i3cm-drone --mode job --worker mail-recheck` | checks once, against its real original, a mail stored from a stripped copy (`mail:recheckJob` → `mail:recheckMail`, failures through `mail:failRecheck`): reads the original as the module does and compares the values stored; reads only |
| `i3cm-drone --mode job --worker op` | unfinished work a module does itself, in portions: the drone locks the object from the module's condition and calls its step operation (`ns:stepX`) while it answers `more`, releasing the lock between portions and locking the object again after a second, failures through `ns:failX`; first process: massmail's `massmail:stepPrepare`. With `--fail-with kernel` it follows the operations contract (`{id, tx?, portion}`, the answer's `tx` carried to the next portion, `failX` with `kind` and `error` as a clean-up, then the kernel's `fail`, `final` from `params.final`); for tpl 0.5's `templates-run` |
| `i3cm-drone --mode unpack` | archives of `@dms:needsUnpack` become parts of the archive (the filter hands out unpacking records, dms 0.5: the record is locked, the operations name its archive; a frozen archive is unpacked like any other, into loose parts): ZIP (with ZIP64, deflate64), 7z (LZMA, LZMA2, copy, BCJ, BCJ2 and delta filters, dictionaries up to 256 MiB; entries packed with PPMd, BZip2, Deflate or Zstd are `unsupported`, the archive `partial`; recognised by its signature, whatever the media type says), tar, tar.gz, and gzip as one packed file; RAR, and content that is not the archive it claims to be, are `skipped` (`archive.unsupported`), as are ZIPs that are documents (OOXML, ODF, EPUB: `archive.office`) or programs (JAR: `archive.program`). Parts go in groups of 50 through `dms:addParts` with the lock held (existing ones, `dms.duplicate_part`, are left out); `dms:finishUnpack` closes with the table of contents as `md`. Per archive at most 1000 files (less what the archives above made), 1 GiB read, 512 MiB per entry, and never more than the whole tree of the outermost archive has left of dms's 10,000 parts and 4 GiB; an archive with two archives above it is not unpacked (`archive.too_deep`); while the outermost archive is still `partial`, the lock goes back without a report; `version.changed` is repeated under the same lock. A finish refused for good goes once more without the table of contents, then as `failed`. A run interrupted after its first parts is never closed: a redo marker in the work directory has the record locked by id and unpacked again in full (queries first) at the start of a later round, and a drone's own trouble after parts closes as `failed`, which deletes nothing; `contentHash` goes with every call (dms 0.4.3), and new content (`dms.content_changed`) gives the lock back without a report |
| `crates/unpack` | reads TNEF, ZIP, 7z, tar and gzip entry by entry within limits counted while reading; entries are written under running numbers, never under a path from the container; paths become cleaned labels (`/` only, no leading `/`, drive or UNC prefix, `..` as `_`, no control characters, at most 1024 bytes, unique within the container) |
| `workers/mdplain` | worker component `mdplain` (wasm32-wasip2), built on `i3cm-text`; `workers/testkit` is a test component for the host |
| `crates/scan-import` | `i3cm-scan`: scan folder → upload → `dms:import`; read-only with a state file, or with a receipt folder |
| `crates/egress` | `i3cm-egress`: the way out of a drone network and the relay to the core, static; see *Egress* |
| `crates/imap-import` | `i3cm-imap`: mailbox folders, read-only (EXAMINE, BODY.PEEK) → `mail:import`; resumes after an abort; special folders go to mail as `Trash`, `Drafts`, `Junk` (by attribute, else by a list of names); `--folders all` takes junk and drafts, leaves trash out (`--include-trash`, `--skip-junk`) |
| `crates/dms-version` | the version of dms the kernel names (`GET /v1/modules`), its order, and a watch that reads it again every 10 minutes; the drone and `i3cm-scan` choose what they send by it |
| `crates/token` | the bearer token while drone and importers run: the token file is read again every 60 s and after a refused token, a new token is confirmed with `GET /v1/drones/me` and the previous one kept until then, and with no token accepted the program waits up to 120 s for a new file, then ends with exit code 4; see [docs/operator/tokens.md](docs/operator/tokens.md) |

From the core repository [`i3cm-org/i3cm-base`](https://github.com/i3cm-org/i3cm-base) (over HTTPS, pinned to a commit): `i3cm-core-client`, the client for the core as drones use it (uploads with upload tokens, pickup tickets and resume, idempotent calls, error classes, locks by filter, events; see [docs/developer/core-client.md](docs/developer/core-client.md)), and `i3cm-text`, the `md` → `mdplain` cutter, the verdict on a rendition (characters per page, replacement characters, empty) and HTML → Markdown, within limits for untrusted HTML. Apart from the core repository, drones depend on no other repository.

## Drone against the core

```sh
i3cm-drone --core https://i3cm.example --token-file ~/.config/i3cm/drone.token \
           --filter @dms:needsMdDocling --filter @dms:needsMdDoclingAfter --filter @dms:needsMdDoclingBacklog \
           --worker docling --runner runner:8700,runner:8701 --out /var/lib/i3cm-drone
```

The filters are an ordered list: each request for work starts at the first and goes on to the next only while the earlier ones give nothing to work on, one lock per request from a later one; errors, a streak of `failed` or a filter that offers only records the drone passes over pause a later filter (and those after it), never the first. The drone locks the render record, reads the document it names, checks the download against the document's `sha256` and sends `contentHash` with every render; no body carries `mdplain`. Images go to docling as they are; the page picture docling exports for an image input is not uploaded. A stage dms refuses (`dms.bad_stage`) ends the drone with exit code 2. Details: [docs/developer/drone-modes.md](docs/developer/drone-modes.md#core-mode).

The drone takes objects of the filter by lock (each with its own lock, kept alive at half its time), downloads the content, runs the worker and hands the result to `dms:render` with `I3cm-Lock` and `I3cm-Lock-Release: true`. Images are uploaded first and referenced as `images/<name>/<name>`; the render names each by its pickup ticket. When the result is refused or goes without text, the tickets of the images are forgotten with a log line (cause and size, never the ticket) and expire in the core. After a network error or `idempotency.in_progress` the render may still run or have committed, so nothing is said about them. The job mode does the same with the tickets of a refused done operation; `idempotency.conflict` and `ticket.invalid` on a done operation leave the job for a new attempt instead of reporting it failed (the second `ticket.invalid` in a row on a job is reported as `retry` with `drone.ticket_invalid`). When a worker or runner fails on infrastructure, the lock is freed at once and nothing is written, so the attempt does not count. The same holds for the core's own trouble (5xx, 408, 429, `server.busy`; after a core start a tenant that is still syncing answers 503 `tenant.syncing`): each request makes up to three attempts, waiting before a new one for `Retry-After` when the core sends a longer one than its own pause (at most 60 s), and then the drone leaves the object for later without counting an attempt. Refusals that hold for every object stop the drone with exit code 3: the token (401, `auth.*`; a revoked or expired token first waits for a new token file and ends with exit code 4 when none comes, see [docs/operator/tokens.md](docs/operator/tokens.md)), the module (`module.inactive`, `module.unknown_operation`), a core the module cannot work with (`mail.kernel_too_old`), and any refusal of the filter itself. A refusal of rights on one object (403, `rights.denied`) leaves that object; refusals on 20 distinct objects without a success in between stop the drone as well. A stop may take up to a minute while the drone waits for events. At start-up (`GET /v1/drones/me`, the worker package) the drone waits out such trouble, trying again every 10 s until `--max-minutes` (counted from the start of the process, start-up included) has passed; without it, as long as it takes; any other error stops it at once, with exit code 2 (a refused token included). A refusal ends the drone at start only where it needs the answer: `GET /v1/drones/me` when `--filter` or `--worker` (in job mode also `--input-op` or `--done-op`) is missing, and the package fetch for `worker:NAME`. Otherwise the drone still reads `GET /v1/drones/me` once (for the mode and the skip list's fingerprint) and goes on if it is refused; a refused token then shows on the first lock request and gives exit code 3. One drone per tool family (`needsMdTextLayer`, the three docling filters, …): the ladder comes from the filters of dms, not from the drone. Each drone runs under its own drone account: a tenant administrator creates it with `POST /v1/drones {"name": "ocr-1", "profiles": [...], "ttl": 90}` and stores the token, shown once, in a file of mode 600 for `--token-file`. With nothing to do the drone long-polls the filter's events (`GET /v1/filters/{ns:name}/events?after=<seq>&wait=<s>`); an expired cursor (`events.gone`) starts again at the end. The type of the work file follows the core's media type; without a usable one (`application/octet-stream`, an unknown name) the first bytes decide (PDF, PNG, JPEG, GIF, TIFF, WebP), so a PDF named `x.bin` still reaches its rung; `ocrmypdf` answers anything else with `skipped`. The verdict has a relative floor besides the fixed thresholds: an `ok` result with fewer words per page than 0.333 × the median (of this drone's last 200 `ok` results once there are 30, or `--median-wpp N`) becomes `poor`, so the next rung gets the document; `--relative-floor F` sets the share, 0 switches it off. Only `textlayer` and `ocrmypdf` against the core use it, the rungs that have a successor. A `poor` result carries its text where dms keeps it (`textlayer`, `convert`, `text`, and docling on a record without text; on docling's pass after an earlier stage only `ok` carries text): weak text is better for search than none. An older dms that does not take it (`dms.render_payload_without_ok`, `dms.poor_not_final`) gets the result again without text. An object the drone reported `failed` is left alone for 10 minutes: when the filter offers it again, its lock is freed and the drone takes the objects behind it. A frozen document gets its texts and images like any other; the unpacker and the TNEF executor leave frozen objects alone. `idempotency.conflict` on the render is never taken as done: a newer version of the object means it was rendered meanwhile, the same version gets the same body once under a second key with the drone's lock. Objects the drone cannot work on for a while (frozen, texts refused for lack of `derive`, `ticket.invalid` twice, a render key that stays taken) go on a skip list in `<out>/work/skip-<filter>-<hash>.json` (per filter and worker), read at start; delete the file to empty it. A filter that offers 50 listed objects and nothing else, three rounds in a row, ends the drone with exit code 5: fix the setup (for example `_frozen` in the module's filter) before restarting it. `--metrics fields` sends `pages`, `chars`, `tables` as fields; the default `note` puts them into the note.

## Importers

Both importers keep a state file and a lock file next to it (the state file's extension replaced by `.lock`, held with `flock`: one importer per state file; the operating system drops the lock when the process ends, so a lock file left behind does not block). Every write carries an idempotency key derived from business facts, and the pickup tickets of an item stay in the state file until an answer settles them, so a retry after a break sends the same body under the same key and never imports twice (`docs/operator/importers.md`, `docs/decisions/0015-idempotency-with-pickup-tickets.md`). They stop with exit code 1 on `401`/`403` and after five equal failures in a row; network and server trouble end the round with nothing booked.

```sh
i3cm-scan --dir /srv/scans --channel <scanner channel id> --server https://i3cm.example \
          --token-file ~/.config/i3cm/drone.token --state scan.json [--receipt /srv/scans-done] [--watch 60]

i3cm-imap --secrets secrets.json --folders all \
          --server https://i3cm.example --token-file ~/.config/i3cm/drone.token \
          --target-mailbox <mail:Mailbox id> --state imap.json
```

Secrets files (importer and SMTP drone) map a credential reference to a password, plainly or bound to hosts: `{"ref": {"password": "…", "hosts": ["imap.example.org"]}}`. Server and reference come from the core, so whoever may edit a mailbox could point it at a host of their own: a bound password is sent only to its hosts (exact names, no wildcards), an unbound one draws a warning wherever the core names the host (once per reference and host). The warning does not stop the login: only a binding does, and `I3CM_BOUND_SECRETS_ONLY=1` (any value but empty or `0`) refuses unbound passwords there altogether (recommended for new deployments). A binding is by host (punycode for international names), not by port; a mailbox whose SMTP access falls back to `credentialRef` needs its SMTP host in `hosts` too. With `--target-mailbox` the connection comes from that `mail:Mailbox` in the core: `server` (`host` or `host:port`, IMAPS on 993 by default), `account` and `credentialRef`; only the password stays local, looked up by `credentialRef` in `secrets.json` and never printed. A mailbox reached another way (`access` other than `imap-password`, or a `connection`) is refused. The state file and the keys of imported messages follow the mailbox's id, so a rename in the core changes nothing. Without a target mailbox in the core (`--room`, or a dry run without `--server` and `--token-file`), or to keep a state file written under another name, `--mailboxes mailboxes.json --mailbox <name>` names it instead: `{name, server, port, account, secretRef}`. With `--target-mailbox` every original goes as an upload, alone, whatever its size, with its `Message-ID` as `messageId`; mail cuts one above 16 MiB with the cutting drone (`cut: "pending"`), and a mail that does not take it yet (`mail.too_large`) leaves it `deferred` for a day while the run goes on. Messages are fetched in groups of at most 64 MiB; one above 512 MiB is kept as `deferred`. With `--room` (mail 0.2) the original goes as base64 up to 25 MiB.

## Runner protocol

Port A (HTTP, default `:8700`) takes one task at a time:

| Call | Body | Answer |
|---|---|---|
| `GET /health` | | `ok`, `version`, `busy`, `current`, `tasks_done`, `uptime_s` |
| `POST /run` | `{"cmd", "args", "cwd", "env", "timeout_s", "max_output", "list_files"}` | `exit_code`, `signal`, `timed_out`, `duration_ms`, `stdout`, `stderr` (head and tail, bounded), byte counts, `files` below `cwd`, `error`. `409` while busy. |
| `POST /place` | `{"id", "path"}` | moves an upload to `path` (parents created); an id is used once |
| `GET /file?path=` | | the file's bytes |
| `GET /list?path=` | | files below a directory |
| `POST /remove` | `{"path"}` | deletes a file or tree |

Each task runs as a fresh process in its own process group. When the deadline passes, the whole group gets `SIGTERM`, then `SIGKILL` after 3 s. After the leader exits, anything left in the group is killed as well. The runner reaps orphans, so it can run as PID 1.

Port B (raw TCP, default `:8701`) takes one file per connection. Send the bytes, half-close, read one line `<id> <size> <sha256>`:

```sh
nc -q 5 runner 8701 < document.pdf      # or: nc -N ...
```

Unplaced uploads expire after one hour.

**There is no authentication at all.** Put the tool container in its own network with the drone that drives it and publish no port to the outside.

Configuration: `--http ADDR`, `--raw ADDR`, `--spool DIR` or `I3CM_RUNNER_HTTP`, `I3CM_RUNNER_RAW`, `I3CM_RUNNER_SPOOL`.

## Build

```sh
cargo test --workspace
cargo build --release -p i3cm-runner --target x86_64-unknown-linux-musl
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld \
  cargo build --release -p i3cm-runner --target aarch64-unknown-linux-musl
```

## Image

`ghcr.io/i3cm-org/i3cm-drone` holds `/i3cm/i3cm-drone` (the entrypoint), `/i3cm/i3cm-runner`, `/i3cm/i3cm-egress` and, from 0.7.7, the importers `/i3cm/i3cm-scan` and `/i3cm/i3cm-imap` (`i3cm-imap` needs a CA bundle mounted and named by `SSL_CERT_FILE`), all static, for amd64 and arm64, with no shell and user 10001; `/target` and `/data` (the drone's own volume, mode 0700) are empty directories of that user, so a new volume mounted there can be written by the runner and the drone. `.github/workflows/image.yml` builds it on a version tag from `deploy/Containerfile` and signs it by digest with cosign; check with `cosign verify --key deploy/cosign.pub --insecure-ignore-tlog=true ghcr.io/i3cm-org/i3cm-drone@sha256:…` (the signature is not in a public transparency log, so the flag is deliberate). Take the key from a trusted copy (SHA-256 of the file `deploy/cosign.pub`: `8838b4e2f29b68a294bb1a9dd23726758dac33780a323ddd84c1cdd96cf757ef`), and verify the exact digest you run: a tag can be moved, the signature covers the digest only. Signatures are made with cosign v2 and lie under the tag `sha256-<digest>.sig`. The runner reaches a tool container through a read-only volume, filled once from the image:

```sh
docker run --rm --network none --entrypoint /i3cm/i3cm-runner \
  -v i3cm-runner:/target ghcr.io/i3cm-org/i3cm-drone:TAG install /target
```

`i3cm-runner install DIR` writes `DIR/i3cm-runner` (mode 0555) under a temporary name and renames it, so the file appears complete or not at all. The owner of `/target` carries over only to a volume that is new and empty when first mounted there; a volume created elsewhere first belongs to root and the install fails. The drone ends at once on SIGTERM: it is built to be killed at any point. `deploy/drones.json` describes each kind of drone for a starter (see *Manifest*).

### Manifest

`deploy/drones.json` lists the drone kinds for a container starter (`format: 2`, provisional until the starter's schema is fixed), one entry per kind: the drone image, its tools by image name and version, size, data volume, secrets, stop grace and the profiles the drone account needs. It names no digest; a starter takes it from its signed list. Tested tool images:

| Tool | Image | Version | Digest |
|---|---|---|---|
| ocrmypdf | `docker.io/jbarlow83/ocrmypdf` | v17.14.2 | `sha256:33dd0f1eebad5d54dad042f30bd700ca3e4bb48e8ff7386126b82b7031dc18ed` |
| docling | `ghcr.io/docling-project/docling-serve-cpu` | v1.40.0 | `sha256:b41479e52136ae0d0d9aeb1fa68fcb49f022393b3b6472a080c3d7359c7052b6` |
| soffice | `docker.io/collabora/code` | 26.04.6.2.1 | `sha256:a2f5d4e88addd46033d8440f7a13b82f7e6fe444bf8c6b5a3eadc789f0b5342b` |

- The drone's settings do not belong in the manifest. `filters` and `worker` come from `base:DroneConfig`, the job settings (mode, operations, done status, attempts) from its free settings (`config.settings`), the rest from flags (see `docs/developer/drone-modes.md`).
- Every kind needs its data volume: the drone keeps its work directory there (downloads, results, journal).
- `smtp`: its hosts are data (`mail:Mailbox.smtpServer`), so the manifest asks only for a frame (`egressDynamic`, port 465); the hosts are granted per deployment. A starter that routes TLS by name passes only implicit TLS, although the drone also knows STARTTLS (587).
- `secrets` names what the deployment must provide; the starter writes each as a file (`/run/secrets/secret.<name>`, readable by the drone's user 10001 and by no group or others): for `smtp` the secrets file described under *Importers*, passed as `--secrets /run/secrets/secret.smtp-credentials`. The keys of signed worker packages are not a secret and not declared: the starter adds them to every drone (`/run/secrets/trusted-keys`, root's or the drone's, not writable by group or others).
- On SIGTERM the drone releases its locks and ends within 5 s, so a `stopGrace` from 5 s on is only an upper bound.

### Egress

```sh
i3cm-egress egress --allow smtp.example.org:465 --allow imap.example.org:993 [--listen 0.0.0.0]
i3cm-egress relay --listen 0.0.0.0:8480 --to core:8480
```

- `egress` (also `out`) listens on each port of the allow list (only 443, 465 and 993, at most 30 entries, full host names) and reads the server name (SNI) from the TLS ClientHello. The connection goes on only if name and port are on the list, and only to public addresses of that name; TLS is not opened. Without a server name, with several, with an encrypted ClientHello (ECH), for an IP literal, or for a name that resolves only to private, loopback or link-local addresses, it is refused. The list is fixed at start: a new list means a new container, so drones retry when the way out is briefly gone.
- `relay` passes TCP from its address to the one target, resolved anew for each connection; nothing else.
- Each connection writes one JSON line to stdout: `time`, `mode`, `sni`, `port`, `decision` (`allowed` or `refused`), `reason`, `bytesOut` (towards the target), `bytesIn`, `ms`. Never any content.
- At most 256 connections at once; 10 s for the whole ClientHello and for connecting, and a connection ends when neither direction has moved for 600 s (as long as the core client waits for an answer).
- Filtering by server name trusts the name the client sends: any name served from an allowed name's addresses (domain fronting) passes too. Ports below 1024 need the right to bind them (`CAP_NET_BIND_SERVICE`, or `net.ipv4.ip_unprivileged_port_start`).

## Deployment

**Isolation per task.** Run the runner as root inside its container (no `--user`). It then gives every task a fresh UID (40000–59999, `I3CM_RUNNER_UID_BASE` moves the range) and the task's working directory below `/work` with mode 700; the command runs under that UID with `no_new_privs`, and the spool is root's with mode 700. A tool that reads files it was not given (TeX `\input`, office macros, crafted documents) sees neither other tasks nor what they uploaded (tested with TeX Live, collabora/code, docling and OCRmyPDF); files everybody may read, such as `/etc/passwd`, stay readable. Mount `/work` as `tmpfs` with `mode=711`, and start images that set a `USER` of their own (docling, collabora/code, OCRmyPDF) with `--user 0:0`. Files the drone places are root's (directories 700, files 600) until their task gets them. Without root (or with `I3CM_RUNNER_ISOLATE=0`) tasks share one user, and the runner warns at start; then use one runner per drone and tenant.

See `deploy/compose.example.yml` for the tool side: the official images unchanged, the runner bind-mounted read-only from `./bin` and set as entrypoint, a scratch `tmpfs`, an internal network, no published ports. It defines no drone service: add one per tool family to the same network (see `docs/operator/README.md`).

## Drone

```sh
i3cm-drone --queue queue.jsonl --out out/ --worker ocrmypdf \
  --runner runner1:8700,runner1:8701 --runner runner2:8700,runner2:8701 --max-minutes 240
```

The queue holds one JSON object per line: `{"key", "path", "tags"}`. The drone writes `out/md/<key>.md`, `out/mdplain/<key>.md`, `out/records.jsonl` (one record per attempt: outcome, tool, version, source, verdict, duration, error) and `out/stats.json`. It resumes where it stopped. Transport or runner failures never count as an attempt.

Outcomes: `ok`, `poor` (text produced, verdict below threshold: the next rung of the ladder should try), `empty`, `skipped` (e.g. encrypted), `failed`.

Workers:

- `ocrmypdf`: `ocrmypdf --skip-text --sidecar ... --output-type none`; pages that already carry text are taken from the text layer via `pdf2txt.py` (pdfminer, shipped in the same image).
- `docling`: the docling command line (`--to md --image-export-mode referenced`), never the docling-serve queue. Images stay references, never embedded.

## Containers

TNEF and archives are untrusted input. The drone never parses them itself: it starts itself again as `i3cm-drone --extract` with limits on CPU time (60 s for TNEF, 600 s for archives; the soft limit, so the child gets SIGXCPU), address space (2 GiB), file size (the entry limit), open files and new processes, and with an emptied environment that holds only `I3CM_DRONE_PID`; it ends with the drone. The child writes each entry to a numbered file and prints a JSON report, then, on a line of its own, an HTML body converted to Markdown (should the conversion fail, the report stands). The drone uses the report only after checking it (files named `e-NNNNNN`, plain files inside the output directory, each once; plain media types; bounded names, notes and body). A child that runs out of CPU time or file size ends the container as `skipped` with `archive.limit` or `tnef.limit`; one that dies otherwise is `failed`; the drone goes on either way. Sizes in a container's directory are not believed: entries, headers and bytes are counted as they are read, a zip bomb ends at the limit, an entry declared too large is listed but not read. Bytes of skipped and broken entries count as well, and tar headers are read within a bound. Names in the table of contents are escaped, so they never become links, images or HTML. Encrypted entries are listed only (all of them encrypted: `skipped`, `archive.encrypted`); an encrypted 7z (content or header) is not unpacked at all (`skipped`, `archive.encrypted`), the 7z reader has no decryption. In a solid 7z block an entry not taken out is still decoded to reach the entries behind it, and those bytes count against the limits too. Tickets no operation took (a refusal, duplicates) are forgotten with a log line and expire in the core.

## Limits

- The rungs of the text ladder are native workers in the frame; other workers are WebAssembly components (`workers/`), and job mode runs only components.
- Verdict thresholds (100 visible characters per page, 1 % replacement characters, 20 characters in total) are starting values.
