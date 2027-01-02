# Configuration

Every flag, environment variable, default and exit code of the programs in this repository, taken
from the code. All programs take flags as separate words (`--flag value`); an unknown flag is an
error.

## i3cm-drone

```
i3cm-drone --core URL --token-file F --out DIR [--filter @ns:name] [--worker W] [--runner A,B]...
i3cm-drone --queue Q.jsonl --out DIR [--worker W] [--runner A,B]...
i3cm-drone --core URL --token-file F --out DIR --mode job|unpack ...
i3cm-drone --help
i3cm-drone --version
```

`--out` is always required, and one of `--queue` and `--core`. What the flags leave open comes
from `base:DroneConfig`: `filters` and `worker`, and the job settings (`mode`, operations, done
status, attempts) from the account's free settings (see
[../developer/drone-modes.md](../developer/drone-modes.md#configuration-from-the-core)). `--core` and `--packages` need
`--token-file`. `i3cm-drone --help` prints the usage from the source; `i3cm-drone --version` (the first argument)
prints `i3cm-drone` and its version and ends with exit code 0, without any request.

### Common flags

| Flag | Default | Meaning |
|---|---|---|
| `--core URL` | — | the core; selects the core mode (or `--mode`) |
| `--queue FILE` | — | a JSONL queue of local files; selects the files mode |
| `--out DIR` | required | work directory and results; `<out>/work` holds downloads, `<out>/journal` the SMTP journal; one directory per drone, never shared by two running drones |
| `--token-file FILE` | — | the drone's token; mode 600 or 400 (group and others no access) |
| `--filter @ns:name` | `filters` in `base:DroneConfig` (read only when a flag is missing): the core mode takes the whole list, the job and unpack modes the first; `@dms:needsUnpack` in unpack mode (`@dms:unpack` with `--unpack-contract part`) | repeatable: the named filters to lock from, in their order of priority (core mode; each at most once); the job and unpack modes take the first |
| `--worker W` | `worker` in `base:DroneConfig` (read only when a flag is missing); `ocrmypdf` in the files mode; `unpack` in unpack mode | `ocrmypdf`, `textlayer`, `docling`, `convert`, `text`, `smtp`, `tnef`, `mail-cut`, `mail-recheck`, `op`, `wasm:PKG.tar.gz`, `worker:NAME` |
| `--runner HOST:PORT,HOST:PORT` | — (repeatable) | port A and port B of one runner; one thread per runner. Required for workers that run tools |
| `--max-minutes N` | unlimited | run time from the start of the process, start-up included; `N ≥ 0` |
| `--lock-ttl SECONDS` | 600 | lock time, refreshed at half; clamped to 10–3600 in the core mode |
| `--objects ID,ID` | — | core mode: work on these objects only (locked by id), then end; `--filter` is then only shown |
| `--mode job\|unpack` | core or files | any other value silently means core (or files) mode; see [../developer/drone-modes.md](../developer/drone-modes.md) |
| `--events-filter @ns:name` | `--filter` | job and unpack mode: the filter whose events wake the drone |
| `--work-on-frozen` | off (or `workOnFrozen` in the drone's settings) | images, archive parts and TNEF parts go to frozen objects as to any other; only for a module that makes objects of their own for them |
| `--config-minutes N` | 5 (or `configMinutes`) | with `--core`: the drone's entry (`base:DroneConfig`) is read again every N minutes, 0 to 1440; 0 reads it again only after a lock by filter that found nothing (at most once a minute), to notice a pause. While it says `paused` the drone takes no new work; see [../developer/drone-modes.md](../developer/drone-modes.md#configuration-from-the-core) |

### Workers of the ladder

| Flag | Default | Meaning |
|---|---|---|
| `--langs L` | `deu+eng` | OCR languages for `ocrmypdf` (`-l`) |
| `--jobs N` | 2 | `ocrmypdf --jobs`, docling `--num-threads`; a value that is no number gives 2 |
| `--docling-lang L` | `de,en` | docling `--ocr-lang` |
| `--docling-args "A B …"` | — | further docling options after the frame's own, split at whitespace |
| `--soffice PATH` | `/opt/collaboraoffice/program/soffice.bin` | LibreOffice for `convert` (the binary itself: the official image has no shell for the wrapper script) |
| `--metrics note\|fields` | `note` | `pages`, `chars`, `tables` in the note of `dms:render`, or as fields |
| `--relative-floor F` | 0.333 | `0 ≤ F < 1`, `0` switches it off; only `textlayer` and `ocrmypdf` against the core |
| `--median-wpp N` | from the last 200 `ok` results, once there are 30 | fixed median of words per page, `N > 0` |

Tool deadlines: 120 s plus 20 s per MB of input, at most 30 minutes. `text` skips files above
32 MiB.

### Worker components

| Flag | Default | Meaning |
|---|---|---|
| `--trusted HEXKEY` | — (repeatable) | an ed25519 public key in hex for worker packages |
| `--trusted-file PATH\|none` | `/run/secrets/trusted-keys` if it exists | one hex key per line, `#` comments; owned by the drone's user or root, not writable by group or others; `none`: no file |
| `--allow-unsigned` | off | development: accept a package without signature |
| `--input NAME` | first of `inputs` in `worker.json`, else `content` | the input name the document goes in under |
| `--packages URL` | — | files mode: the core to fetch `worker:NAME` packages from, without working on its objects |

### Job mode

| Flag | Default | Meaning |
|---|---|---|
| `--input-op ns:op` | required | the module's input operation |
| `--done-op ns:op` | required (job); `dms:finishUnpack` (unpack) | the done operation |
| `--fail-op ns:op` | the done operation | the fail operation (not called with `--fail-with kernel`, except by `op` as a clean-up) |
| `--fail-with module\|kernel` | `module` (or `failWith`) | where a failed attempt goes: the module's fail operation, or the kernel's `POST /v1/objects/{id}/fail` (kernel 0.13.0 or later, checked at start with `GET /v1/version`: an older kernel ends the drone with exit code 3), which counts the attempts. `mail-cut` needs `--fail-op` for its restarts there (exit code 2 without); `mail-recheck` calls no fail operation then |
| `--fail-type ns:Type` | — (or `failType`); required with `--fail-with kernel` | the processing type the kernel counts the attempts of: the processing type of the drone's filter (`tpl:Rendering`); a type without `@retries` ends the drone with exit code 3 |
| `--done-status WORD` | `done` | status of success in the done operation |
| `--attempts-attr A` | — | the job's attribute that counts its reports; ignored with a warning with `--fail-with kernel` |
| `--max-attempts N` | 0 (no limit) | with `--attempts-attr`: a `retry` that would reach N is `failed`; ignored with a warning with `--fail-with kernel` |
| `--retry-ids ID,ID` | — | module refusals reported as `retry` |
| `--failed-ids ID,ID` | — (or `failedIds`) | with `--fail-with kernel` only: module refusals that end the work, reported to the kernel with `final: true` (mail: `mail.no_content`); `--retry-ids` wins |
| `--closed-id ID` | — (repeatable; or `closedIds` in the drone's settings) | module refusals that say the job is closed already: no report, the lock freed, the job done; with one set, `object.not_found` naming the job itself at the input operation too; the job then rests for 10 minutes. The setting is read only when the drone reads its entry (not when flags give filter, worker, operations and mode) |
| `--echo-sha256` | off | send the first input's `sha256` back with the done operation |

### Operations executor (`--mode job --worker op`)

| Flag | Default | Meaning |
|---|---|---|
| `--step-op ns:op` | none (or `stepOp` in the drone's settings) | the module's step operation, called with `{"id"}` under the drone's lock, once per portion; the lock goes back between portions and the object is locked again |
| `--fail-op ns:op` | none, required (optional with `--fail-with kernel`) | the module's fail operation; with `--fail-with kernel` the clean-up before the kernel's `fail` (`{id, tx?, kind, error}`) |
| `--failed-ids ID,ID` | none (or `failedIds`) | refusals of the step operation reported as `failed`; all others go as `retry`. With `--fail-with kernel` a refusal with `params.final: true` is `failed` as well |

No `--input-op` or `--done-op`. `--filter` is the polled lock condition (`@ns:readyToX`),
`--events-filter` the condition that wakes the drone (`@ns:needsX`); `--retry-ids` and
`--closed-id` work as for every job. The account needs the module's profile with `write` on the
part type only; see [../developer/drone-modes.md](../developer/drone-modes.md#executor-op).

### Cutting executor (`--mode job --worker mail-cut`)

| Flag | Default | Meaning |
|---|---|---|
| `--max-mail-size MiB` | 512 (or `maxMailSize` in the drone's settings) | the largest original the drone reads; a larger one is reported `failed` with `cut.too_large`, and an operator with a drone of more memory opens it again in mail. The reading child may take three times the original plus 256 MiB of memory, and the work directory up to five times the original |

The account needs the profile `mail:cutter` of the mail module, with no room assigned; see
[../developer/drone-modes.md](../developer/drone-modes.md#executor-mail-cut). On mail's order
contract (kind `mail-cut-order`): `--fail-with kernel --fail-type mail:CutRecord --fail-op
mail:failCut`, without `--attempts-attr` and `--max-attempts`; the kernel counts. Run one revision of
the cutting drone per tenant at a time: two revisions would make mail start each other's mails
again.

### Re-checking executor (`--mode job --worker mail-recheck`)

`--max-mail-size MiB` as for the cutting executor. The account is the cutting drone's (profile
`mail:cutter`); see [../developer/drone-modes.md](../developer/drone-modes.md#executor-mail-recheck).
The re-checking drone reads only and keeps nothing but the original while it reads it. On mail's
order contract: `--fail-with kernel --fail-type mail:RecheckOrder` for `@mail:readyToRecheck`
(kind `mail-recheck-order`) and `--fail-type mail:Recheck` for `@mail:needsRecheckStock` (kind
`mail-recheck-stock`), no `--fail-op`; see
[../developer/drone-modes.md](../developer/drone-modes.md#mails-order-contract).

### SMTP executor (`--mode job --worker smtp`)

| Flag | Default | Meaning |
|---|---|---|
| `--secrets FILE` | required | credential reference → password; mode 600 or stricter |
| `--smtp-rate N` | 30 | mails per minute for a mailbox without `sendRate` |
| `--smtp-rate-max N` | 600 | highest `sendRate` a mailbox may set, mails per minute; `N > 0` |
| `--smtp-connections N` | 4 | SMTP connections at once; `N ≥ 1` |
| `--smtp-held N` | 500 | send jobs locked at once; `N ≥ 1` |
| `--smtp-plain-hosts H,H` | — | hosts allowed with `smtpSecurity: none` (plain SMTP) |
| `--smtp-ca FILE` | — | a further root certificate (PEM) to trust (SMTP, and IMAP for the copy in the sent folder) |
| `--send-contract mail\|order` | `mail` (or `sendContract`) | the module's send contract: `mail` the input op and a done op with a status (mail before 0.16), `order` the order contract (mail 0.16 and later: `sendJob`, `beginAttempt`, `recordAttempt`, the kernel's `fail` after a retry); `order` needs `--fail-with kernel --fail-type mail:SendOrder`, else the drone ends with exit code 2 |
| `--begin-op ns:op` | `beginAttempt` of the input op's module (or `beginOp`) | the order contract's operation before the SMTP dialogue |

A mailbox's own rate is applied between 1 per minute and `--smtp-rate-max`. With the order
contract, `--done-op` is `mail:recordAttempt`, and a sent mail the job asks for goes into the
mailbox's IMAP sent folder as well (its `server`, `account` and `credentialRef`, the password from
the same secrets file; port 143 STARTTLS, every other port implicit TLS). A fault of a mailbox's
setup (`setup.config`, `setup.secret`, `setup.connect`, `setup.login`) pauses that mailbox's lane for 10 minutes,
doubled up to 2 hours, with a WARNING line naming the reason and the next try; nothing is
reported for its mails (no connection or a refused login only takes the begun attempt back, as `not_sent`). See
[../developer/drone-modes.md](../developer/drone-modes.md#the-order-contract---send-contract-order).

### Unpack mode

| Flag | Default | Meaning |
|---|---|---|
| `--parts-op ns:op` | `dms:addParts` | the operation that takes a group of parts |
| `--batch N` | 50 | parts per call, 1 to 50 |
| `--unpack-contract part\|record` | setting `unpackContract`, else `part` | `part`: dms 0.7.0-alpha.1 or later (the work type `dms:UnpackPending` at the archive, default filter `@dms:unpack`, failures to the kernel, kernel 0.13.0 or later); `record`: dms 0.5 and 0.6 (unpacking records, default filter `@dms:needsUnpack`; gets no work from dms 0.7.0 on; still selectable, to be removed). Up to i3cm-drone 0.8 the default was `record` |
| `--unpack-disk-gib N` | setting `unpackDiskGiB`, else 50 | `part` only: bytes in the work directory per package (the archive and what it unpacks to), 1 to 65536 |
| `--unpack-files N` | setting `unpackFiles`, else 100000 | `part` only: files per package, 1 to 10000000 |
| `--unpack-memory-mib N` | setting `unpackMemoryMiB`, else 4096 | `part` only: address space of the reading child (the virtual memory it may map, not what it uses), 256 to 1048576 |
| `--unpack-cpu-minutes N` | setting `unpackCpuMinutes`, else 60 | `part` only: CPU time of the reading child, 1 to 10080 |
| `--unpack-max-entry-gib N` | setting `unpackMaxEntryGiB`, else 8 | `part` only: one file at most, 1 to 16 (the account's staging space in the core is 8 GiB) |
| `--unpack-group-mib N` | setting `unpackGroupMiB`, else 2048 | `part` only: bytes uploaded per group of parts at most, 1 to 8192 (a larger file goes alone) |
| `--unpack-transaction off\|on\|auto` | setting `unpackTransaction`, else `off` | `part` only: each archive in one explicit transaction of the kernel (kernel 0.13.0-alpha.2, feature `module-transactions`): nothing of an attempt becomes valid before its end, a failed attempt is rolled back. `on` with a kernel without the feature ends the drone with exit code 3; `auto` takes it when the kernel lists the feature and dms is 0.7.0-alpha.9 or later, decided once at start (a version of dms not read then: no transactions until the drone is restarted). A transaction the kernel discards for `module.timeout` of `dms:addParts` (slow hosts, some thousand parts) or `object.referenced` at its end (kernel 0.13.0-beta.3: an old part in a folder; only with dms 0.7.0-alpha.25 or later, else a failure as before) is rolled back, and the same attempt goes on without a transaction (logged; noted per archive and content, so later attempts skip the transaction: after `module.timeout` for 24 hours, after `object.referenced` as long as the content); not when the rollback's outcome is unknown. See [drone-modes.md](../developer/drone-modes.md#in-one-transaction) |
| `--unpack-tx-minutes N` | setting `unpackTxMinutes`, else 60 | the deadline asked for a transaction, 1 to 1440; a tenant whose limit is lower (by default 1 hour) gets its limit. The answer of the transaction's end is waited for until that deadline plus 30 s (at least 300 s): the end of thousands of parts takes minutes on a slow host. No data flows meanwhile, so a proxy between drone and kernel must keep such a request open as long (its read timeout). That wait is not cut by `--max-minutes`, so a run can last up to the deadline longer. A stop or restart during the end drops the connection: the kernel leaves the transaction `ending` until its deadline, and the archive rests up to that long |
| `--unpack-max-parts N` | setting `unpackMaxParts`, else 1000 with dms older than 0.7.0-alpha.11 (or not known), else 10,000 (dms's contract, section 9.4 of dms 0.7.0-alpha.14: at most 10,000 parts per archive, with and without a transaction; 25,000 files ran into `module.timeout` in `dms:checkArchives` on a filled tenant; with a transaction, an archive of more than 10,000 files, possible only with a limit set higher, is unpacked without one) | `part` only: files per archive at most; more is a final `archive.too_large` before anything is stored. Older dms times out in `finishUnpack` from about 1,500 parts; after the dms update, retry such archives (`dms:retry`, or `retry` in the kernel's failure list). The version of dms is read at start (asked again while not answered) and every 10 minutes; while it is not read, an archive over the default rests instead of failing. Set above 10,000 against dms 0.7.0-alpha.11 or later the start line warns that this is beyond dms's contract and works only on small tenants; past dms's hard limit (10,000 from dms 0.7.0-alpha.14 on, 25,000 for alpha.11 to alpha.13) a `module.timeout` of the last finish is final, and above 25,000 the start line warns of that too |

With `--unpack-contract part` a package over one of these limits fails as a whole ("too large
for this unpacker", a final failure in the kernel's failure list); nothing of it is stored. Raise
the limit and resolve the failure with `retry` in the failure list to unpack it. Give the drone a
data volume larger than the disk limit. The settings are read only when the drone takes its
configuration from the core (no `--mode` flag, see [Common flags](#common-flags)); with `--mode
unpack` on the command line give the contract and the limits as flags too. Upgrade dms to 0.7.0
first, pause the unpacker (`paused`) while `dms:upgradeStock` runs, then switch the contract.

With a transaction the tenant's limits of transactions apply as well: the deadline (at most 1
hour by default) and the objects written per transaction (100,000 by default). An archive past
the deadline fails without `final` (`unpack.timeout`); one with more objects fails at once with a
final `archive.too_large`, and so does one with more than `unpackMaxParts` files (by default
1000 with dms before 0.7.0-alpha.11, else 10,000), before anything is stored. An archive with
more than 10,000 files (dms's limit for one transaction, contract 9.4; only with `unpackMaxParts`
set higher) is unpacked without a transaction; the start line names that limit. Such an archive is in the kernel's failure list: raise the tenant's limit (columns of
`tenant` in the kernel's database; the kernel offers no API for them yet) or unpack it with
`--unpack-transaction off`, and retry it there. Download and reading do not count against the
deadline: they run before the transaction is opened. Open transactions an unpacker leaves after
a crash, or whose outcome it could not learn, are noted in `<out>/work/tx-open/`; the next start
rolls them back. Paths dms keeps with other bytes, and archives whose transaction fell back to
the path without one, are noted per archive in `<out>/work/tx-kept/`.
Keep both directories on the drone's data volume. Run at most one drone that unpacks in
transactions per drone account: a lost answer of a transaction's begin is matched among the
account's open transactions by time.

**Upgrade order for dms 0.7.0-alpha.11: the drone first.** From that version `finishUnpack`
of a large archive answers `{more: true, next}`; a drone that does not know it takes the first
answer as done, releases the lock, and the archive comes back again and again without a failure
the kernel counts. Update the unpacking drones to this version (which knows `more` and `next`,
and works with older dms as before), then update dms. The same holds for dms 0.7.0-alpha.14,
whose contract takes at most 10,000 parts per archive: the drone first (its default is 10,000
already), then dms.

### E-invoice mode

| Flag | Default | Meaning |
|---|---|---|
| `--mode einvoice` | setting `mode` | reads e-invoices of `@dms:einvoice` (dms 0.7.0-alpha.15 or later, kernel 0.13.0 or later); against an older dms the drone does not start (exit code 3) |
| `--einvoice-data-type ns:Type` | setting `einvoiceDataType`, else none | the type the invoice data is attached to the document as, before `dms:finishEInvoice` (replacing a part of an earlier reading; taken off when new content holds no invoice). It is written for `procurement:EInvoiceData` (attributes named `einvoice…`), which will be the value to set once the procurement module offers that type; until then leave it empty. The drone's account needs `create` and `delete` on the type (procurement's profile `procurement:einvoiceWriter`, assigned at the same rooms as the e-invoice reading profile). None: nothing is written (note `einvoice.data_not_stored`) |

The bounds of a reading are fixed: content 64 MiB, XML 16 MiB, 256 MiB inflated from a PDF, 30
seconds; the reading runs in a child process with 2 GiB of address space. Give the container
memory for the drone and one such child. See [drone-modes.md](../developer/drone-modes.md#e-invoice-mode).

### Environment

| Variable | Meaning |
|---|---|
| `I3CM_BOUND_SECRETS_ONLY` | any value but empty or `0`: refuse passwords not bound to hosts where the core names the host (SMTP executor, and the IMAP importer when it reads the mailbox from the core, without a `--mailboxes` file); see [importers.md](importers.md#secrets-files) |
| `I3CM_DRONE_PID` | internal: set by the drone for its extract child |
| `I3CM_TOKEN_TICK` | seconds between two reads of the token file (default 60, at least 1; above 600 a warning, as a provisional token expires after 10 minutes); also for the importers; see [tokens.md](tokens.md) |
| `I3CM_TOKEN_WAIT` | seconds to wait for a new token file once no token is accepted, before exit code 4 (default 120, 0 for no wait; the drone cuts it to a quarter of `--lock-ttl`); also for the importers. A value that is no whole number is ignored with a log line |
| `I3CM_DRONE_TEST_ABORT_AFTER_SMTP` | test hook: aborts the process right after an SMTP server accepted a mail; never set it in production |

### Exit codes

| Code | Meaning |
|---|---|
| 0 | normal end (queue done, `--objects` done, `--max-minutes` passed) |
| 2 | bad arguments; a token file, key file, worker package or work directory not usable; a start-up request refused or still failing at the deadline; a filter named twice; in the core mode a stage dms refuses (`dms.bad_stage`) |
| 3 | stopped on a refusal that holds for every object (token, module, filter), with `--fail-with kernel` on a kernel before 0.13.0 (kernel too old, checked at start) or a `--fail-type` that is no processing type, on rights refused for 20 distinct objects (`mail.not_a_mailbox` and `mail.no_sender` on send jobs included: give the drone's account `read` on the mailboxes), on `ticket.invalid` on 20 objects in a row, or because results could not be written |
| 4 | no token is accepted any more: neither the current one, nor the previous one, nor a new one from the token file within `I3CM_TOKEN_WAIT`; write a new token file before restarting (see [tokens.md](tokens.md)) |
| 5 | the filter offers only objects on the skip list (`<out>/work/skip-<filter>-<hash>.json`): 50 locks, all listed, three rounds in a row. Do not restart without a fix; see [../developer/drone-modes.md](../developer/drone-modes.md#skip-list) |
| 128 + signal | ended by SIGTERM (143) or SIGINT (130), after releasing the locks it held (at most 5 s; a second signal ends it at once) |

## i3cm-runner

```
i3cm-runner [--http ADDR] [--raw ADDR] [--spool DIR]
i3cm-runner install DIR
i3cm-runner --version | --help
```

| Flag | Variable | Default | Meaning |
|---|---|---|---|
| `--http ADDR` | `I3CM_RUNNER_HTTP` | `0.0.0.0:8700` | port A |
| `--raw ADDR` | `I3CM_RUNNER_RAW` | `0.0.0.0:8701` | port B |
| `--spool DIR` | `I3CM_RUNNER_SPOOL` | `/tmp/i3cm-runner/spool` | uploads until placed; mode 700 with isolation |
| — | `I3CM_RUNNER_ISOLATE` | on when root | `0` switches isolation per task off |
| — | `I3CM_RUNNER_UID_BASE` | 40000 | first task UID; 20,000 follow before the range wraps |
| — | `I3CM_RUNNER_WORK` | `/work` | work root: a task's `cwd` below it gets the task's UID and mode 700 |

A flag wins over its variable.

| Code | Meaning |
|---|---|
| 0 | `--version`, `--help`, a successful `install`, or ended by SIGTERM or SIGINT |
| 1 | spool or a port not usable; `install` failed |
| 2 | bad arguments |

## i3cm-egress

```
i3cm-egress egress --allow NAME:PORT [--allow NAME:PORT]... [--listen ADDR]
i3cm-egress relay --listen ADDR:PORT --to NAME:PORT
i3cm-egress --version
```

| Flag | Mode | Default | Meaning |
|---|---|---|---|
| `--allow NAME:PORT` | `egress` (alias `out`) | required, 1 to 30 | a full host name (at least two labels, no wildcard, no IP literal) and port 443, 465 or 993 |
| `--listen ADDR` | `egress` | `0.0.0.0` | address without port; the program listens on every port of the allow list |
| `--listen ADDR:PORT` | `relay` | required | where the relay listens |
| `--to NAME:PORT` | `relay` | required | the one target; an inner name (a container) is fine |

| Code | Meaning |
|---|---|
| 0 | `--version` (it serves until stopped) |
| 1 | bad arguments (also `--help`, which prints the usage) |
| 2 | cannot listen, or a listener ended |
| 128 + signal | ended by SIGTERM or SIGINT |

Details: [egress.md](egress.md).

## i3cm-scan

```
i3cm-scan --version
i3cm-scan --dir D --channel ID --server URL --token-file F --state S
          [--receipt DIR] [--watch SECONDS] [--settle SECONDS] [--max N]
          [--max-uploads 3] [--baseline-before DATE] [--no-names] [--dry-run]
```

`--version` (the first argument) prints `i3cm-scan` and its version and ends with exit code
0; every other run starts with that line on stderr.

| Flag | Default | Meaning |
|---|---|---|
| `--dir D` | required | the scan folder, walked recursively; symlinks not followed |
| `--channel ID` | required | the dms channel of the scanner (a scan source of dms before 0.7.0-alpha.3 has the same id), part of every key; sent as `channel`, or as `source` to dms before 0.7.0-alpha.3 (a version not read, or none named: `channel`, read again before each import); a refusal of the name sent goes once more with the other name under the same key |
| `--source ID` | — | the former name of `--channel`, still taken (a line on stderr); given with `--channel`, both must name the same channel |
| `--state S` | required | the state file; its lock file replaces the extension by `.lock` (`scan.json` → `scan.lock`) |
| `--server URL`, `--token-file F` | required unless `--dry-run` | the core and the drone's token |
| `--receipt DIR` | — | move imported files there (same file system as `--dir`, outside it) |
| `--readonly` | on | the default: never change the folder (clears an earlier `--receipt`) |
| `--watch SECONDS` | — (one round) | repeat rounds with this pause, at least 5 |
| `--settle SECONDS` | 30 | a file changed more recently waits for a later round |
| `--max N` | unlimited | files handled per round |
| `--max-uploads N` | 3 | new uploads of one file in 24 hours, at least 1 |
| `--baseline-before DATE` | — | only for a new state file: its baseline pass (first round, resumed by later runs until every old file was read) books files older than DATE (`YYYY-MM-DD` at 00:00 UTC, or RFC 3339) as `baseline` without upload; kept in the state file, later runs give the same value or none (another value: exit code 2); see [importers.md](importers.md#i3cm-scan) |
| `--no-names` | off | the importer's own stderr lines name a file by a token, `f:` and the first 12 hex digits of the SHA-256 of its path relative to `--dir`, instead of the path (for logs without file names); in texts from dms or the system the path and file name are replaced too; the state file keeps the paths |
| `--dry-run` | off | read and classify, write nothing to the core or the state; a missing `--receipt` folder is not created |

| Code | Meaning |
|---|---|
| 0 | `--version`; the run ended normally (also after network trouble, which ends a round, and in a pause of the channel) |
| 1 | stopped on a refusal that holds for every file (token, rights), or after five equal failures in a row |
| 2 | bad arguments, a folder, token file or state not usable, the state file belonging to another source, a `--baseline-before` other than the one the state file was started with |
| 4 | no token is accepted any more (after waiting for a new token file); the state is saved |
| 75 | another run holds the state file's lock: nothing done, try later (as `EX_TEMPFAIL`) |

## i3cm-imap

```
i3cm-imap --version
i3cm-imap --secrets FILE --state FILE --server URL --token-file FILE
          (--target-mailbox ID | --room ID | --mailboxes FILE --mailbox NAME)
          [--folder F]... | [--folders all [--include-trash] [--skip-junk]]
          [--max N] [--batch 20] [--max-bytes BYTES] [--max-uploads 3]
          [--dry-run] [--new-only]
```

`--version` (the first argument) prints `i3cm-imap` and its version and ends with exit code
0; every other run starts with that line on stderr.

| Flag | Default | Meaning |
|---|---|---|
| `--secrets FILE` | required | credential reference → password; mode 600 or stricter |
| `--state FILE` | required | the state file (a lock file next to it) |
| `--server URL`, `--token-file F` | required unless `--dry-run` | the core and the drone's token |
| `--target-mailbox ID` | — | import into this `mail:Mailbox` (mail's delivery contract; the drone account needs `mail:fetcher` without a room, see [importers.md](importers.md#target-mailbox)); also the source of the IMAP connection. When the mailbox's switch `fetch` is `false` (mail 0.24), the run ends at once without an IMAP login, exit code 0, a dry run too; a missing switch or `true` means fetch. The switch is read from the core also with a `--mailboxes` file |
| `--room ID` | — | import into a room (older mail contract: base64 up to 25 MiB) |
| `--mailboxes FILE`, `--mailbox NAME` | — | a local connection definition, needed without `--target-mailbox` in the core |
| `--folder F` | `INBOX` (repeatable) | folders to import |
| `--folders all` | off | every selectable folder, INBOX first; trash left out, junk and drafts taken |
| `--include-trash` | off | with `--folders all`: trash and the folders below it too |
| `--skip-junk` | off | with `--folders all`: junk and the folders below it left out; a folder named with `--folder` is fetched all the same |
| `--max N` | unlimited | messages handled per run |
| `--batch N` | 20 | messages per IMAP fetch (and at most 64 MiB) |
| `--max-bytes BYTES` | unlimited | stop the run once this many message bytes were handled |
| `--max-uploads N` | 3 | new uploads of one message in 24 hours, at least 1 |
| `--dry-run` | off | log in to the IMAP account and read the messages (read-only, as always), import nothing and keep the state file unchanged |
| `--new-only` | off | leave what a folder held at the first such run, take only later messages |

| Code | Meaning |
|---|---|
| 0 | `--version`; the run ended normally (also after network trouble, which ends the run, in a pause of the target, and when the mailbox's `fetch` is `false`) |
| 1 | stopped on a refusal that holds for every message (token, rights), after five equal failures in a row, or at `--max-bytes` |
| 2 | bad arguments; secrets, mailbox definition, connection, login or state not usable; the state file belonging to another mailbox or target |
| 4 | no token is accepted any more (after waiting for a new token file); the state is saved |
| 75 | another run holds the state file's lock: nothing done, try later (as `EX_TEMPFAIL`) |

Details on both importers: [importers.md](importers.md).
