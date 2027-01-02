# Drone modes and their contracts

`i3cm-drone` is one binary with several modes. This page states, per mode, what the drone sends
to a module and what it expects back. Flags and defaults are listed in
[../operator/configuration.md](../operator/configuration.md#i3cm-drone). The client calls used
here are described in [core-client.md](core-client.md).

| Mode | Selected by | Contract with |
|---|---|---|
| [core](#core-mode) | `--core` (default mode with a core) | dms: a renderer filter and `dms:render` |
| [files](#files-mode) | `--queue` | none: local files in, files out |
| [job](#job-mode) | `--mode job` | any module: input, done and fail operation |
| [unpack](#unpack-mode) | `--mode unpack` | dms: `@dms:unpack` (the work type `dms:UnpackPending`), `dms:addParts`, `dms:finishUnpack`; the kernel's `fail` |
| [einvoice](#e-invoice-mode) | `--mode einvoice` | dms 0.7.0-alpha.15: `@dms:einvoice`, `dms:finishEInvoice`; optionally the module that keeps invoice data |
| [extract child](#extract-child) | `--extract` | the parent drone only |

The dms side of the core and unpack modes follows the drone contract of dms
([`docs/drones/contract.md`](https://github.com/i3cm-org/i3cm-dms/blob/v0.8.0-alpha.7/docs/drones/contract.md)),
checked against tag `v0.8.0-alpha.7`; dms 0.5 and 0.6 are still served where this page says so
(the unpacking contract `record`, to be removed).

## Configuration from the core

With `--core`, the drone reads its own entry (`GET /v1/drones/me`, the attached
`base:DroneConfig`) when something is missing: `--filter` or `--worker`, or, in job mode,
`--input-op` or `--done-op`; then a refusal ends it. Otherwise it still reads the entry once at
start (in the core, unpack and job modes), and goes on with its flags if the core refuses: the
entry gives the mode when `--mode` is missing, and the account's `profiles` for the fingerprint of
the [skip list](#skip-list). After a failed read nothing is compared: the list keeps its entries
and its stored fingerprint, so a short outage of the core at start does not drop the entries for
frozen objects. When it reads the entry, it fills only what its flags left open:

* `config.filters`: the core mode takes the whole list in its order; the job and unpack modes take
  the first (with a note when there are more); `@` is added.
* `config.worker`: `docling`, `text`, `textlayer` and `convert` (and `ocrmypdf`, which current dms
  refuses on its ladder) are the built-in
  workers (outside the job mode); any other name is fetched as `worker:<name>`.

* `mode`, `inputOp`, `doneOp`, `failOp`, `stepOp`, `doneStatus`, `eventsFilter`, `attemptsAttr`,
  `maxAttempts`, `echoSha256`, `retryIds`, `failedIds`, `closedIds`, `workOnFrozen`, `failWith`,
  `failType`, `sendContract`, `beginOp` and `configMinutes`: from `config.settings` (the account's free settings,
  the text `base:settings`, which the kernel delivers there as an object), else from the top of
  `config`. A flag always wins. With `mode` `unpack` and no worker or filter in the entry, the
  drone takes `unpack` and `@dms:needsUnpack`.

`--mode` takes `job` and `unpack`; any other value, or none, means the core mode (or the files
mode with `--queue`), without a warning.

**Read again while running.** With `--core` the drone reads its entry again every
`--config-minutes` (`configMinutes`, default 5; 0 only for the case below), and at once, at most
once a minute, when a lock by filter finds nothing: the kernel answers a drone whose entry says
`paused: true` with an empty lock (reading, events and locks on named ids go on). While the entry
says `paused`, the core, job and unpack modes take no new work: the drone logs "paused" once
(also when it starts paused), locks nothing by filter and waits for no events, reads the entry
again every minute, and logs "resumed" when the pause is lifted. Locks it holds stay until it releases them. What changes take
effect while running:

| Change | Effect |
|---|---|
| `paused` | at once, as above |
| `retryIds`, `closedIds` (job mode) | at the next job, unless a flag gave them, and only when the drone applied its entry at start (a drone started from flags alone keeps them); a key taken out of the entry goes back to the value at start. The `smtp` lanes keep the values of the start |
| `failedIds` (job mode with `failWith: kernel`) | as `retryIds`, for the job frame (worker, `tnef`, `mail-cut`, `mail-recheck`); the operations executor and the `smtp` lanes keep the value of the start, and without `failWith: kernel` it is not used; there a change is logged as below |
| anything else (`filters`, `worker`, `mode`, operations, …) | logged once ("takes effect at the next start"); the drone goes on as started |

A read that fails keeps what was read before; a refusal is logged once. `--objects` runs read
nothing again.

## Core mode

The drone works on the render records of dms filters with one worker that stands for one rung of
the ladder (`textlayer`, `docling`, `convert`, `text`; `ocrmypdf` is still built in, but dms 0.5
has no OCR stage and refuses it). It refuses to start with a worker of another name, one that reads
an input other than `content`, or a filter named twice.

**An ordered list of filters.** `--filter` may be given more than once (or the configuration names
a list): the order is the priority. Each request for work starts at the first filter. Only while
the earlier filters give nothing to work on (no lock, or only locks on records that rest or are on
the skip list) does the same request go on to the next filter, and it takes one lock per request
from there, so the runners return to the first filter as soon as it has work again. An error at a
filter is not empty: the request ends there and the drone tries again after a pause, from the first
filter. A line goes to the log when the drone first works on a later filter and when it is back
(at most one per minute). The docling drone runs with `@dms:needsMdDocling`,
`@dms:needsMdDoclingAfter`, `@dms:needsMdDoclingBacklog`; the other rungs have one filter each.

Later filters protect the earlier ones:

* 20 errors in a row at a later filter pause it, and every filter after it, for 10 minutes;
* 10 results `failed` in a row from a later filter (no other end in between; infrastructure does
  not count) pause it and every filter after it for 60 minutes, with one line naming the filter and
  the last note; the first filter never pauses, its streak gives one line an hour;
* a later filter that offers only resting or listed records (50 locks, three windows in a row)
  pauses for 60 minutes and counts as empty meanwhile; a pause after a pause for 24 hours gives one
  line. At the first filter this ends the drone with exit code 5 when the records are listed (the
  same rule as before); resting records never do.

**Taking work.** Each runner (`--runner`, repeatable) is one thread; a worker that needs no runner
gets one thread. The drone asks for locks with `POST /v1/locks {"filter", "limit": 1, "mode":
"write", "ttl"}`, so that every record has a lock of its own. `--lock-ttl` (default 600 s, clamped
to 10–3600 s) is refreshed at half its time while the work runs. With nothing to lock in any
filter, the drone waits for events for at most 55 s and then asks all filters again (the pause
fetch, which also catches what an event stream missed); an expired cursor (`events.gone`) starts
again at the end, after the filters are asked. Which events it waits on follows the version of dms
(read at start and every 10 minutes, `GET /v1/modules`; at start it is asked up to four times, so
an unanswered read delays the start by up to about 35 s and leaves the drone as for an older dms
until a later read succeeds):

* **dms 0.7.0-alpha.20 and later** (kernel 0.13.0-beta.2): dms's rendering work lists reach the
  document's mark of new content, so the kernel carries no events for them (`400
  filter.not_bindable`). The drone follows the event list of each dms filter, `<list>Events`
  (`dms:needsMdDoclingEvents` for `@dms:needsMdDocling`, and so on; `--events-filter`, when set,
  instead of them), the events of each filter of another module, and `dms:contentPendingEvents`,
  each from its own cursor, asked in turn for at most 5 s each within the 55 s (one list left: one
  long wait). The account reads the event lists of `dms:RenderRecord` and `dms:Document`; the
  profile `dms:renderer` grants both. Any event of `dms:contentPendingEvents` (`enter` or `leave`) and an
  `enter` of its own lists wake it; a `leave` of its own lists alone does not. Woken, it locks by
  its filters as always, never by the id of the event. The first answers without a cursor are
  followed by a round on the filters (no gap). A list that answers `400 filter.not_bindable`, and a
  derived list or `dms:contentPendingEvents` that answers `404 filter.unknown` (dms without event
  lists), is dropped with one line; with none left the drone asks its filters in pauses. It never
  stops for them; a change of the dms version asks the dropped lists again. `404 filter.unknown`
  on `--events-filter` or on another module's filter counts towards the stop below, as in the job
  mode.
* **older dms, a version not read, or no dms filter:** as in 0.7.0, the first filter's events
  (`--events-filter` is ignored); dms 0.6.0-alpha.5 up to 0.7.0-alpha.20 answers
  `filter.not_bindable` for them, logged once, and the drone asks its filters in pauses.

The start line ends with `; dms <version>; events <lists>` (or `no events (pauses)`). The
kernel's `404
filter.unknown` (the filter not visible to the account) 3 times in a row on one filter, its lock
and its events counted together, with no non-empty grant and no answered wait between (an empty
grant leaves the count as it is), stops the drone (exit code 3, "check
the account's profile"; the same in the unpackers and the job mode). A 404 with another id or
none (a proxy during a redeploy) and `route.not_found` stay infrastructure; any other refused
wait is logged once per error id and asked again after a pause. `--objects ID,…` works on the
named records only (locked by id, the skip list not used) and then ends. Records on the
[skip list](#skip-list) and records that rest are passed over: their locks are freed at the end of
the round. Each lock gives one log line with the record's id and the filter.

**Preparing the input.** The lock is on the record (`dms:RenderRecord`); the drone reads it, takes
`documentId` from the part's attributes, `hasMd` (an earlier stage already gave text) and the
record's `_version`, then reads the document's `content` (`sha256`, `mediaType`, `size`,
`filename`) and `frozen`, and downloads the content into `<out>/work/<id>.<ext>`. The extension
comes from the media type, else from the file name; without a usable one the first bytes decide
for PDF, PNG, JPEG, GIF, TIFF and WebP. The download is checked against `content.sha256`: a
mismatch leaves the record (lock freed, no render); three in a row list it for 4 hours. A document
that is gone, not readable, or has no valid `sha256` (64 hex characters) lists the record for 24
hours with a line; a record that is gone is freed; a refusal of rights counts towards the stop
after 20. The download answering `404 object.not_found` whose `params.id` names the document or
the record (kernel 0.13.0-alpha.4 answers so for an object the account cannot see at all, as for
an unknown one; one it sees without the content right answers `rights.denied`, counted as
above) is gone, as below for `render`: the lock is freed, nothing is run or reported, the record
rests 10 minutes; without the id, or naming another object, it stays a refusal. Gone answers
(this one, the record's or the document's read answering so, and `render`'s) count towards a
safeguard for an account that sees nothing: 20 different records in a row with no success between
stop the drone. The reads keep their rest (a document listed for 24 hours, a record freed). A record without `documentId` from a dms filter means a dms older than 0.5.0 or a
missing read right: the lock is freed and the drone stops (exit code 3); from a filter of another
module the record is listed for 24 hours. A content above 2 GiB is not downloaded; dms gets
`skipped`.

**Images to docling.** An image (TIFF, JPEG, PNG, WebP, BMP, GIF) goes to docling as it is, with
`--from image` and its original bytes; its pages are counted (the pages of a TIFF, else one; left
out when the TIFF cannot be read). docling exports the page itself as a picture: an image whose
aspect ratio lies within 2 % of the original's (of any of its pages) and that has at least 90 % of
its size is that repeat; it is not uploaded and its construct is removed from `md`. When the
original's size cannot be read, no image goes along.

**Writing the result.** `POST /v1/modules/dms/ops/render` with `I3cm-Lock` and
`I3cm-Lock-Release: true`:

| Field | When | Value |
|---|---|---|
| `id` | always | the document |
| `stage` | always | `text` (textlayer, text), `docling`, `convert` (`ocr` for ocrmypdf) |
| `outcome` | always | `ok`, `poor`, `empty`, `skipped`, `failed` |
| `contentHash` | always | `sha256:<hex>` of the content the result belongs to |
| `tool`, `toolVersion` | always | for example `docling` and its `--version` line |
| `pages`, `chars`, `tables` | docling always, else `--metrics fields` | the verdict's figures; `pages` left out when unknown |
| `note` | when not empty | at most 500 characters; with `--metrics note` (default) it starts with `pages=…; chars=…; tables=…` (not for docling) |
| `md` | `ok`; `poor` where it carries text (below) | the text; links and images to `data:`, `javascript:`, `vbscript:` removed |
| `images` | with `md` on `ok`, when the tool extracted images (never with `poor`) | `[{ticket, mediaType, name}]`; PNG, JPEG, GIF, WebP only |

No body carries `mdplain`: dms cuts it from `md` itself. Images are uploaded first, each as a
pickup ticket with its media type and name, at most 50 per rendition, named `img-001.<ext>` in the
order `md` first refers to them, and every reference becomes `images/<name>/<name>`. Images beyond
the 50th are not uploaded, and their image constructs (`![alt](…)`) are removed from `md`; so is
every other image `md` names that does not go along, so the text never links a missing file.
Remote images (`http:`, `https:`) stay as they are. Frozen documents get their images like any
other (`--work-on-frozen` has no effect in this mode); an answer with `imagesOmitted` gives a log
line. The render's idempotency key is built from document, content SHA-256, stage, the record's
version when it was taken, tool and tool version: a repeat of the same attempt replays, a new
attempt gets a new key.

**What `poor` carries.** `poor` carries `md` where its stage gives text dms keeps: `text`,
`convert`, and `docling` on a record without text. On the pass after an earlier stage (`docling`
with `hasMd`) only `ok` carries `md` and `images`; `poor`, `empty`, `skipped` go without, and the
earlier text stays. If an older dms refuses a `poor` with text (`dms.poor_not_final`,
`dms.render_payload_without_ok`, `dms.bad_params`, `dms.bad_param`), the drone sends the same
result again without text and images, under a new key.

**Answers of the render.**

* `done` in the answer (for example `document_gone`, `md_present`): settled; the lock is freed for
  safety, the image tickets are forgotten with the line `done <mark>`; it counts as a success,
  nothing rests or is listed. `409 dms.md_present` is taken the same way.
* `404 object.not_found` whose `params.id` names the document or the rendering record (dms
  0.7.0-alpha.10 gives one answer for an unknown id and a document the caller cannot read; the
  renderer's profile reads every document, so it is gone): settled, the lock is freed, nothing
  is reported; the record rests for 10 minutes. Naming another object, or none, it stays a
  refusal. After 20 different records gone in a row with no success between (one gone again
  and again counts once), the drone stops ("every
  item answers gone: check the account's profile"): on an account without the profile every
  document answers so. A gone answer is no success: the count of refusals of rights goes on.
* `dms.content_changed`, `version.changed`, and `done: "content_changed"` (dms 0.6.0-alpha.5: the
  record was taken by the mark of new content for a tool family that does not handle the document
  now): the lock is freed, nothing is reported, nothing rests, no success; three in a row list the
  record for 4 hours.
* `dms.bad_binding`, `dms.too_many_images`: the record is listed for 24 hours, with a line naming
  record, document and the image of the answer.
* `lock.held`: the record rests 10 minutes, nothing is reported.
* `dms.bad_stage`: dms does not know the worker's stage; the lock is freed and the drone ends with
  exit code 2, a setup error.
* `object.frozen` (frozen between read and render): once more without `images` under a new key.
* `idempotency.conflict`: the drone reads the record again; a newer version means it was rendered
  meanwhile (lock freed, nothing reported); the same version gets the same body once under a
  second key, the first one extended by the drone's lock id; a conflict there too lists the record.
* `ticket.invalid`: ends as infrastructure; twice in a row on a record lists it.
* rights refused (`rights.denied`): names `derive` and `write` on the document and lists the
  record; 20 such refusals of distinct records without a success stop the drone (exit code 3).
* any other refusal (for example `lock.expired`, `dms.stage_mismatch`): the lock is freed, the
  record rests 10 minutes with a line; three such refusals in a row list it for a day. The same
  holds for a record that could not be prepared and for the `skipped` of a content too large; a
  record without `_version` rests.
* infrastructure (5xx, unreachable): the record rests 10 minutes, the tickets are forgotten with a
  line. An upload refused for the account's limits (`ticket.too_many`, `upload.staging_full`)
  rests the record and takes no new work for 60 seconds. A record given up after three failures of
  the runner rests as well; when the drone stops, every lock it still holds is freed.

**Afterwards.** A record reported `failed` rests for 10 minutes: if a filter offers it again, its
lock is freed at the end of the round so the drone takes the records behind it. The kernel cannot
take a ticket back: the tickets of images the render surely did not take are forgotten, with one
log line each naming the cause and the size (`core: ticket forgotten: dms:render refused; 2048
bytes`), and expire. After a network error or `idempotency.in_progress` nothing is said about them.

**Relative floor.** For `textlayer` (and `ocrmypdf`) an `ok` result with fewer words per page than
`--relative-floor` (default 0.333) × the median becomes `poor`. The median is `--median-wpp`, or
that of this drone's last 200 `ok` results once there are 30. `--relative-floor 0` switches it off.

## Files mode

`--queue FILE` names a JSONL file, one object per line:

```json
{"key": "<stable key, e.g. sha256>", "path": "/data/in/scan-001.pdf", "tags": {"year": 2021}}
```

The drone writes into `--out`:

| File | Content |
|---|---|
| `md/<key>.md`, `mdplain/<key>.md` | the texts of each attempt that produced them |
| `records.jsonl` | one record per attempt: `key`, `path`, `tags`, `worker`, `runner`, …, and `rendition` (`outcome`, `tool`, `tool_version`, `source`, `note`, `verdict`, `images`, `tool_ms`) |
| `stats.json` | counts per outcome, infrastructure errors, pages, bytes, documents and pages per hour, runners down; rewritten after every attempt |

It resumes where it stopped: keys the output already has are skipped. A worker component from the
core can be used here with `--worker worker:NAME --packages URL --token-file F`, without working on
the core's objects.

## Job mode

The job mode serves any module that offers three operations and a named filter of jobs. The
frame knows no module: filter, worker and operations come from flags (see
[Configuration from the core](#configuration-from-the-core)). It runs one job at a time (the `smtp`
executor runs lanes, see below).

**Unfinished work, not a queue.** A module that takes something in attaches a part type to the
object for each step that is still open, with a named condition on it. The drone finds the work
through that condition (`--events-filter` wakes it, `--filter` is locked from), works under the
object's lock, delivers through the module's operations, and the module detaches the part type or
sets a failure state with a counter. Steps run one after another (the next step's condition needs
the result of the one before, or the step before attaches the next part type) or side by side
(several part types, each with its own condition and lock): each step is a drone line of its own;
the frame needs nothing more for it.

**The drone writes to the object only through the module's operations.** Its account needs
`write` on the part type alone, so that it can lock; it never writes attributes, parts or content
of the object itself. What the module stores, it stores in its own operation.

**Executors.** The frame finds, locks, reads the input operation and reports through the done or
fail operation; what turns an input into the body of the done operation is an executor, a plug-in
behind the trait `job::Executor` (`crates/drone/src/job.rs`):

| Method | Use |
|---|---|
| `name` | the worker name an input must name |
| `unnamed_ok` | an input may leave the name out (`smtp`) |
| `needs_unfrozen` | frozen objects are left alone (`tnef`) |
| `result` | the body of the done operation from the input (`id`, `status` and `sha256` given) |
| `run_own` | an executor with reports of its own runs the whole locked job (`mail-cut`: one report per group; `mail-recheck`: one report; `op`: one call per portion) |
| `forget` | the job ended for good; state kept for it may go (`smtp`) |

Built in: a worker component, `smtp`, `tnef`, `mail-cut`, `mail-recheck` and `op`. A new kind of work for a module is a
new executor; finding, locking, keys, retries and the skip list stay the frame's.

| Flag | Meaning |
|---|---|
| `--filter` | the named filter jobs are locked from |
| `--events-filter` | the filter whose events wake the drone (default `--filter`); a filter with `now()` gives no events, so a module may lock from one and announce through another |
| `--input-op`, `--done-op` | `ns:op` of the module (required) |
| `--fail-op` | `ns:op` for failures (default: the done operation) |
| `--done-status` | the word for success in the done operation (default `done`) |
| `--attempts-attr A`, `--max-attempts N` | a `retry` that would reach N reports (read from the job's attribute A) is reported as `failed` |
| `--retry-ids ID,…` | module refusals reported as `retry` instead of `failed` |
| `--closed-id ID` | (repeatable) module refusals that say the job is closed already; see below |
| `--echo-sha256` | send the first input's `sha256` back with the done operation |
| `--fail-with module\|kernel` | where a failed attempt goes: the module's fail operation (default), or the kernel's `fail` (see [Failures to the kernel](#failures-to-the-kernel)) |
| `--fail-type ns:Type` | with `--fail-with kernel`: the processing type the kernel counts (required) |

### The three operations

Every call carries the job's lock in `I3cm-Lock`; the done and fail operation release it. Each
step has an idempotency key from the job, its lock and the step.

| Operation | Request | Answer |
|---|---|---|
| input | `{"id": "<job>"}` | `{"worker": "<name>", "task": <JSON or string>, "inputs": [{"name", "object", "text"?, "sha256"?}]}` |
| done | `{"id", "status": "<done-status>", "ticket"?, "mediaType"?, "filename"?, "texts"?, "metrics"?, "toolVersion", "note"?, "warnings"?, "sha256"?}` | any 2xx |
| fail | `{"id", "status": "failed" \| "retry", "errorId", "description", "error", "hint"?}` | any 2xx |

* `worker` must be the worker this drone runs (`drone.worker_mismatch` otherwise); a send job may
  leave it out.
* Each input names an `object`. Without `text` the drone downloads the object's content (media type
  from the object); with `text` it downloads that text (as `text/markdown`). With `sha256`, the
  downloaded bytes must still have it (`drone.input_changed` otherwise). All inputs together at most
  64 MiB (`drone.inputs_too_large`).
* `error` repeats `errorId: description` in one line, for modules that keep one field. The
  description is cut at 2000 characters.

### Outcomes of a job

| Outcome | When | What the drone does |
|---|---|---|
| done | the done operation succeeded, or the fail operation answered 409 with the module's own id (closed before, after a lost answer) | next job |
| closed already | the input or the done operation answered with an id in `--closed-id`; with one set, also `object.not_found` from the input operation whose `params.id` (or `params.object`) is the job itself (the module deleted the job after a success); a bare `object.not_found` stays a failure | no fail operation, lock released, one log line with the job and the id; counts as done; the job rests for 10 minutes (in memory), so a filter that still offers it is not taken at once |
| failed | the worker, the executor or a module refusal (4xx) of the input or done operation failed the job | fail operation with `status: "failed"` |
| retry | `send.transient`, an id in `--retry-ids`, a TNEF extraction that crashed, `ticket.invalid` on the done operation for the second time in a row (`drone.ticket_invalid`; the job is also listed) | fail operation with `status: "retry"`; the job stays in the filter; 10 s pause |
| gone | reading an input's content or text answered `404 object.not_found` naming that input, the first time for the job (in memory; a restart forgets it); the cut's and the re-check's original so, every time | lock released, nothing reported, one line; the job rests 10 minutes; a job's input answering so again on a later offer fails the job as before (`object.not_found`). No success and no failure. A safeguard for an account that sees nothing: 20 different items gone in a row with no done, failed or retry between stop the drone ("every item answers gone: check the account's profile"); an input counts by its own id (jobs sharing one deleted input count once), the cut's and the re-check's by the job |
| left alone | TNEF: the job's object is frozen (read before the input, or `object.frozen` on the done operation) | lock released, no extraction, no upload, no operation; the object is listed |
| infrastructure | network, 5xx, 408, 429, busy answers, and the passing refusals `lock.held`, `order.retry`, `version.changed`, `tenant.busy`, `idempotency.in_progress`, `idempotency.conflict`, `ticket.invalid`; a rights refusal on this job, `mail.not_a_mailbox` and `mail.no_sender` included (the job also rests, 30 minutes growing to 8 hours) | lock released, nothing written; 10 s pause (60 s for the account's upload limits) |
| protected room | `room.protected`: writes into a protected room are refused while it is protected (`400` from kernel 0.13.0-beta.6, `403` from beta.7). Recognised by its id before any status: a `403` of it is never a refusal of rights, never counts towards a stop. Met on the done or fail operation, the kernel's `fail`, a step portion or the re-lock between portions, `dms:render` (also without text, and the `skipped` report of a document too large), the unpacker's parts, finish and transaction begin, the e-invoice reader's finish and data writes, the mail cutter's and re-check's reports, `sendJob`'s begin and record | nothing written, reported or counted; lock released; the object rests 5 minutes, doubled each time in a row up to an hour (in memory), then it is offered again; a report that goes through ends the streak. The same report goes again from the SMTP drone (its journal: a mail that went out is reported, never sent again; a refused begin counts no attempt), the mail cutter (its kept report and uploads: the mail is read again, nothing uploaded again) and the operations executor (the same portion under the same key; none again within the run); the importers likewise (see the operator's importers page). Component job drones, the renderer, the e-invoice reader and the unpackers do the work again: the tool or reader runs anew, the files it makes are uploaded to staging anew (the earlier tickets expire unused), nothing is stored twice. On a lock by filter: nothing taken, no stop, no count; the next lock of that filter (in the core: of that lane) waits 10 s, doubled each time in a row up to an hour, logged once per streak; any lock of it that goes through, an empty one too, ends the streak (an object the refusal names rests) |
| stop | a refusal for every job (token, module, `mail.kernel_too_old`, `upload.kernel_too_old`, `upload.bad_address`, any refusal of the filter itself), rights refused on 20 distinct jobs without a success between, or `ticket.invalid` on 20 jobs in a row | lock released, nothing written, exit code 3 |

The job mode (component, TNEF, mail-cut, mail-recheck and op executors) passes over listed jobs as the core mode does; the
SMTP lanes use it only for jobs resting after `mail.not_a_mailbox` or `mail.no_sender`. The drone's own error ids: `drone.ticket_invalid`, `drone.worker_mismatch`, `drone.bad_input` (an input without name or
object), `drone.input_changed`, `drone.inputs_too_large`, `drone.too_many_outputs` (more than one
blob), `drone.refused` (a refusal without id), `worker.failed` (verdict `failed`), and the worker
host's ids (see [workers.md](workers.md#limits-in-a-drone)).

Without `--closed-id` such answers are module refusals like any other and go to the fail
operation, so modules that do not use the setting see no change. `closedIds`, like `retryIds`,
comes from the drone's entry only when the drone reads it: with `--filter`, `--worker`,
`--input-op`, `--done-op` and `--mode` all given as flags it does not, and the flags must name the
ids as well. Reading an input's content or text answered with `404 object.not_found` whose
`params.id` names the input (kernel 0.13.0-alpha.4 answers so for an object the account cannot
see at all, as for an unknown one; without the content right it answers `rights.denied`) is the
outcome gone the first time for a job; on a later offer of the same job it fails as before
(`object.not_found`). Without the id, or naming another object, it stays the job's failure.

**Warnings.** When the done or the fail operation answers with `warnings` (for example mail's
`mail.cannot_freeze` on `addTnefParts` or `failTnef`), each is logged in one line with the job and
the operation (control characters replaced, at most 20 per answer, then one line with the number
left out). Nothing is repeated and the outcome stays: done, or the reported failure.

**Frozen inputs.** The skip list and `--work-on-frozen` look at the job's own object only, never
at its inputs: inputs are only read, and a frozen input is read like any other.

The tickets of a done operation that was refused are forgotten with a log line; after a network
error or `idempotency.in_progress` nothing is said about them. Parts a module did not take after a
successful done operation expire unused; the answer does not say which, so no line is written.

### Failures to the kernel

With `--fail-with kernel` (setting `failWith`, kernel 0.13.0 or later) a failed attempt is not
reported through the module's fail operation but to the kernel, which counts the attempts of the
processing type (`@retries(n)` on the type), sets the waiting time and attaches `<Type>Failure`
at the limit or on a final attempt; its lock by filter leaves such objects out by itself. The
drone keeps no counter: `--attempts-attr` and `--max-attempts` are ignored with a warning. The
default stays the module's fail operation, so modules that do not use the kernel's failures see
no change. `--fail-type` must be the processing type of the drone's filter (the type its lock
condition names, `tpl:Rendering` for `@tpl:toRender`).

At start the drone asks `GET /v1/version`: a kernel before 0.13.0 (its pre-releases count as
0.13.0) without `failures` among its `features` ends the drone with exit code 3 ("kernel too
old"). `mail-cut` and `mail-recheck` take it as well (mail's order contract, see
[below](#mails-order-contract)); `mail-cut` then still needs `--fail-op` for its restarts.

```json
POST /v1/objects/{id}/fail
{"type": "<--fail-type>", "message": "<error_id>: <description>", "final": false,
 "tool": "<worker name>", "toolVersion": "<its version>", "log": "<technical details>"}
```

* The drone first drops its own work (tickets of a refused done operation, a clean-up through
  `failX` in the `op` executor), then sends `fail` while it still holds the lock (the kernel takes
  the caller's own lock over; no `I3cm-Lock` header), then releases the lock.
* **Idempotency-Key, and once more only where it is honoured.** Every `fail` carries an
  `Idempotency-Key` built from the object, the lock and the processing type. The drone sends it
  again when it provably did not arrive: no connection (name resolution, connection refused), or
  the core answered `server.busy`, `tenant.busy` or `order.retry` (at most three such sends).
  After an unknown outcome (a time-out after sending, a broken connection, 5xx, a proxy's
  502/504, or `idempotency.in_progress` on the repeat: the same key still running) it sends it
  **once more with the same key** only when the kernel honours the key: kernel 0.13.0-alpha.2 and
  later, which announce it with the feature `failures` in `GET /v1/version`, or with
  `fail-idempotency` (the kernel's own feature for the key, from 0.13.0-alpha.5); a repeat under
  the same lock by filter is the same attempt there, `"counted": false`. That repeat comes on top
  of the three sends, so a `fail` goes out four times at most. On an older kernel (0.13.0-alpha.1 ignores the key, so a resend would
  count the attempt twice) and after the repeat, it releases the lock, logs it and lets the object
  rest for 10 minutes. The start line says when the kernel does not announce it.
* `message` is one line of at most 1000 characters, without content of the object: the error id
  and the drone's description (for a refusal of the input operation the module's `error.id` and
  `error.message`). For the `send.*` failures of `smtp` it is only the error id and the SMTP
  status code (`send.rejected: SMTP 550`, also from the SMTP client's own `transient error (451)`):
  the server's text may quote the mail and goes to the log; a refusal of the module keeps its
  description. `log`
  names the drone, the executor, a hint and, when the message does not carry it, the whole
  description (at most 15 KiB). Tickets are redacted in both. The unpacker (contract `part`)
  and the e-invoice reader send only a fixed code of dms's contract as `message` (such as
  `archive.damaged`, `unpack.interrupted`, `einvoice.timeout`), never a description: it goes to
  `log`. A refusal of dms that is no fixed code goes as `unpack.interrupted` (a file larger than
  the kernel takes as `archive.too_large`), its id in `log`.
* `tool` and `toolVersion` (each at most 200 characters): the worker component's name and version
  from its manifest; for `tnef` `i3cm-unpack` and its version; for `smtp` `smtp` and the drone's
  version; otherwise `i3cm-drone` and its version.
* `final`: for the drone's own failures (worker, executor) what it reported as `failed` before;
  for a refusal of the core or a module only `params.final: true` or an id in `--failed-ids`
  (setting `failedIds`, read only on this path). `--retry-ids` keeps an attempt open, and so does
  `drone.input_changed` (the next job names the current input).
* **A lost lock** (`lock.expired`, `lock.unknown`, `lock.not_in_lock` on an operation) is not
  reported: another drone may hold the object now. The lock is released, nothing is counted, and
  the object rests on the skip list (`lock_held`), so a lock lost every time does not repeat the
  whole work at once.

| Answer of `fail` | Outcome |
|---|---|
| 2xx, `failed: true` | failed (the kernel attached the failure) |
| 2xx, `failed: false` | retry: the kernel lets the object wait (`retryAfter`) |
| `failure.open`, `failure.not_attached` | left alone: nothing to report (a failure is open, the type is no longer attached); one log line, the object rests for 10 minutes |
| `failure.not_processing` | stop, exit code 3: `--fail-type` names no processing type (a setup error) |
| `failure.bad_message`, `failure.log_too_large` | sent once more, shortened (`<error_id>: the description was refused by the kernel`, a log of one line); only after this definite refusal |
| `lock.held` | infrastructure; the object rests and comes again |
| 404 `rights.denied`, 403 | infrastructure; counts towards the refusals of rights in a row |
| 401 | infrastructure, the object rests; the client's next call handles the token |
| a refusal that holds for every job (`module.*`, `auth.*` but 401) | stop, exit code 3 |
| any other refusal (any status, a 404 included) | infrastructure, the object rests for 10 minutes |
| an unknown outcome (see above) | once more with the same key on a kernel that lists `failures`; then (or at once on an older kernel) infrastructure, the object rests for 10 minutes; not sent again |

**tpl 0.5 renderers.** Three configurations, one per worker; `tpl:fail` no longer exists there,
so the kernel's path is required:

| Setting | `templates` | `templates-office` | `templates-latex` |
|---|---|---|---|
| `filters` (lock and events) | `tpl:toRender` | `tpl:toRenderOffice` | `tpl:toRenderLatex` |
| `worker` | `templates` | `templates-office` | `templates-latex` |
| `inputOp`, `doneOp` | `tpl:renderInput`, `tpl:store` | the same | the same |
| `failWith`, `failType` | `kernel`, `tpl:Rendering` | the same | the same |
| profile | `tpl:renderer` | the same | the same |

Final ids of `tpl:renderInput` carry `params.final: true` from tpl 0.5 on; any other refusal
(`tpl.not_converted`) is counted by the kernel (3 attempts, then `tpl:RenderingFailure`).

### Mail's order contract

From the version that ends its work rooms, mail keeps each piece of work as an order on the object
(a processing type with `@retries(3)`), and failed attempts go to the kernel; the module's fail
operations `failTnef`, `failArchivePdf`, `failRecheck` and its `retryArchive` are gone, `failCut`
takes only `restart`. The drone speaks it with `failWith: kernel` and the processing type in
`failType`; without them each executor keeps the earlier contract, so both run side by side for
one release. The manifest carries both ([../operator/manifest.md](../operator/manifest.md)); the
`-order` and `-stock` kinds are the new contract.

| Kind | Lock filter | Events | Input / done | `failType` | Profile |
|---|---|---|---|---|---|
| `tnef-order` | `mail:readyToTnef` | `mail:needsTnef` | `mail:tnefJob` / `mail:addTnefParts` | `mail:TnefOrder` (at the attachment) | `mail:tnefReader` |
| `archive-pdf-order` | `mail:readyToArchive` | `mail:needsArchivePdf` | `mail:archiveJob` / `mail:storeArchivePdf` | `mail:ArchiveOrder` (at the open mail) | `mail:archiver` |
| `archive-pdf-stock` | `mail:needsArchiveStock` | the same | the same | `mail:ArchivePdf` (the open archive PDF of a mail frozen before its PDF was made) | `mail:archiver` |
| `mail-cut-order` | `mail:readyToCut` | `mail:needsCut` | `mail:cutJob` / `mail:cutMail`, restarts `mail:failCut` | `mail:CutRecord` | `mail:cutter` |
| `mail-recheck-order` | `mail:readyToRecheck` | `mail:needsRecheck` | `mail:recheckJob` / `mail:recheckMail` | `mail:RecheckOrder` (at the open mail) | `mail:cutter` |
| `mail-recheck-stock` | `mail:needsRecheckStock` | the same | the same | `mail:Recheck` (beside a frozen mail) | `mail:cutter` |

The job mode works on one filter and reports on the object it locked, so the work of mails
frozen before (the open `mail:ArchivePdf`, the `mail:Recheck`) has its own kind with its own
processing type. Each profile holds `write` on the order types only, for the lock.

* **Archive PDFs.** `retryIds` `mail.content_changed` (the next job takes the new original),
  `closedIds` `mail.not_waiting`, `failedIds` `mail.no_content` (a mail without its original).
  `archiveJob` names the work in `archiveOrder` (the mail) or `archivePdf` (the open archive
  PDF). When it names another object than the one locked (a frozen mail whose open archive PDF
  the job just made), nothing is read or reported: the lock goes, the object rests, and the
  archive PDF comes from `mail:needsArchiveStock`. `mail.kernel_too_old` from `storeArchivePdf`
  stops the drone without a report.
* **TNEF.** `mail.no_progress` (a `partial` report without a new part or body) is the kernel's
  `fail` without `final`; a TNEF file that cannot be read (`tnef.broken`) is final, a crash of the
  child is not. `retryIds` `mail.content_changed`, `closedIds` `mail.not_waiting`.
* **Cut.** See [the cut's outcomes](#executor-mail-cut): `failed` becomes the kernel's `fail`
  with `final`, `retry` the kernel's `fail` without; `restart` stays with `mail:failCut`. A
  restart the module refuses (`mail.too_many_restarts`, `mail.report_to_kernel`) goes to the
  kernel without `final`; a restart refused because the lock is gone is reported nowhere and the
  mail rests. On the earlier contract (without `--fail-with kernel`) these two refusals stop the
  drone (exit code 3): the module speaks the order contract, use the kind `mail-cut-order`. The mark of a cut that died goes to the kernel at the next start
  (`cut.crashed`, not final). A refusal of a report that is not one of the cut's own ids follows
  the frame's rule (`params.final`, `failedIds`).
* **Re-check.** No fail operation. `failed` and `retry` as for the cut; `failedIds`
  `mail.no_content`. A job whose `task.id` names another re-check than the object locked (the one
  the module made for a frozen mail) is released unread and rests; it comes from
  `mail:needsRecheckStock`.

### Executor: worker component

`--worker worker:NAME` or `wasm:PKG`. The task and inputs go to the component unchanged; its output
fills the done operation (at most one blob). See [workers.md](workers.md#how-the-drone-runs-a-worker).

**Example: mail's archive PDFs.** mail keeps one `mail:ArchiveTask` per frozen mail while its
archive PDF is missing; the job is the task, its input the mail. The setup, as the manifest
carries it for `archive-pdf` ([../operator/manifest.md](../operator/manifest.md)):

| Setting | Value |
|---|---|
| `filters` | `mail:readyToArchive` (events from `eventsFilter` `mail:needsArchivePdf`) |
| `worker` | `archive-pdf` |
| `inputOp`, `doneOp`, `failOp` | `mail:archiveJob`, `mail:storeArchivePdf`, `mail:failArchivePdf` |
| `echoSha256` | `true`: mail refuses a PDF of an original that changed (`mail.content_changed`) |
| `retryIds` | `mail.content_changed`, `mail.not_frozen` (mail sets the waiting time and counts the tries) |
| `closedIds` | `mail.not_waiting`, `mail.no_task`: another drone finished the task, or it is gone |

The drone passes the task's id unchanged to all three operations and never sends a status other
than `done` with the done operation.

### Executor: `smtp`

`--worker smtp --secrets FILE` sends finished mails over the SMTP access of their mailbox, for
example for mail's `mail:sendJob` → `mail:sent`. Like every job, it knows no module: filter and
operations come from flags, and any module that offers the send contract can use it (see
[decision 0018](../decisions/0018-module-neutral-job-mode-and-send-contract.md)).

```sh
i3cm-drone --core https://i3cm.example --token-file /run/secrets/token --out /data \
  --mode job --worker smtp --secrets /run/secrets/secret.smtp-credentials \
  --filter @mail:readyToSend --events-filter @mail:needsSend \
  --input-op mail:sendJob --done-op mail:sent \
  --attempts-attr sendAttempts --max-attempts 27
```

**A send job must be stable.** The input operation must return the same `eml` with the same
Message-ID every time it is called for the same job, because the exactly-once journal is keyed on
the Message-ID. A module that builds a new mail on every call breaks the contract; it builds the
mail once, when the send is released, and stores it.

| Input field | Meaning |
|---|---|
| `eml` | the mail, base64; sent unchanged |
| `rcpt` | the envelope recipients (never taken from the headers) |
| `mailbox` | the id of a `mail:Mailbox` |
| `messageId` | optional; else the mail's `Message-ID` header |
| `sendRate` | optional, mails per minute; wins over the mailbox's attribute |

* A mail with a `Bcc` header is refused (`send.bcc_header`); missing fields give `send.bad_job`.
* The mailbox gives `smtpServer` (`host` or `host:port`; no IPv6 literals), `smtpSecurity`
  (`tls`, the default, port 465; `starttls`, port 587; `none`, port 25, only for hosts in
  `--smtp-plain-hosts`), the envelope sender `smtpAccount` (else `account`) and the credential
  reference `smtpCredentialRef` (else `credentialRef`). Problems give `send.bad_mailbox`.
* `mail.not_a_mailbox` (404) from `mail:sendJob` or `mail:sent` means the drone's account lacks
  `read` on the job's mailbox; mail 0.14.x answers that case with `mail.no_sender` (400), which
  from mail 0.15 means the mail really has no mailbox. Both are a setup error, not the mail's. Nothing is reported, the mail stays
  queued and the lock is released; a warning names the job and the mailbox id (never an address),
  and the job rests in memory for 30 minutes, doubled on each refusal in a row up to 8 hours.
  It counts as a refusal of rights: on 20 distinct jobs without a success between, the drone
  stops with exit code 3. The rest outlasts a fix of the rights until it ends or the drone restarts.
  A resting job is not locked again during its rest: when a round of the send lanes offers only
  resting jobs, the drone waits for an event of the filter (a job that is not resting enters it)
  or for the first rest to end, whichever comes first; on a filter without events it asks again
  after 30 s. Only when other jobs come is a resting one locked and let go again, so the filter
  hands out what lies behind it.
* The password is looked up in the secrets file and never leaves the process; see
  [../operator/importers.md](../operator/importers.md#secrets-files).
* **Exactly once.** A journal entry per job (`<out>/journal/<job>.json`, mode 600) records the
  Message-ID before the send and `accepted` once the server took the mail. Finding `accepted` for
  the same Message-ID again (the report was lost), the drone reports without sending again.
* Done operation: `smtpResponse` (the server's answer, at most 2000 characters) and `at`.
  A 4xx or no connection is `send.transient` (retry); a 5xx is `send.rejected`; a refused login
  is infrastructure (the job stays).
* **Lanes.** One lane per mailbox sends one mail after the other at the mailbox's rate (at least
  1/min, at most `--smtp-rate-max`, default 600/min; without a rate `--smtp-rate`, default 30/min).
  At most `--smtp-connections` (4) connections are open and `--smtp-held` (500) jobs locked at
  once; one thread keeps all leases. A lease is renewed right before its send; a job whose lease
  was lost is not sent.
* **A stop (SIGTERM, SIGINT)** begins no send (the job is given back), and a stop does not release
  the lock of a send that has begun (both contracts): no other drone can take the job while the
  dialogue runs. That lock is left to expire, and on the kernel's path the kernel counts the
  attempt; the report of the send still goes out if it ends within the stop's 5 s.
* The contract above (`--send-contract mail`, the default) stores no copy of the sent mail; the
  order contract below does, when the job asks for it.

#### The order contract (`--send-contract order`)

From mail 0.16 sending is an order on the mail (`mail:SendOrder`), with a send log the module keeps
and failed attempts the kernel counts. `--send-contract order` (setting `sendContract`) makes the
`smtp` executor speak it; the default stays `mail`, the contract above, so a module of an earlier
version keeps working. Both contracts are built in for one release; the configuration chooses.
The order contract needs the kernel's failure path (`--fail-with kernel --fail-type
mail:SendOrder`, see [Failures to the kernel](#failures-to-the-kernel)); without it the drone
does not start (exit code 2). The manifest's kind `smtp-order` carries the whole setup:

| Setting | Value |
|---|---|
| `filters` (lock) | `mail:readyToSend`, the send window (the kernel leaves out orders whose failure is open and orders that wait after a failed attempt) |
| `eventsFilter` | `mail:needsSend` |
| `inputOp` | `mail:sendJob` |
| `beginOp` (`--begin-op`) | `mail:beginAttempt` (default: `beginAttempt` of the input op's module) |
| `doneOp` | `mail:recordAttempt` |
| `sendContract` | `order` |
| `failWith`, `failType` | `kernel`, `mail:SendOrder` |
| profile | `mail-smtp:dispatcher` |

Per locked order, under the drone's lock (the lanes, rates, connections and leases are those
above):

1. `sendJob {id}` → `{attempt, eml, messageId, rcpt, mailbox: {id, smtpServer, smtpSecurity,
   account, secretRef, sendFrom, rate}, sentCopy: {wanted, folder}, resendIfUnclear, sendRate,
   started?}`. The lane is `mailbox.id`; the login is `account`, the envelope sender `sendFrom`
   (else `account`), the password the secrets file's entry for `secretRef`. A job without
   `attempt` or without a mailbox object comes from a module of the earlier contract: the drone
   stops (exit code 3) instead of guessing.
2. `beginAttempt {id, attempt}` before the SMTP dialogue (after the checks that need no server:
   the mailbox's settings, the password, the envelope).
3. The mail goes out unchanged to `rcpt`.
4. `recordAttempt {id, attempt, result, …}`:

| What happened | Report | Then |
|---|---|---|
| the server took the mail | `sent`, `serverAnswer`, `at` (when the server took it, from the journal), `sentCopy` (`ok`, `failed`, `skipped`) | done; the lock goes with the report |
| 4xx, a connection broken after the greeting and before the message was sent (at AUTH, MAIL, RCPT or DATA) | `retry`, `errorId` `send.transient`, `serverAnswer` | the kernel's `fail` on `mail:SendOrder` without `final` (message `send.transient: SMTP 451`), then the lock goes; the kernel lets the order wait and attaches `mail:SendOrderFailure` after its last retry. A `fail` whose outcome is unknown is not sent again; the order rests |
| 5xx | `failed`, `final: true`, `errorId` `send.rejected`, `serverAnswer` | the module ends the order (answer `state: "failed"`): no `fail` to the kernel. When the module only recorded it (another `state`), the kernel's `fail` with `final: true` |
| the connection broke after the message was sent, without the server's answer | `unclear` (`errorId` `send.unclear`, `serverAnswer`) | as below for `started`; no `fail` to the kernel |
| a mail the drone cannot send (no `eml`, `rcpt` or Message-ID, a recipient that is no address, a `Bcc` header; addresses beyond ASCII to a server that offers no SMTPUTF8, 8-bit content to a server that offers no 8BITMIME, found after `beginAttempt` and before `MAIL` and noted in the journal first) | `failed`, `final: true` with `send.bad_job`, `send.bad_recipient`, `send.bcc_header`, `send.no_smtputf8` or `send.no_8bitmime` in `errorId` and the reason in `message`; nothing begun. When the journal knows the mail as accepted, `sent` instead; with `started` in the job and no journal entry that settles it, `unclear` first | as for 5xx |
| `started` in the job and no journal entry here that tells the outcome of that attempt | `unclear` (`errorId` `send.unclear`) | the module answers `resend: true` and a new `attempt` (the order's `resendIfUnclear`): begun and sent under that number; otherwise (`resend: false`) the order waits for a person and is done for the drone: the lock goes, nothing is sent, no `fail`. The module allows one resend per order; the drone's own guard counts per lock: at most two sends under one lock, and the order rests should the module ask for more |
| a fault of the mailbox's setup: `setup.config` (no or a bad `smtpServer` or `smtpSecurity`, plain SMTP to a host not in `--smtp-plain-hosts`, a sender that is no address, no `account` or `secretRef`), `setup.secret` (no password for `secretRef`, or one not bound to the host where bound passwords are required), `setup.connect` (no usable connection: refused, DNS, a timeout on connect, a TLS or STARTTLS handshake or certificate that fails, a TLS setup of the drone that cannot be built (`--smtp-ca` unreadable), a server that offers no STARTTLS, a greeting or EHLO that breaks or is refused for good; a 4xx greeting stays `retry`), `setup.login` (the server refuses the login for good: any 5xx at AUTH, such as 530, 534, 535, 504, 538; or no login is possible: no AUTH offered, no common mechanism; or 530, 534, 535 at `MAIL` or `RCPT`) | nothing for `setup.config` and `setup.secret` (checked before `beginAttempt`); for `setup.connect` and `setup.login`, which come after it, `not_sent` with that `errorId` and `serverAnswer`: the module takes the begun attempt back, without counting it | no `fail` to the kernel; the lock goes and the mailbox's lane pauses: 10 minutes, doubled on each fault in a row up to 2 hours; a line `lane: WARNING: mailbox <id> paused: <reason>; next try at <time> (in <n> minutes)` per pause. Its mails wait without a try until then; only a mail sent ends the faults in a row. A password gone between the check and the send is `not_sent` with `setup.secret`. When `not_sent` is refused for rights, or its answer is lost, the lock goes and the order rests without a pause (the attempt stays `begun`); a module that refuses `not_sent` itself (an earlier version, `mail.bad_params`) gets nothing: the journal notes the attempt `begun` again, so this drone sends it under the same number later |

The mail goes out with CRLF line endings: a bare LF or a bare CR of the stored original becomes
CRLF (the original stays unchanged; a line starting with a dot is doubled after that), for the
copy in the sent folder as well.

What the journal tells needs no server and goes first: a mail it knows as accepted is reported
`sent`, an attempt it noted as `retry` or `failed` is reported so, also while the mailbox's lane
pauses and when the mailbox's setup is faulty. The SMTP dialogue is driven step by step, so the
drone knows whether the message was on the wire when the connection broke.

* **Exactly once.** The journal entry of the order (`<out>/journal/<id>.json`, keyed by the
  Message-ID) notes `begun` with the attempt's number before `beginAttempt`, `taken` before the
  SMTP dialogue, then `accepted` (with the server's time), `retry` or `failed` with the server's
  answer, and the outcome of the copy. When `begun` or `taken` cannot be written (a full or broken
  journal volume), nothing is sent: the lock goes, a WARNING is logged and the order rests for 10
  minutes. When `accepted` cannot be written, a WARNING is logged and the mail is reported sent
  from the running process. When the job names `started`: `begun` for that number (no server was
  asked) sends under the same number (`beginAttempt` answers `repeated`); `retry` or `failed`
  reports that again; `taken` or no entry is `unclear`. A mail the journal knows as accepted is
  never sent again, whatever the job says: it is reported `sent` under the number the module hands
  out. The entry goes once the order is reported or closed.
* **A report again.** A report the module answers with `repeated: true` counts as the first.
  `mail.stale_attempt` (409) from `beginAttempt` or `recordAttempt`: `sendJob` is asked again
  (under a new key) and the round starts over, at most three rounds per lock; then the lock goes
  and the order rests for 10 minutes. `mail.not_waiting` from `beginAttempt` or `recordAttempt`
  (the mail carries no order: taken back, or reported already) closes it: the lock goes, nothing
  is reported, the journal entry goes, the order rests; for a `sent` report it logs a WARNING (the
  mail went out, the module keeps no order for it). Any other refusal of `recordAttempt`, or a
  network error, releases the lock and keeps the journal entry, so the next holder of this drone
  reports what happened instead of sending again.
* **Refusals of `sendJob`.** `mail.campaign_paused`, `mail.campaign_cancelled` and
  `mail.mailbox_retired`: the lock goes, nothing is reported to the module or the kernel, the
  order rests for 10 minutes (the module takes it out of the send window meanwhile). An answer
  `{send: false}` (the module found the mail reported sent and closed the order itself, or, from
  mail 0.22.3 on, `state: "unclear"`: it marked an earlier unreported attempt unclear and the
  order waits for a person): handled like `mail.not_waiting` below. When the journal knows the
  mail as accepted, it is first reported `sent` under the journal's number (mail 0.22.3 takes it
  while the order waits for a person, if the number is the one it holds); on any other refusal,
  a stale number included, the entry stays and the order rests. Without such an entry the lock goes
  and nothing is sent or reported. `mail.not_waiting` (the order is gone, or waits for a
  person): when the journal knows the mail as accepted, it is first reported `sent` under the
  journal's number (the module takes that while the order waits for a person); the entry goes
  when the module took it or answers `mail.not_waiting` again, and stays on any other refusal.
  Without such an entry the order is closed as above. A refusal with `params.final: true` and
  `params.attempt`: `recordAttempt` `failed` with `final: true` under that number, nothing begun,
  no `fail` to the kernel. Any other refusal of the mail: the lock goes, nothing is reported, the
  order rests for 10 minutes. Refusals of rights, of the mailbox's use and those that hold for
  every job take the job mode's way.
* **The copy in the sent folder** (`sentCopy.wanted`; `sentCopy.folder` is null for now). After
  the send and before the report, the mail is appended unchanged, flagged `\Seen`, to
  `sentCopy.folder`, or without one to the folder the IMAP server marks `\Sent` (RFC 6154), else
  one with a usual name (`Sent`, `Sent Items`, `Sent Messages`, `Sent Mail`, `Gesendet`,
  `Gesendete Elemente`, `Gesendete Objekte`), a top-level one first; never a folder marked
  `\Noselect`, and no folder is created. The IMAP access comes from the `mail:Mailbox` (`server`,
  `host` or `host:port`, 993 by default; `account`; `credentialRef`, looked up in the same secrets
  file as for SMTP). The port decides: 143 uses STARTTLS, every other port implicit TLS. mail has
  no `imapSecurity` yet; should it add one, `tls` and `starttls` choose on any port and `none`
  (plain text) is allowed only for hosts in `--smtp-plain-hosts`. The certificate is checked
  against the system's roots and `--smtp-ca`. The journal notes `trying` before the `APPEND`. The
  report says `ok`; `failed` with the reason in `message` when the copy failed, or when the drone
  stopped while it appended (it is not tried again; the mail is sent all the same); `skipped` when
  no copy was wanted, or the mailbox is reached otherwise than over IMAP with a password (`access`
  `imap-oauth`, `graph`, `davmail`, `client`). The journal keeps the outcome, so a report repeated
  after a lost answer appends nothing twice. Egress to the IMAP server's port (993) must be granted
  besides the SMTP port.
* `--send-contract order` with another worker than `smtp` is ignored with a WARNING.

### Executor: `tnef`

`--worker tnef` reads a TNEF attachment (`winmail.dat`), for example mail's `mail:tnefJob` →
`mail:addTnefParts`, failures through `mail:failTnef` (on mail's order contract through the
kernel, see [above](#mails-order-contract)). The first input is the TNEF file; it is read
in an [extract child](#extract-child) with at most 50 parts, 64 MiB each, 256 MiB together.

The done operation carries `sha256` (of the TNEF input), `outcome` (`ok`, `partial`, `skipped`),
`parts` (`[{ticket, filename, mediaType, size, sha256}]`; an embedded message is one part of type
`application/vnd.ms-tnef`), `body` (`{"md": …}`: the compressed RTF, encapsulated HTML or text
body as Markdown), `note` and `toolVersion` (`i3cm-unpack <version>`). A broken file is `failed`
with its reason (for example `tnef.broken`); a crash of the child is reported as `retry`.

### Executor: `op`

`--worker op` serves unfinished work that a module does itself, in its own operation, in
portions: the drone finds it, holds the lock and calls the operation until the step is done. There
is no input operation and no worker; one drone line per process.

```sh
i3cm-drone --core https://i3cm.example --token-file /run/secrets/token --out /data \
  --mode job --worker op --filter @massmail:readyToPrepare --events-filter @massmail:needsPrepare \
  --step-op massmail:stepPrepare --fail-op massmail:failPrepare
```

| Piece | Contract |
|---|---|
| part type | attached by the module for the open step; it keeps the failure counter and the last error |
| `@ns:needsX` | events condition on the part type: wakes the drone |
| `@ns:readyToX` | polled lock condition (may use `now()`, for example to wait after a `retry`) |
| profile | `write` on the part type only, so that the drone can lock |
| `ns:stepX {"id"}` | one portion under the drone's lock. `{"more": true}` (the JSON boolean): the drone releases the lock, waits a second, locks the object again and calls the next portion under the new lock, so others (the author, a cancel) can get in between portions. Any other 2xx answer means the step is done: the module took the part type off, the drone releases the lock. An answer that is no object, or a `more` that is no boolean, is logged as a warning and taken as done. `{"later": true, "retryAfter": s}` (see below) goes before `more` |
| `ns:failX {"id", "status": "retry" \| "failed", "errorId", "description", "error"}` | when `stepX` is refused with an error that does not pass; it releases the lock |

**The drone writes to the object only through `stepX` and `failX`**, nothing else: no
attributes, no parts, no content. Its account needs no right on the object beyond `write` on the
part type for the lock; what the module stores, it stores as its carrier in its own operation.

**Portions, locks and keys.** Between two portions the lock goes back: after a 2xx with `more` the
drone releases it, waits one second and locks the same object again (`POST /v1/locks` with
`{"objects": [id], "mode": "write"}`). Someone else holding it then (`lock.held`), or the object gone
or not granted (an empty grant, a 404), lets the object rest for 30 seconds; nothing is reported.
A stop or the end of the run time, also one that comes during the gap, ends the run without a
re-lock. A release that fails is logged (the re-lock may then meet the old lock as `lock.held`).
Each call carries its lock in `I3cm-Lock` (never released by `stepX`) and the Idempotency-Key
`op:<id>:<lock>.<n>`; `n` counts the drone's distinct calls under the same lock from 1: as each
portion has its own lock it is 1, and it rises only when a re-lock gives the same lock again. A portion sent again after a lost answer or a passing error keeps
its key; the next portion, under its new lock, gets a new one. The lock is part of the key, so a
step done again later never meets a key whose 2xx answer the core still keeps. The lock is renewed
while a portion runs (every half of `--lock-ttl`); a refresh refused with `lock.expired`,
`lock.unknown` or `lock.not_in_lock` ends the chain. A refresh that fails otherwise (a time-out,
a busy core) is tried again after 5 s, then 10 s, 20 s, … at most half the lock time, until one
is through; then the normal cadence again (the same for every mode that holds a lock while it
works: jobs, steps, unpackers). There is no time limit per object, but after
100,000 portions in one run (across its re-locks), or when the drone's run time (`--max-minutes`)
is over, the run ends between portions without a re-lock. An object offered again after its step
was done is worked again at once; when its step is then done again within two minutes of the last
done, it rests for 30 seconds (logged). A closed id from `stepX` lets it rest as usual.

**Later.** A 2xx answer with `"later": true` (the JSON boolean, with or without `more`; it goes
before `more`) says the module cannot go on now, for example because its carrier has too many
open transactions or a value is reserved. It is no failed attempt: the drone releases the lock,
sends neither `failX` nor the kernel's `fail`, logs it and lets the object rest for `retryAfter`
seconds (a whole number; 60 when it is missing or not one, clamped to 5 to 3600, so the minimum
is 5 seconds; in memory only, not counted for the halt). A `later` that is no boolean is logged
and ignored. Ten `later` answers in a row on one object (and every ten after) bring a warning in
the log; any other answer starts the count again. The rest does not grow. The next run on the
object starts like a new start: on the operations contract without `tx` under
`op:<id>:new:<lock>`, so the module resumes its stored transaction, which stays open. It is the
module's duty that this resuming call applies the next portion of that transaction and names it
in the answer's `portion`, so the drone numbers the following ones right.

Passing errors are the job framework's, without `idempotency.conflict` and `ticket.invalid`: a
portion's key taken or a ticket refused comes from a fault, and a resend would meet it again.

| Situation | The drone sends | Outcome |
|---|---|---|
| `{"more": true}` | the lock released; after a second the object locked again and the next portion under the new lock | goes on |
| `{"later": true, "retryAfter": s}`, also with `more: true` | nothing; the lock is released | left alone, the object rests `s` seconds (60 by default, minimum 5, at most 3600); the next run starts anew |
| `lock.held` on the re-lock | nothing | left alone, the object rests (30 seconds) |
| the object gone or not granted on the re-lock (empty grant, 404, also `404 rights.denied`, which the core answers for an object that is gone or no longer lockable) | nothing | left alone, the object rests (30 seconds) |
| an answer without `more` | nothing; the lock is released | done |
| an answer without `more`, the step done before less than 2 minutes ago | nothing; the lock is released | done, the object rests (30 seconds) |
| `lock.held`, `version.changed`, `order.retry`, `tenant.busy`, `idempotency.in_progress` | the same portion again under the same key (up to 5 times, 2 s more each time) | then the lock goes back and the object rests (10 minutes): infrastructure |
| a lost answer (network, 5xx) | the same portion again under the same key | as above; a busy core or tenant (`tenant.busy`, `server.busy`, `order.retry`) only rests, otherwise the third such run in a row on the object sends `failX` with `retry` and `drone.step_unavailable` (the module's counter decides) |
| `lock.expired`, `lock.unknown`, `lock.not_in_lock` (from `stepX` or a refresh) | nothing; the lock is released if still possible | infrastructure |
| a refusal named with `--closed-id` | nothing; the lock is released | done, the object rests |
| a refusal named with `--failed-ids` | `failX` with `failed` | failed |
| any other refusal (also `idempotency.conflict`, `ticket.invalid`) | `failX` with `retry`: the module keeps the counter and gives up at its limit (`--retry-ids` is accepted with the same meaning) | retry |
| `rights.denied` | nothing, the lock freed | infrastructure; counts towards the refusals of rights in a row |
| the drone reaches the end of its runtime between portions | nothing; the lock is released | infrastructure; the step goes on in a later run |
| SIGTERM or SIGINT | nothing: from the signal on no lock is taken, no operation and no failure is reported; the locks held are released (at most 5 s), then the process ends (ADR 0010); a second signal ends it at once | infrastructure: a lock released before it expires is not counted by the kernel, and the step goes on in a later run; a lock whose release did not get through stays until it expires (`--lock-ttl`, 600 s by default), and the kernel counts an expired lock taken through a filter on a processing type as a failed attempt |

**The operations contract (`--fail-with kernel`).** With the kernel's failure path the executor
follows the operations contract of the modules (transactions in portions); without it everything
above stays as it is.

| Piece | Contract |
|---|---|
| `ns:stepX {"id", "tx"?, "portion"}` | `tx` is missing on the first call of a run; after an answer it is the answer's `tx` (an empty or missing one is none). The next `portion` is the answer's `portion` + 1: the module names the portion it applied, so a run that takes up a stored `tx` (the first call, under `op:<id>:new:<lock>`, answers with that `tx` and, say, portion 5) goes on with portion 6 under `op:<id>:<tx>:6`. Without `portion` in the answer the drone counts: from 1 per transaction (an answer with a new `tx` was its portion 1, so the next is 2), without a `tx` the portions of the run |
| answer | `{"more": true, "tx", "portion"?, "progress"?}` goes on (`progress` only for the log), `{"more": false}` (or any answer without `more`) is done; `{"later": true, "retryAfter"?}` (also with `more`) lets the object rest without a failed attempt, the open `tx` is resumed in the next run; `{"repeated": true, …}` is taken as it comes |
| key | with a `tx` `op:<id>:<tx>:<portion>`; without one `op:<id>:<lock>:<n>`, `n` counting the drone's distinct calls under this lock from 1 (a resend after a passing error keeps it; as each portion has its own lock, it is 1, and it rises only when a re-lock gives the same lock again), not the module's portion, which starts at 1 again after a rollback; the first call of a run (a new start) `op:<id>:new:<lock>` |
| `ns:failX {"id", "tx"?, "kind": "retry" \| "failed", "error": {"id", "message"}}` | the clean-up, optional (`--fail-op` may be left out): under the lock, not releasing it; then the kernel's `fail`, `final` when `kind` is `failed`. A refusal of `failX` is logged and the kernel is told all the same (one that holds for every job stops the drone) |

| Situation | The drone sends | Outcome |
|---|---|---|
| a refusal with `params.final: true`, or an id in `--failed-ids` | `failX` with `kind: "failed"`, then `fail` with `final: true` | failed |
| any other refusal that does not pass | `failX` with `kind: "retry"`, then `fail` without `final` | retry, or failed when the kernel reached the limit |
| passing errors, a lost answer | the same portion again under the same key, no `failX` | as above |
| the step unavailable in three runs in a row | `failX` with `retry` and `drone.step_unavailable`, then `fail` | retry |
| a stop or the end of the run time between portions | nothing; the lock is released | infrastructure: the transaction stays open until the kernel drops it, the next run starts without `tx` |

The module's fail operation used the fields `status`, `errorId`, `description` and `error` (one
line) so far; on the kernel's path it gets the contract's `kind` and `error: {id, message}`
instead.

**tpl 0.5 `templates-run`.** The configuration of the operations drone for runs of tpl 0.5 (no
transaction of the module in 0.5: `tx` is always empty, the key `op:<id>:<lock>:<n>`, and
for the first call of a run `op:<id>:new:<lock>`):

| Setting | Value |
|---|---|
| `mode`, `worker` | `job`, `op` |
| `filters` (lock and events) | `tpl:runPending` |
| `stepOp`, `failOp` | `tpl:stepRun`, `tpl:failRun` |
| `failWith`, `failType` | `kernel`, `tpl:RunPending` (failure `tpl:RunPendingFailure`, 3 attempts) |
| profile | `tpl:producer`; read rights in the source rooms are given to the account separately |

Final ids of `tpl:stepRun` carry `params.final: true` (`tpl.missing_data`, `tpl.not_readable`,
`tpl.mark_denied`, `tpl.no_target_rights`, `tpl.bad_run`); for a drone of the 0.4 line they are the
list for `--failed-ids`.

### Executor: `mail-cut`

`--worker mail-cut` reads a mail the module could not read itself (mail: an original above the
16 MiB a module may read) and reports it in groups: mail's `mail:cutJob` → `mail:cutMail`,
failures through `mail:failCut`. The mail module stores such a mail uncut, with the part
`mail:CutRecord` attached; the drone follows `@mail:needsCut` and locks from `@mail:readyToCut`
(both on `mail:CutRecord`; `readyToCut` leaves out mails waiting after a `retry`). Its account has
the profile `mail:cutter`: `write` on `mail:CutRecord` only, for the lock. The last report detaches
the record.

The reading is the mail module's own parsing library, `mail-read`, pinned to one revision
(`crates/drone/src/cut/mailread.rs`): paths, file names, media types, the inline flag, Content-IDs
and the key come out exactly as the module reads them. It reads with `read_streaming` and the library's `Limits::CUT`: each part
goes to the drone with its bytes, one after the other; the headers and texts of nested mails come
once the whole mail is read. The nesting level stays the module's (3), since it decides which
nested mails become mails, and with them the key.

```sh
i3cm-drone --core https://i3cm.example --token-file /run/secrets/token --out /data \
  --mode job --worker mail-cut --filter @mail:readyToCut --events-filter @mail:needsCut \
  --input-op mail:cutJob --done-op mail:cutMail --fail-op mail:failCut \
  --attempts-attr cutTries --max-attempts 3 [--max-mail-size 512]
```

| Operation | Request | Answer |
|---|---|---|
| input | `{"id": "<mail>"}` | `{"worker": "mail-cut", "task": {"id", "groups", "round", "lastKey"?, "receivedAt"?}, "inputs": [{"name": "eml", "object", "sha256"}]}` |
| done, once per group | `{"id", "sha256", "idempotencyKey", "group", "more"?, "totals"?, "headers"?, "texts"?, "parts", "nested", "warnings"?, "tool", "toolVersion"}` | `{"id", "group", "done", …, "warnings"}` |
| fail | `{"id", "status": "failed" \| "retry" \| "restart", "errorId", "description", "error"}` | any 2xx |

**Per mail.** The drone locks the mail, reads the input, downloads the original to its work
directory (no larger than `--max-mail-size`, checked against the object's size first and while
downloading) and checks its sha256 against the input's. A download answering `404 object.not_found`
naming the original ends the mail as gone (see [outcomes of a job](#outcomes-of-a-job)). A child process reads it (see
[extract child](#extract-child): `--extract mail-cut`, address space three times the original plus
256 MiB, 10 minutes of CPU and wall clock, each file at most the original or 16 MiB, whichever is
larger, plus 1 MiB). The child
writes every part decoded, every nested mail raw and every text into numbered files and prints one
report; the drone checks the report and only uploads. The reader is given at most 10,000 parts,
1,000 nested mails and 3 levels; it makes no Markdown (the module makes `md`).

**Groups.** All parts and nested mails in the order of their MIME paths (numbers compared as
numbers, `1.10` after `1.9`; a nested mail before its parts), filled in that order: at most 100
parts, 20 nested mails and 32 MiB of texts sent as tickets per report. Group 1 carries `totals`
(`{parts, nested, groups}`), `headers` and `texts` of the mail itself; its texts count
in group 1, which may then stay without entries. A mail without parts is one report. Every group
but the last carries `more: true`; only the last releases the lock. The limits are fixed: the
same original and the same `toolVersion` give the same groups.

| Field | Content |
|---|---|
| `sha256` | the original's hash exactly as the input operation gave it (compared, in bare lowercase hex, with the download) |
| `idempotencyKey` | `cut:<id>:<sha256>:<round>:<group>:<toolVersion>` with `sha256` as given; also the report's idempotency key at the core |
| `headers` | `{messageId, subject, from, fromName, to, cc, bcc, replyTo, sentAt, dateAsWritten, receivedAt, inReplyTo, references, contentType}`; `sentAt` in RFC 3339 UTC, `dateAsWritten` only without `sentAt`; `receivedAt` only when the task had none (then as the reader found it): the module keeps its own |
| `texts` | `{txt?, html?}`: inline up to 64 KiB, else `{"ticket"}`; a text above 16 MiB is cut at a character boundary (warning `cut.text_truncated`) |
| `parts` | `[{path, ticket, filename, mediaType, size, sha256, inline, contentId?}]`, size and hash of the decoded bytes |
| `nested` | `[{path, ticket, filename, size, sha256, headers, texts?}]`, size and hash of the nested mail's raw bytes |
| `warnings` | `[{errorId, detail}]`: the reader's (except those the module makes itself with `md`) and the drone's, each in the group of the entry it concerns (a text cut short in a nested mail: that mail's group), the others in group 1 |
| `tool`, `toolVersion` | `i3cm-drone mail-cut <version>`; `<reader>@<revision>+f<format>` (the format counts changes to grouping and cutting) |

**Going on.** The task names the groups the module has (`groups`) and the last key. The drone
skips those groups. When the last key names another `toolVersion`, it does not go on with another
reading's groups: it reports `restart` (`cut.parser_changed`), the module drops the groups and
starts a new round. Run one revision of the cutting drone per tenant at a time.

**Repeats.** Each report is kept with its tickets in `<out>/work/pending.cut/<mail>.json` (mode
600) until it is answered. After a lost answer (network, 5xx, `idempotency.in_progress`), and after
`lock.held`, `order.retry` or `version.changed` (each first sent once more at once), the next run
sends the same body under the same key: no new tickets. A refused report forgets its tickets with
a log line. Text tickets are read by the module without being taken: each is logged as forgotten
after a success.

| Situation | The drone sends | Outcome |
|---|---|---|
| all groups taken | the last report without `more` | done |
| `mail.unparsable`, `mail.no_date` from the reader | `failed` with that id | failed |
| over the reader's limits | `failed`, `mail.too_many_parts` | failed |
| original above `--max-mail-size` | `failed`, `cut.too_large` | failed |
| the child died (signal, memory, time) | `retry`, `cut.crashed` (`timeout` in the description); SIGTERM or SIGINT counts so too unless the drone itself stops within 0.3 s (an operator, a userspace OOM killer) | retry |
| the child ended by SIGTERM or SIGINT while the drone stops (the group's signal: the runner, Ctrl-C) | nothing; the lock is released with the stop | infrastructure (no attempt counted) |
| an internal stop (before reading, or between groups; a running cut is finished) | nothing; the lock is freed, the groups stored stay, the next run goes on with the next group | infrastructure (no attempt counted) |
| the drone is stopped by SIGTERM or SIGINT during a cut | nothing, also when the signal went to the whole group and killed the cutting child (that child is not reported as `cut.crashed`); the mark is removed on the signal, the lock is released (at most 5 s, then the process ends), the groups stored stay | no attempt counted when the release gets through; if it does not (the core not reachable within 5 s, a second signal), the lock expires and the kernel counts that as a failed attempt on the kernel's path |
| the drone died during a cut (killed, crashed) | at the next start: the mark `<out>/work/cutting.json` names the mail; it is locked by id and reported `retry`, `cut.crashed`; when that report stops the drone (on the earlier contract against a module of the order contract) the mark stays and the drone ends with exit code 3 before it takes work | retry |
| the original's sha256 differs | `retry`, `drone.input_changed` | retry |
| network, uploads, staging limits | nothing | infrastructure |
| `mail.not_waiting`, `mail.cut_failed` | nothing | closed already (rests 10 minutes) |
| `mail.cut_stale_round`, `mail.cut_out_of_order` | nothing, the lock freed; the next run reads the job afresh | infrastructure |
| `mail.content_changed` | `retry` with that id (the module counts it; the third attempt ends the cut) | retry |
| `mail.cut_too_large`, `mail.bad_params` | `failed` with that id | failed |
| `mail.cut_incomplete` | `retry` with that id | retry |
| `mail.part_mismatch` (an upload does not match its size and sha256) | `retry` with that id | retry |
| `{"repeated": true}` (a group stored before, after a lost answer) | nothing more for that group | the next group, or done |
| `ticket.invalid`, `idempotency.conflict` | as for every job (twice `ticket.invalid`: `retry`, `drone.ticket_invalid`; a conflict lists the mail for a while) | infrastructure or retry |
| `rights.denied` | nothing, the lock freed | infrastructure; counts towards the refusals of rights in a row that stop the drone |
| `mail.not_cutter` | nothing | stop, exit code 3 |
| missing `round` in the task | nothing, the lock freed | infrastructure |
| warning `mail.cannot_freeze` in the answer | nothing (logged) | done |

`retry` at the limit of `--attempts-attr`/`--max-attempts` goes as `failed`; `restart` never
counts. The module counts the attempts itself as well. On mail's order contract
(`--fail-with kernel --fail-type mail:CutRecord`, no `--attempts-attr`) the kernel counts: each
`failed` above is the kernel's `fail` with `final: true`, each `retry` one without; only `restart`
goes to `--fail-op`, and a lost lock is reported nowhere ([order contract](#mails-order-contract)). A mail reported `failed`, or found closed,
drops the report kept for it (its tickets logged as forgotten).

### Executor: `mail-recheck`

`--worker mail-recheck` checks once, against its real original, a mail that an earlier importer
stored from a stripped copy (the original without the bodies of its large parts): does reading the
original give what the module stored? Mail's `mail:recheckJob` → `mail:recheckMail`, failures
through `mail:failRecheck`. The state lies in a `mail:Recheck` beside the mail, not on the frozen
mail; the drone follows `@mail:needsRecheck` and locks the re-check from `@mail:readyToRecheck`
(it uses `now()`: polled). The account is the cutting drone's: profile `mail:cutter`, which holds
`read` and `write` on `mail:Recheck`, `write` only for the lock.

**The drone only reads.** No uploads, no tickets; it writes nothing but its one report or the fail
report.

```sh
i3cm-drone --core https://i3cm.example --token-file /run/secrets/token --out /data \
  --mode job --worker mail-recheck --filter @mail:readyToRecheck --events-filter @mail:needsRecheck \
  --input-op mail:recheckJob --done-op mail:recheckMail --fail-op mail:failRecheck [--max-mail-size 512]
```

| Operation | Request | Answer |
|---|---|---|
| input | `{"id": "<re-check>"}` | `{"worker": "mail-recheck", "task": {"id", "mail", "tries", "limits", "lastKey"?, "stored"}, "inputs": [{"name": "eml", "object", "sha256"}]}` |
| done, once (releases the lock) | `{"id", "sha256", "idempotencyKey", "matches", "key"?}` | `{"id", "status", "replacement"?, "keyMatches"}` |
| fail | `{"id", "status": "retry" \| "failed", "errorId", "description", "error"}` | any 2xx |

**Per re-check.** The drone locks the re-check, reads the input, downloads the original (`object`,
the mail) as the cut does (no larger than `--max-mail-size`, sha256 checked) and reads it in the
same limited child (`--extract mail-recheck IN CPU_S MEMORY LIMITS`: address space three times
the original plus 256 MiB, 10 minutes, no file written; see [extract child](#extract-child)). The
child reads with `mail-read`'s `read_streaming`, without Markdown and without keeping the bytes
of the entries, and prints `mail_read::stored::Stored::of_streamed(…).to_json()`: the values the
module stores of a mail, built the module's way.

**Limits.** The task's `limits` names the parser limits the stored values were read with, and the
drone reads with the same: `"module"` is `mail_read::Limits::MODULE` (100 objects, 20 nested
mails, level 3: the module's own reading), `"cut"` is `mail_read::Limits::CUT` (10,000 objects,
1,000 nested mails, level 3: a mail the cutting drone cut). The contract names no default: a
missing or unknown value is reported `failed` with `drone.bad_task`, and nothing is read. A
reading over the limits (`mail.too_many_parts`) or otherwise refused is reported `failed` with
the reader's id, never as `matches: false`.

**Comparing.** `stored` in the task has every field: `{contentHash, messageId, subject, from, to,
sentAt, attachments, texts: {txt, html}}`. A `null` there is not compared (the module did not
store it; an empty `to` is `null` as well); each of `texts.txt` and `texts.html` on its own. `to`
is compared as a set (order and repeats do not count), `sentAt` as an instant (an offset other
than `Z` is the same time if it is the same instant); all others as they are. `matches` is true
when no compared field differs; the fields that differ go to the log. `key` is the mail key the
drone read (`contentHash`), information only: the answer's `keyMatches` compares it.

**Key.** `idempotencyKey` is `recheck:<id>:<sha256>:<rev>`, with `sha256` as the input gave it and
`<rev>` = `<reader>@<revision>+r<format>` (no colon; the format counts changes to the comparing).
It is also the report's idempotency key at the core, so a report whose answer was lost goes again
under the same key and gets the same answer.

| Situation | The drone sends | Outcome |
|---|---|---|
| the reading matches, or differs | the report with `matches` | done (`differs`: the module stores the original again as a new uncut mail, `replacement`, which the cutting drone then cuts) |
| `mail.unparsable`, `mail.no_date`, over the limits the task names (`mail.too_many_parts`) | `failed` with that id (no report) | failed |
| `limits` missing or not `"module"` or `"cut"` | `failed`, `drone.bad_task` (nothing read) | failed |
| original above `--max-mail-size` | `failed`, `cut.too_large` | failed |
| the child died (signal, memory, time; SIGTERM or SIGINT only without a stop of the drone) | `retry`, `recheck.crashed` | retry |
| the child ended by SIGTERM or SIGINT while the drone stops | nothing | infrastructure |
| the original's sha256 differs from the input's | `retry`, `drone.input_changed` | retry |
| `mail.content_changed` on the report | `retry` with that id (the next job names the current original) | retry |
| a lost answer (network, 5xx, `idempotency.in_progress`, `tenant.busy`); `lock.held`, `order.retry`, `version.changed` (each first sent once more at once) | nothing more now; the next run sends the same report under the same key | infrastructure |
| `mail.not_waiting`, `mail.recheck_failed` | nothing | closed already (rests 10 minutes) |
| `idempotency.conflict` | nothing; the re-check is listed for a while | infrastructure |
| `rights.denied` | nothing, the lock freed | infrastructure; counts towards the refusals of rights in a row |
| `mail.not_cutter` | nothing | stop, exit code 3 |
| the drone stops before reading | nothing, the lock freed | infrastructure |

The module counts the tries (`retry` waits 1 minute after the first, 5 after the second; the third
makes the re-check `failed`); there is no `retryRecheck`. On mail's order contract
(`--fail-with kernel`, `--fail-type mail:RecheckOrder` or `mail:Recheck`) there is no fail
operation: `failed` above is the kernel's `fail` with `final: true`, `retry` one without, and the
kernel counts ([order contract](#mails-order-contract)).

## Unpack mode

`--mode unpack` turns archives of `@dms:unpack` (default filter; `@dms:needsUnpack` with the
contract `record`) into parts of the archive:
ZIP (with ZIP64 and deflate64), 7z (LZMA, LZMA2, copy, and the BCJ, BCJ2 and delta filters), tar,
tar.gz, and gzip as one packed file. The drone goes by the content's signature, not by the media
type: a record typed `application/x-7z-compressed` whose content does not start with
`37 7A BC AF 27 1C` is `skipped` (`archive.unsupported`) like any other format it cannot read.
RAR is `skipped` (`archive.unsupported`), as are ZIPs that are documents (OOXML, ODF, EPUB:
`archive.office`) or programs (JAR: `archive.program`). Encrypted entries are listed only; an
archive of encrypted entries only is `skipped` (`archive.encrypted`). A 7z with encrypted content
or an encrypted header is `skipped` (`archive.encrypted`) as a whole: nothing of it is taken out
(the 7z reader has no decryption). 7z entries follow the ZIP rules otherwise: an entry that cannot
be read is `broken` and the next block is read (the rest of a solid block is broken with it), an
entry declared larger than the entry limit is listed only, and the limits count the bytes as
they are decoded; in a solid block the bytes of an entry not taken out are decoded to reach the
ones behind it and count as well. Entries compressed with PPMd, BZip2, Deflate or Zstd are
`unsupported` (the archive `partial`); BCJ2 is read. Links (a Unix symlink in the attributes) are
listed only, as in a ZIP; a Windows reparse point is taken out like a file. A decoder may take a dictionary of up to
256 MiB; the extraction child may take about 1.3 GiB for a 7z. A 7z inside another archive is a part like an inner ZIP and is
unpacked as the next level.

**Two contracts.** `--unpack-contract` (setting `unpackContract`) chooses how the drone talks to
dms: `part` (the default, dms 0.7.0 and later with kernel 0.13.0 and later: the work type
at the archive, failures to the kernel, all or nothing; see
[Contract `part`](#contract-part-dms-070-and-later) below) or `record` (dms 0.5 and 0.6: unpacking
records, see [Contract `record`](#contract-record-dms-05-and-06); still selectable, to be
removed; from dms 0.7.0 on it gets no work). The two do not mix: a drone of one
contract does not work against a dms of the other (its filter is unknown there). Switch the drone
together with the module, and pause the unpacker (`paused` in its drone configuration) while
`dms:upgradeStock` brings the stock over. Up to i3cm-drone 0.8 the default was `record`: a drone
for dms 0.5 or 0.6 now needs `unpackContract: record`.

### Contract `record` (dms 0.5 and 0.6)

**Records, not archives.** The filter hands out unpacking records (`dms:UnpackRecord`, dms 0.5),
objects of their own that name their archive in `documentId`. The drone locks the record, never
the archive, and keeps that lock alive. Every operation names the archive as `id` and carries the
record's lock as `I3cm-Lock`. The idempotency keys hold the archive and the record's lock.

Per record, under its lock:

0. **Resolve.** Two reads: `GET /v1/objects/{record}` for `documentId`, then
   `GET /v1/objects/{documentId}` for `content.sha256`, `content.size` and `frozen`.
   * An object from the filter **without `documentId`** means a module older than its records, or
     a profile that may not read them: the drone frees the lock first and stops (exit code 3). A
     restart without a fix does not help.
   * The **record is gone** (404): the lock is freed, one log line, and the record rests for
     10 minutes in memory, so a filter that lags behind cannot hand it out again at once.
   * The **archive is gone or not readable** (404), it has no valid `content.sha256` (64 hex
     digits; without it there is no `contentHash`), or `documentId` is there but no object id: no
     download, no operation, the lock is freed, the record is listed for 24 hours (dms clears
     records of gone archives itself). `rights.denied` on either read frees the
     lock and counts as a refusal of rights.
   * A **frozen** archive is unpacked like any other: dms makes loose parts of its files (objects of
     their own in the archive's rooms, bound by `containerOf`). `frozen` is read for the log only.
     `--work-on-frozen` has no effect in this mode; when it is set, the drone says so at start.
1. **Place.** The drone follows the archive's references upwards (`POST /v1/objects/batch` with
   `references: true`): at each level `container`, and where that is empty `containerOf` (a loose
   part of a frozen archive); with both, `container` wins and a log line says so. The counts come
   from the records of the archives above, found through their end `unpackRecord` and read with
   `GET`: `unpackParts` of each counts against the files limit, `unpackOutcome` `partial` at the
   last one read sends the lock back without a report, and the counts of the whole tree
   (`unpackTreeParts`, `unpackTreeBytes`) are taken from the outermost archive's record only. When
   the walk ends at the depth limit before the outermost archive, the tree counts are unknown and
   left to dms. A record above that is missing or cannot be read counts as no parts, not `partial`.
   An archive with two archives above it is not unpacked (`archive.too_deep`). The names of the
   three ends are settings of `UnpackConfig`: `container_end` (`container`), `container_of_end`
   (`containerOf`) and `record_end` (`unpackRecord`).
2. **Extract** in a child process (below), after the download is checked against `content.sha256`
   as read (a download answering `404 object.not_found` naming the archive or the record is gone,
   as on the parts operation: nothing sent, the lock freed; with the record's and the archive's
   reads answering so (their rest unchanged) it counts towards the safeguard for an account that
   sees nothing, 20 different records in a row);
   when it differs, the content changed in between; the lock is freed without an
   operation (infrastructure). Three times in a row on the same record lists it for 4 hours, with
   a log line that names its size; any other ending of a job on the record starts the count again.
3. **Parts** go in groups of at most `--batch` (default and maximum 50) through `--parts-op`
   (default `dms:addParts`): `{id, parts: [{ticket, mediaType, path, size, sha256}], tool,
   toolVersion, contentHash}`. **Only missing parts are uploaded** (dms 0.6.0-alpha.5): each group
   first goes as a query, entries without `ticket` (`{path, sha256, size, mediaType}`), under a
   key of its own (`ask` instead of `parts`); a query creates and deletes no part (on a record still
   on earlier content it resets the record and opens a new run, as an upload does). The answer names
   each path `{path, id, kept: true}` (the archive has these bytes there: the id goes into the
   table of contents, nothing is uploaded) or `{path, needsUpload: true}`; only those files are
   uploaded, after the answer, and go in a second call with their tickets. A path the answer
   leaves out is uploaded too, and ids for paths not asked for are ignored. A file without a hash
   is never asked for, only uploaded. An answer `partsMore: true` to a query repeats it under a new
   key, as for uploads.
   `dms.duplicate_part` on a query counts the named parts as there and asks for the rest. An older
   dms refuses a query with `400 dms.bad_params`, `param` `ticket`, and writes nothing: from then
   on, for the process's life, every file is uploaded as before; the drone logs once which way it
   works. That choice holds until the drone restarts: **restart the unpacker after an upgrade of
   dms** to use the queries. A part confirmed by a query counts only under the lock of its query
   and this `contentHash`; another drone taking the archive over asks anew. A record unpacked again after an
   interruption (below) asks anew too. `contentHash` is `sha256:<lowercase hex>`, the archive's
   `content.sha256` as the object's metadata gave it when the record was taken (dms 0.6 requires
   it in both operations and checks it against the archive and against the content the record's
   work is on; dms 0.5 takes it as an option). `sha256` of a part is the bare lowercase hex hash of
   its bytes, which the upload was checked against; dms 0.5 ignores it. dms 0.6 keeps a part of an
   earlier run (earlier content of the archive) with the same path and hash (`kept: true`, its id
   goes into the table of contents; the ticket uploaded for it was not taken and is logged as
   forgotten) and replaces one with other bytes (`replaced`); both are
   logged. An answer `{id, partsDeleted, partsMore: true}` deleted up to 50 parts of an earlier run
   and took nothing else: the same call goes again at once, with the same tickets, under a new key,
   until an answer without `partsMore` (at most 400 calls, then the lock goes back). A missing
   `partsMore`, `kept` or `replaced` (dms 0.5) reads as none. Parts that exist already (`409 dms.duplicate_part`, `params.existing`) are left
   out and the rest sent again with their tickets; the tickets of the left-out parts are forgotten
   with a log line each. `version.changed`, `order.retry` and `tenant.busy` are repeated
   under the same lock. New content (`dms.content_changed`, or from dms 0.6.0-alpha.5 the answer
   `done: "content_changed"`, here or on the finish) gives the lock
   back without a report and without a pause (it is no infrastructure error and not counted as
   one): the new content comes again; three times in a row on the same record
   list it for 4 hours, as for the renderers; a settled outcome in between (done, gone, resting)
   starts the count again. `done: "archive_waiting"` (a stale archive inside one that is not
   finished, reset by dms) settles like any other `done`: nothing reported, the record rests.
   An empty list of parts is never sent: an archive without files is finished as `empty`.
   `ticket.invalid` ends the attempt as infrastructure; twice in a row lists the record, on 20
   records in a row the drone stops. `object.frozen` (not given by dms 0.5) lists the record.
   `dms.outermost_not_unpacked` is waited for like `dms.archive_waiting`.
   `rights.denied` names the likely cause: the profile lacks `derive` on the archive or `write` on
   the record.
4. **Finish** with `--done-op` (default `dms:finishUnpack`): `{id, outcome, tool, toolVersion,
   total, note?, md?, contentHash}`. `ok`, and `skipped` once entries were read, carry
   the table of contents as `md`; names in it are escaped, so they never become links, images or
   HTML. `mdplain` is never sent: dms cuts it from `md` itself. dms 0.6 deletes the parts of
   earlier runs that this run neither kept nor replaced, 50 per call, and answers `{id,
   partsDeleted, partsKept?, partsMore: true}` until the last call: the same finish goes again
   under a new key. The finish therefore does not release the lock itself; the drone holds it
   through the calls and frees it after the last answer.

Answers that end a record at once, on either operation:

| Answer | What the drone does |
|---|---|
| success with `done` (any mark, for example `document_gone`) | nothing more is sent or uploaded; the redo marker is deleted; the lock is freed (a 404 on that is only a log line); the record counts as done, also when the finish said `failed`; with a mark other than `document_gone` the record rests for 10 minutes in memory |
| success with `done: "no_content"` (dms 0.5.4: the archive's contents were removed; dms deleted its unpack marks and the archive left `needsUnpack`) | as `done`, and the record rests for 10 minutes (should the filter still offer it); parts uploaded before stay, and when the same contents come back, dms makes a new mark and answers their parts with `dms.duplicate_part` (left out, as always) |
| `422 dms.not_an_archive` (a repeat after `no_content`) | as `done`; the record rests for 10 minutes |
| `404 object.not_found` whose `params.id` names the archive or the record | settled: the archive is gone; the record rests for 10 minutes, no success. Naming another object, or none, it is handled as before. After 20 different records gone in a row (one gone again and again counts once) with no success or reported failure between, the drone stops: every item answering gone means the account lacks the profile. A gone answer counts as no success (the count of refusals of rights goes on). |
| `422 dms.no_content` (dms before 0.5.4) | as `done` |
| `409 dms.unpack_stale` (old parts of the archive are still to be cleared) | no finish, nothing kept; the lock is freed; the record rests for 10 minutes, in memory only |
| `409 lock.held` (someone else holds the archive) | on the parts operation: the lock is freed and the redo marker stays; on the finish: repeated as any finish that does not get through, then the marker stays; the record rests for 10 minutes, in memory only, and its marker is not tried while it rests |

The tickets of a group that no operation took are forgotten with a log line each. A resting record
counts as an infrastructure error without the usual pause of 10 seconds; when it is offered again,
only its lock is freed.

| Limit | Value |
|---|---|
| files per archive | 1000, less what the archives above made |
| bytes read per archive | 1 GiB |
| bytes per entry | 512 MiB (a larger entry is listed, not read) |
| headers read | 10,000 |
| whole tree of the outermost archive | what is left of dms's 10,000 parts and 4 GiB |
| nesting | at most two archives above |
| child process | 600 s CPU time, 2 GiB address space |

**An interrupted run is never closed.** dms opens a run with its first query or parts operation,
and from then on no longer offers the record. So before that first call the drone keeps a redo marker in `<out>/work/redo.unpack-rec/<record>.json` (named after the record, its
body naming the archive and the content hash, never a ticket); the finish removes it. A run that
ends before its finish (stop, end of runtime, a crash, trouble that passes) sends no finish at
all: a close would delete the parts of earlier content that the run did not reach (dms 0.6). Its
lock is released and the marker stays. Before new work, each round locks every marked record by
id and unpacks its archive again in full: the queries come first, so parts already there are not
uploaded again; then the finish. `lock.held` on that lock (someone else unpacks it) or a gone
record (404) drops the marker, as does any settled end (done, new content, a closed run). Passing
trouble, a stop of the drone (an inactive module, a refused token) and `lock.held` on an operation
keep it; a resting record's marker waits for the rest, others are tried again a minute later at the
earliest, and a stop ends the round of markers; and failures to lock
the record write at most one line per file in 10 minutes. A finish that does not get through is
repeated for some minutes; then the marker stays. A drone's own trouble after parts closes the
run as `failed`, which deletes nothing (`failed` is also a broken archive). A finish refused for
good goes once more without the table of contents, then as a minimal finish with the note
`drone.finish_refused: <reason>` and the outcome `failed`.

Builds 0.3.1 and 0.3.2 kept finishes in `<out>/work/pending.unpack-rec/`. They are never sent:
at start each becomes a redo marker and the file is deleted.

Builds before records kept finishes in `<out>/work/pending.unpack/`, named after the archive. The
drone no longer touches that directory: it locks nothing for those files, sends nothing and deletes
nothing, and names each file in a log line at start. Let the unpack jobs run out before the switch
so that it is empty; for files left there, a clerk clears the archive with `dms:retry` (`what:
"unpack"`) and the operator deletes the files.

### Contract `part` (dms 0.7.0 and later)

`--unpack-contract part` (dms 0.7.0-alpha.1 or later: the `count` of the note
`link.skipped.more` arrives with it, and an older pre-release refuses that note): the state of
the unpacking lies at the archive. dms attaches the work
type `dms:UnpackPending {sha256}` to an archive that is to be unpacked; the named filter
`@dms:unpack` (default with this contract) hands out the archives themselves, locked through the
work type: there is no record to read. A failed attempt goes to the kernel, which counts the
attempts (three) and attaches `dms:UnpackPendingFailure` after the last one or at once for a
final one; the failure is resolved in the kernel's failure list (`retry` or `discard`), not by the
drone. The drone account needs the profile `dms:unpacker` (`write` on `dms:UnpackPending`,
`derive` on the archive). At start the drone checks `GET /v1/version` as for `--fail-with
kernel` (kernel 0.13.0 or later, else exit code 3); `--fail-with module` is refused, `--fail-type`
defaults to `dms:UnpackPending`. With `--unpack-transaction` each archive is stored in one
explicit transaction of the kernel ([below](#in-one-transaction)).

**Upgrade order.** Upgrade dms to 0.7.0 first, then switch the unpacker to `part` (the drone
manifest of this release proposes `unpackContract: "part"`). While `dms:upgradeStock` moves the
open work from records to the work type, pause the unpacker (`paused` in its entry, see
[Configuration from the core](#configuration-from-the-core)): a drone on `record` finds no
records left, a drone on `part` would race the move.

**All or nothing.** Without a transaction (the default) each call of dms is an order of its own,
so the drone checks the whole package before it stores anything. Per archive, under its lock:

1. **Read** `GET /v1/objects/{id}`: the `sha256` of the part type `dms:UnpackPending` must equal
   `content.sha256`; `sha256:<lowercase hex>` of it is the `contentHash` of every call. No work
   type (unpacked meanwhile, a filter that lags behind): nothing is sent, the archive rests for
   10 minutes. A work type without content: one `finishUnpack` (`outcome: "empty"`, no `md`), which
   dms answers `done: "no_content"`, detaching the work type itself. While a failure is open dms
   keeps the work type and answers otherwise (`dms.failure_open`): the archive rests; any other
   answer is logged as unexpected and goes to the kernel as a failure without `final`
   (`unpack.unexpected_answer`; the log names the operation and the missing
   `done: "no_content"`), so the kernel counts it and ends the work after its retries. Content whose
   `sha256` is malformed is a failure without `final` (`unpack.bad_work`). A work type on other content
   than the archive has: new content, handled as `dms.content_changed` below. A read refused
   (other than 404) is a failure without `final` (`unpack.read_refused`).
2. **Pre-check** in the work directory, before any call to dms. The download stops at the disk
   limit; the bytes downloaded (not the size the object names) count against it. Content with
   another hash than the work names is a failure without `final` (`archive.hash_mismatch`;
   nothing is stored yet). A download answering `404 object.not_found` naming the archive
   (kernel 0.13.0-alpha.4: also for an archive the account cannot see at all; one it sees without
   the content right answers `rights.denied`) is gone: nothing is reported, no transaction is
   begun, the lock is freed, the archive rests; without the id, or naming another object, it
   stays `unpack.read_refused`. This, the archive's read answering so (its rest unchanged) and the
   gone answers of dms count towards the safeguard for an account that sees nothing (20
   different archives in a row). The child reads the whole package within the operator's limits per
   package (below). Every business error of the package goes to the kernel as `POST
   /v1/objects/{id}/fail {type: "dms:UnpackPending", message, final: true, tool: "i3cm-unpack",
   toolVersion, log}` and nothing is stored:

   | Code (the message starts with it) | Cause |
   |---|---|
   | `archive.too_large` | "too large for this unpacker": over an operator limit (disk, files, entries, one file, CPU time, memory: the message names only the one exceeded), or one file the core refuses (`upload.too_large`) |
   | `archive.encrypted` | an encrypted entry, or an encrypted 7z |
   | `archive.unknown_method` | an entry packed with a method this unpacker does not read (PPMd, BZip2, …) |
   | `archive.damaged` | a damaged entry (its checksum, a broken block) or a damaged archive |
   | `archive.unsupported` | a format this unpacker does not read (RAR, bzip2, xz, not an archive at all) |
   | `unpack.crashed` | the reading child ended abnormally (a parser fault) |

   What dms's filter offers is an archive: a document or program in ZIP form (OOXML, ODF, EPUB,
   JAR) stored as `application/zip` is unpacked like any ZIP (the `record` contract keeps
   skipping them). The message carries fixed texts and counts only: no entry name, nothing
   the package says about itself (names in a gzip header, a mimetype) and nothing the reading
   child wrote; those go to the `log` (the entries concerned at most 20, the reader's notes).
   Not the package's but counted, without `final`: the child killed from outside (signal 9, the
   machine's OOM killer or an operator: `unpack.killed`) and the child past its wall time
   (`unpack.timeout`). The child at its address space limit (an allocation failed) is
   `archive.too_large` naming the memory limit. The drone's own trouble (the work directory not
   writable, the child not started) gives the lock back without a report; the archive rests for
   10 minutes, twice as long each time in a row (up to 16 times). At its start the drone clears
   what earlier runs left in the work directory (`unpack-*`).
3. **Parts** in groups of at most `--batch` (50) files and `--unpack-group-mib` (2 GiB) bytes
   (a larger file goes alone): the account's staging space in the core (8 GiB) is never filled by
   one drone. Each group is first a query (entries without `ticket`: `{path, sha256, size,
   mediaType}`); only the files answered `needsUpload` are uploaded and go in a second call with
   their tickets (`{ticket, mediaType, path, size, sha256}`). A part kept from an earlier attempt
   (`kept: true`) is never uploaded again. `dms.duplicate_part` refuses the whole call: the named
   parts are taken as stored with their ids and the rest is sent again. On a query (a part with
   other bytes dms keeps, such as a frozen one) each named path also gets a note `{code:
   "part.kept_other_bytes", path, id}` in the finish and a warning in the log; on an upload (a
   part of this run already there) only the warning. Tickets no
   operation took (a refusal, a kept part, an upload that failed in the group) are given back
   (`POST /v1/tickets/release`). `module.timeout` on either call of a group (the kernel's limit
   for module code, 10 s; on slow hosts from some thousand parts of an archive) stored nothing:
   as dms's contract asks, the group goes again in two halves (`3.0`, `3.1`: keys of their own),
   each halved again on another timeout, down to one file; the tickets of the call that timed
   out are used again, those left over released when the attempt ends. The groups after it are
   cut at the size of the first half (the size tried next); after 20 groups through in a row
   that cap doubles, up to `--batch`, but never to the size of a group that timed out in the
   attempt (at most one below it), so a size that failed is not tried again. Every timeout
   counts towards the bound below, also one after a step up. A group of one file that times out, or a 17th
   timeout in one attempt, is a failure without `final` (`module.timeout`), as before. `partsMore`
   repeats the call under a new key. An archive among
   the files is a part like any other file: dms gives it a work type of its own, and it is
   unpacked as its own archive later; nothing waits for the outer one. Before every call to dms
   the drone checks that its lock still holds (a refused refresh) and that it is not stopping;
   either way the lock goes back without a report.
4. **Finish** `{id, contentHash, outcome: "ok" | "empty", tool, toolVersion, total, md?,
   notes?}` once every file has a part (checked per file): `ok` with the table of contents as
   `md`; `empty` for an archive without files. An input of zero blocks only (1 KiB to 1 MiB,
   plain or gzipped) is read as an empty tar and finishes `empty` with the note `{code:
   "archive.zero_blocks"}`. Links and other non-files are no parts: each is a
   note `{code: "link.skipped", path}`; when more than fit in 100 notes, the last is `{code:
   "link.skipped.more", count}` without a path. `partsMore` repeats the finish; the lock goes
   after the last answer. Since dms 0.7.0-alpha.11 the finish of a large archive goes over
   several calls: an answer `{id, more: true, next, counted}` (dms counts 5,000 parts per call,
   2,000 from 0.7.0-alpha.26 on, 1,000 from 0.7.0-alpha.28 on) asks for the same finish again with `next` set to the answer's
   `next`, unchanged, until an answer without `more`; no `addParts` goes between them, and a
   repeat after a lost answer goes under the same key. From dms 0.7.0-alpha.28 on, for more than
   500 parts: counting calls of 1,000 parts each; the call that ends the count writes nothing
   and answers `more` with a `next` that carries `counted: true`; the call with that `next`
   writes the log, `md` and the deletions and answers `more` with a `next` that carries
   `close: true` (and `at`, `parts`, `bytes`); the call after it, the close, with that `next`
   unchanged, only detaches the work type (after it the kernel checks all parts: the expensive
   call). 10,000 parts take 12 calls (10 counting, the log, the close), well within the drone's
   cap of `ceil(files / 500) + 4` (24). dms 0.7.0-alpha.26 and alpha.27 counted 2,000 parts a call
   and wrote the log in the call that ended the count (six calls for 10,000). Every `next` goes
   back unchanged; the drone reads only its `close` and `counted` flags, and the answer's
   `counted` (the parts counted so far). Each call is logged with its time
   (`finishUnpack step 3: counted 6000, 1.2 s`). Another call goes as long as `counted` grew
   since the call before (or the answer names none, or its `next` carries `counted: true`: the
   end of the count, where on a page boundary `counted` stays), plus at most two answers with `close`, and
   never more than `ceil(files / 500) + 4` calls; beyond that a failure without `final`
   (`unpack.interrupted`). `dms.unpack_closed` on the close itself (the call that carried
   `next.close`), outside a transaction, is the finish's success: the close went through and
   its answer was lost. One line in the log, the archive counts as unpacked, with the parts and
   bytes the close named. On any other call, or inside a transaction, it stays the refusal in
   the table below. A `next` refused with `dms.bad_params` (`param: "next"`: not of the
   archive's current content) starts the finish again once without it; refused a second time,
   a failure without `final` (`unpack.interrupted`). `module.timeout` on the last call (from dms
   0.7.0-alpha.26 on, as watched, the call after an answer with `close`; before, or with a
   version not known, also the one that takes the rest of the count: with no `next` for up to
   5,000 parts, else the step after the last `counted`) of an archive past dms's hard limit (10,000 parts from dms 0.7.0-alpha.14
   on, 25,000 for alpha.11 to alpha.13 and a version not known; let through only by an
   `unpackMaxParts` set higher; the version of dms is watched also then) is a final `archive.too_large` (dms contract 9.4: the detach
   checks every part, and every repeat fails the same way). Within the limit, and on a counting
   call before it, a `module.timeout` stays a passing failure the kernel counts. The drone warns
   at start when `unpackMaxParts` is set above 10,000 against dms 0.7.0-alpha.11 or later
   (beyond dms's contract, works only on small tenants), and again above 25,000.
   The drone never reads `count.partial` (gone since dms 0.7.0-alpha.11). The HTTP client waits
   600 s for every call (the last one took 33 s at 30,000 parts). An older dms answers in one
   call, as before. A finish refused with
   `dms.unpack_payload` goes once more without the table of contents. Empty folders are not
   listed (the table lists files and links).

**After the first call to dms** (the first query) only passing failures can come: a time-out,
a lost connection, a busy core. They go to the kernel without `final` (message
`unpack.interrupted: …`, or the refusal's id), which counts the attempt and offers the archive
again after its waiting time. A drone that dies in between leaves its lock to run out, which
the kernel counts as an attempt as well. **No redo marker is kept**: dms offers the archive again
as long as it carries the work type, and the next attempt queries first, so the parts stored
before are confirmed (`kept`), not uploaded again; `finishUnpack` deletes the parts of earlier
content that were neither kept nor replaced. After a lost answer the `fail` itself goes once more
only on a kernel that honours its `Idempotency-Key` (see
[Failures to the kernel](#failures-to-the-kernel)).

Answers on either operation:

| Answer | What the drone does |
|---|---|
| success with `done` (`document_gone`, `no_content`) | nothing more is sent; the lock is freed; with a mark other than `document_gone` the archive rests for 10 minutes |
| `404 object.not_found` whose `params.id` names the archive (dms 0.7.0-alpha.10: a deleted archive always answers so, never `done: "document_gone"`) | settled: the archive is gone; the lock is freed, nothing is reported, the archive rests for 10 minutes. Naming another object, or none: as "anything else". After 20 different archives gone in a row (one gone again and again counts once) with no success or reported failure between, the drone stops: every item answering gone means the account lacks the profile. A gone answer counts as no success (the count of refusals of rights goes on). |
| `409 dms.content_changed` | the lock is freed without a report; the archive comes again with the new hash; three in a row list it for 4 hours |
| `409 dms.unpack_closed`, `409 dms.failure_open` | nothing more is sent; done; the archive rests for 10 minutes. Exception: `dms.unpack_closed` on the finish's close call outside a transaction is the finish's success (see the finish above) |
| `409 lock.held` (another holder write-locks a whole above, an outer archive being written) | not counted: the lock is freed without a report, the archive rests until that lock expires (`params.expires`, 1 to 60 minutes) |
| `lock.expired`, `lock.unknown`, a refresh refused | nothing is reported (the kernel counts an expired lock) |
| `409 upload.staging_full`, `ticket.too_many` on an upload | not counted: tickets of the group given back, the lock freed, the archive rests 30 minutes; the third time in a row for the same archive it is reported without `final` (`upload.staging_full`) |
| `422 dms.not_an_archive` | a final failure to the kernel (`unpack.not_an_archive`: only new content changes it, and new content resets the work), the lock is freed; nothing on the skip list |
| `422 dms.too_deep`, `422 dms.container_chain` (the chain of archives above runs in a circle), `422 dms.nesting_limit` (32 or more archives above, or parts deeper than 32 levels to replace; dms 0.7.0-alpha.7), `413 upload.too_large` | a final failure to the kernel |
| `404 rights.denied`, 403 | for this archive only (it may lie in a room the drone may not write besides one it may): nothing is reported, the lock is freed, the archive rests 10 minutes (in memory); after 20 different archives refused so with no success or reported failure between, the drone stops (exit code 3): the account lacks the profile (`dms:unpacker`). Known limit: each refused archive is logged with the missing rights every time it comes again; a room the drone may not write that holds 20 or more pending archives still stops it, while a missing right on fewer pending archives shows only in the log. The unpacker takes the next archive at once, without a pause |
| `400 dms.bad_params`, `422 dms.unpack_outcome`, `422 dms.unpack_payload` (after the second finish), `dms.md_inline_image` | after parts were sent a failure without `final` for this archive (so it ends after three), then the drone stops |
| `ticket.invalid` | passing; on 20 archives in a row the drone stops |
| anything else | passing: a failure without `final` to the kernel |

**Operator limits per package** (flags, or settings of the drone account; generous defaults,
raise them for a really large package):

| Flag | Setting | Default | Meaning |
|---|---|---|---|
| `--unpack-disk-gib N` | `unpackDiskGiB` | 50 | bytes in the work directory: the archive and all it unpacks to |
| `--unpack-files N` | `unpackFiles` | 100,000 | files in one package (headers read: four times that, at least 10,000) |
| `--unpack-max-entry-gib N` | `unpackMaxEntryGiB` | 8 | one file at most (1 to 16; the account's staging space in the core is 8 GiB) |
| `--unpack-group-mib N` | `unpackGroupMiB` | 2048 | bytes uploaded per group at most (1 to 8192) |
| `--unpack-memory-mib N` | `unpackMemoryMiB` | 4096 | address space of the reading child: the virtual memory it may map, not the memory it uses; a reader that maps more fails with `archive.too_large` |
| `--unpack-cpu-minutes N` | `unpackCpuMinutes` | 60 | CPU time of the reading child (wall time: twice that plus 10 s) |
| `--unpack-max-parts N` | `unpackMaxParts` | 1000 with dms older than 0.7.0-alpha.11 (or a version not known), else 10,000 (dms's contract, section 9.4 of dms 0.7.0-alpha.14, with and without a transaction; 25,000 files ran into `module.timeout` in `dms:checkArchives` on a filled tenant) | files per archive at most; more is a final `archive.too_large` before the first `addParts`. dms before 0.7.0-alpha.11 runs out of the kernel's `module.timeout` (10 s) in `finishUnpack` from about 1,500 parts (D-27). The drone reads the version of dms at start (`GET /v1/modules`; not answered: up to four times, 5, 10 and 20 s apart), logs the limit it takes, and reads it again every 10 minutes, so an update of dms during the run is noticed. dms listed without a version counts as older. While the version is not read (no answer, or dms not listed; a version known before stays), an archive over the default is read for again at once and, still not answered, rests 10 minutes without any report: the default never leads to a final failure then. An archive refused this way needs a `dms:retry` (or `retry` in the kernel's failure list) after dms is updated |

One file at most `unpackMaxEntryGiB` (or less when less disk is left). The reading stays in its
child process with these limits on CPU time, address space and file size; the nesting depth is
dms's and the kernel's (no limit of the drone).

#### In one transaction

`--unpack-transaction off|on|auto` (setting `unpackTransaction`, default `off`) runs the parts
and the finish of each archive inside one explicit transaction of the kernel (kernel
0.13.0-alpha.2 and later: module operations join a transaction by route, `POST
/v1/modules/{name}/ops/{op}?transaction=<id>`, feature `module-transactions`). Nothing of an
attempt becomes valid before the transaction's end; a failed attempt is rolled back, so a retry
starts from the state before the attempt and the kernel counts the attempt. dms's calls are the
same (dms drone contract 9.2); the drone account needs no other right. `on` with a kernel that
does not list `module-transactions` ends the drone with exit code 3; `auto` takes transactions
when the kernel lists the feature and `GET /v1/modules` names dms 0.7.0-alpha.9 or later
(semantic-version order: `0.7.0-alpha.8` is older, `0.7.0` newer), and says at start why not
otherwise. With kernel 0.13.0-beta.4.1 or later an archive of 10,000 files goes through inside
one transaction (tested at run time); before it the kernel limited the end of a transaction to
300 s in all, so large archives needed `--unpack-transaction off` (dms's advice to unpack
archives of more than about 3,000 files without a transaction applies only to those kernels).
The drone's default stays `off`. `auto` is decided once, at start, from the version read then (asked again while not
answered): a version not read at start means no transactions for the whole run, even when a
later reading (for the limit of parts) finds a dms that fits; restart the drone, or set `on`.

| Step | What the drone does |
|---|---|
| read, pre-check | as above, outside any transaction (download and reading do not use the transaction's deadline). An archive with more files than one transaction takes (10,000, dms contract 9.4: the work at the end grows with the parts) is unpacked without a transaction (the path above); a transaction noted for the archive by an earlier attempt is settled first on either path. One with more than `--unpack-max-parts` (by default 1000 with dms before 0.7.0-alpha.11, whose `finishUnpack` runs out of time from about 1,500 parts), is a final `archive.too_large` before anything is sent (while the version of dms is not read, the archive rests instead, without a begin); such an archive needs a `dms:retry` after the dms update. The version read at start also decides `auto` |
| begin | `POST /v1/transactions {"ttl": <--unpack-tx-minutes × 60>, "expect": {"<archive>": <_version>}}`, sent once (the kernel takes no `Idempotency-Key` there yet) and waiting at most 60 s; a tenant whose limit is lower answers `tx.bad_ttl`, and its `max` is taken. The id is noted in the drone's registry (for a stop) and in `<out>/work/tx-open/<id>` (for a crash). The transaction takes no locks of its own: the lock by filter stays the drone's and goes with every call (`I3cm-Lock`, never released by a call) |
| parts, finish | as above, each call with `?transaction=<id>`; the idempotency keys hold the transaction's id. A group's files stay on disk until the end (a new round needs them). A ticket belongs to the transaction from its first use: a call with tickets whose answer was lost is not sent again by the drone; its entries are asked again as a query (without tickets), and what still needs an upload gets a new one; so is a call answered `idempotency.in_progress` (the same key still running) |
| end | `POST /v1/transactions/{id}/end`, each sent once; its answer is waited for until the transaction's deadline plus 30 s, at least 300 s. The deadline is the later of the one the begin named and the begin's own time plus the deadline the kernel took (the clocks may differ), the named one at most a minute past the deadline taken; when the begin named no deadline, the begin's time plus the deadline taken. The end of thousands of objects takes minutes on a slow host (9 to 15 minutes for 10,001 objects in a test), and dms does the finish's work there (up to 300 s by its contract 9.4). Only the read of the answer is bounded (connecting: 10 s), and not by `--max-minutes`, so a run can last up to a transaction's deadline longer: a connection dropped before the answer makes the kernel abort the end while the transaction stays `ending` until its deadline. A stop or restart during the end drops it as well; the archive then rests up to that deadline; a `module.timeout` on `finishUnpack` is rolled back first, then handled as without a transaction (final `archive.too_large` only on the last call of an archive past dms's limit of 25,000, else passing); an answer lost while the state reads `ending` is not sent again, the state is read until it settles (`committed`: done): the parts, the log and the detached work type become valid at once. A lock the end ran into (`order.retry`, the transaction stays open) is sent again; a lost answer is settled by reading the transaction: `committed` is done, `open` and `ending` go on (at most 10 ends). One still `ending` after that is read every 5 s until it settles, at most until the transaction's deadline (a stop ends the wait). Then the lock by filter is released |
| any other way out | `POST /v1/transactions/{id}/rollback`, up to four times within about 7 s while it is not decided. The answer counts by the state the kernel names: rolled back, `aborted` or unknown to the kernel is rolled back; `committed` is done after all (an end whose answer was lost); `ending`, another state or no answer leaves the outcome unknown (below). Only a transaction rolled back leads to the outcome below; its note is deleted, and the tickets it held are valid again and used in the next round (else released when the attempt ends) |

What a transaction changes in the outcomes of the table above:

| Case | What happens |
|---|---|
| a refusal of dms inside the transaction (any but `lock.held`, `order.retry`, `tenant.busy`, `value.reserved`, and `module.timeout` of `addParts` below) | the kernel aborted the transaction; rolled back, then as in the table above (final, passing, stop) |
| `module.timeout` of `dms:addParts`, a query or a call with tickets (on slow hosts from some thousand parts: the kernel discards the transaction, `aborted`, cause `rejected`) | rolled back, then the same attempt goes on without a transaction ([fallback](#fallback-without-a-transaction)); no failure is booked for the transaction |
| `409 object.referenced` at the end (kernel 0.13.0-beta.3: an old part of the archive lies in a folder of dms, which dms does not see inside the transaction; the answer carries `blockers: []`, `more_hidden: true`), also when read from the state of a transaction aborted so | with dms 0.7.0-alpha.25 or later (the version the drone watches): rolled back, then the same attempt goes on without a transaction ([fallback](#fallback-without-a-transaction)), where dms keeps the part and names it in `referenced`. With an older dms, or a version not read: as before, a failure without `final` (`object.referenced`), with a line in the log to set `--unpack-transaction off` for such archives or update dms |
| `dms.duplicate_part` on a query (a kept part with other bytes, such as a frozen one) | the refusal aborted the transaction: a new transaction without those paths, each noted `part.kept_other_bytes` in the finish. The paths are noted in `<out>/work/tx-kept/` per archive and content, so the next round and the next attempt leave them out (the next attempt first reads each part again: one gone or no longer frozen is dropped from the note and asked for as any other path); at most five transactions per attempt, then a failure without `final`, `unpack.interrupted` (the next attempt goes on from what was learnt) |
| `dms.unpack_payload` on the finish with the table of contents | the refusal aborted the transaction: a new transaction whose finish goes without `md` (as the second finish outside a transaction) |
| `lock.held` from a call inside the transaction, someone else's | rolled back, not counted, the archive rests until `params.expires` (1 to 60 minutes; the log names the holder) |
| `lock.held` naming the drone's own account (the holder of the lock `GET /v1/objects/{id}/locks` marks `mine`) | rolled back; when the account has another transaction open (one noted in `<out>/work/tx-open/`, or any `GET /v1/transactions?state=open` lists), that one may hold it: not counted, the archive rests as for someone else's lock. Otherwise nothing is reported and the drone stops: the kernel does not take the lock by filter inside the transaction; set `unpackTransaction` off |
| `tx.expired` (the transaction's deadline, the tenant's limit) | a failure without `final`, `unpack.timeout` |
| `tx.too_large` (more objects than one transaction of the tenant takes) | a final failure, `archive.too_large`: the archive is in the failure list at once, where the administrator raises the tenant's limit (or switches the unpacker to `off`) and retries |
| the end refused otherwise (a transaction hook of dms, `version.changed`, `integrity.violated`) | the transaction is aborted; a failure without `final` with the refusal's id |
| the transaction ended under the drone otherwise (`tx.not_open`, `tx.not_found`: an administrator aborted it) | a failure without `final`, `unpack.interrupted` |
| `tx.unsupported` (dms writes something a transaction cannot hold) | a failure without `final` for this archive, then the drone stops: set `unpackTransaction` off |
| `tx.too_many` at the begin (16 open transactions per account) | not counted: the lock goes back, the archive rests 5 minutes |
| the begin refused for lack of rights (`404 rights.denied`, 403) | as `rights.denied` on a call to dms above: this archive rests 10 minutes, 20 different ones in a row stop the drone |
| the begin refused or not answered in a later round | not counted: the earlier rounds were rolled back and nothing of this one is stored; the lock goes back |
| the answer of the begin lost | the drone reads `GET /v1/transactions?state=open` and rolls back the one open transaction no part of it holds that was created within 2 minutes of the begin, with the deadline asked for, and not by module code; two or more such (another drone on the same account) are left to their deadlines. Not counted: the lock goes back |
| the outcome unknown (the end still `ending` or not answered within its 2 minutes, the rollback not answered) | nothing is reported (the attempt may become valid), the lock goes back, the archive rests for the transaction's deadline and a minute; the note in `<out>/work/tx-open/` stays, with the tickets the transaction may hold beside it (`<id>.tickets`). The next pick of the archive and the next start settle it first: rolled back or aborted, its tickets are released; committed, the note and the archive's kept paths go; still undecided, the archive rests again. Otherwise the kernel's deadline ends it |
| a stop (SIGTERM, SIGINT) | nothing new begins; the stop rolls back the open transaction within its 5 s beside the releases of the locks, nothing is reported; a stop seen before the end rolls back instead of ending. The stop's log line counts transactions rolled back apart from those found committed or still ending; one not answered in time is left to its deadline |
| a crash, a kill | the lock by filter expires (the kernel counts the attempt), the transaction ends at its deadline; the next start of the drone rolls back what `<out>/work/tx-open/` names first (one found committed or ending is left as it is). A transaction is not resumed |

**Known limits.** `begin` takes no `Idempotency-Key` in kernel 0.13.0-alpha.4 and earlier: a lost
answer is matched by time and deadline only, so a drone shares its account with no other drone
that unpacks in transactions. The kernel client repeats a call whose connection broke (with the
same `Idempotency-Key`) before the drone sees the lost answer; the drone itself does not repeat a
call with tickets inside a transaction. The pre-check counts files, not the objects dms writes for
them: an archive under the limit that still meets `tx.too_large` is a final failure as above.
A finish in steps (dms 0.7.0-alpha.11, `more` and `next`) goes inside the transaction, every
call of it, before the end; a `next` refused (`dms.bad_params`) aborted the transaction, so it is
rolled back and a new round, not counted, finishes from the start without `next`. Since 0.7.4
only once per attempt: a `next` refused again in the same attempt rolls that transaction back
too, then the attempt fails without `final` (`unpack.interrupted`, counted), with nothing of it
visible; there is no fallback without a transaction for it, since that path meets the same
refusal after its parts are stored. The next attempt begins a transaction again; a stop that rolls a transaction back drops its note in
`<out>/work/tx-open/`, so the next start does not ask for it again.

##### Fallback without a transaction

Two reasons for which the kernel discards a transaction do not come up on the path without one:
`module.timeout` of `dms:addParts` (there a smaller group is sent instead) and `object.referenced`
at the end (there dms keeps the referenced part, from dms 0.7.0-alpha.25 on; with an older dms
or a version not read this one does not fall back). A `next` of the finish refused is not one
of them: the path without a transaction meets it as well, so it costs at most one new round
inside the transaction (above), never a fallback. For the two (since 0.7.2) the drone does not
book a failed attempt; it unpacks the same archive in the same attempt, under the same lock, on
the path without a transaction, and logs one line naming the reason and the fallback
(`unpack: <id>: dms:addParts: module.timeout: the kernel discarded the transaction, which is
rolled back; this attempt goes on without a transaction`).

- **Only after a confirmed rollback.** The transaction is rolled back first (as for any other
  way out); only a state of rolled back, `aborted` or unknown to the kernel leads to the
  fallback. An outcome not known (`ending`, the rollback not answered) never falls back, since
  the transaction may still become valid: it is handled as before (nothing reported, the note
  and its tickets stay, the archive rests). A transaction the kernel no longer knows is safe to
  fall back from as well: nothing of it is valid, and the path without a transaction asks dms
  first (the query) for each group, so whatever is there is taken as stored, never written
  twice.
- **Tickets.** The registry entry and the note in `<out>/work/tx-open/` go with the rollback, as
  for a new round. The tickets the transaction held, and those no call took, are valid again
  and used first by the groups without a transaction (no new upload); those left over are
  released when the attempt ends. After a `module.timeout` the groups start at half of
  `--batch` (the size that timed out inside), with the cap above.
- **Keys.** Inside a transaction every idempotency key holds the transaction's id; without one
  it does not, so no key of the fallback can meet one of the discarded transaction (and the lock
  is new with each attempt).
- **What was learnt.** Paths dms keeps with other bytes, learnt inside the transaction, are not
  asked again and keep their notes in the finish, in this attempt and in later ones (they are
  noted in `<out>/work/tx-kept/` and read again, as for a transaction); a table of contents
  refused inside the transaction stays left out in this attempt. A group's files are still on
  disk (the transaction keeps them until its end).
- **Afterwards.** The rest is the path without a transaction, with its own handling: if it
  fails too, the attempt ends as it would there (for example a failure without `final`). The
  fallback is noted in `<out>/work/tx-kept/` per archive and content, so later attempts on that
  content (also after a restart) go without a transaction at once. A note after
  `object.referenced` holds as long as the content; one after `module.timeout` holds 24 hours
  (the host may be faster or quieter then), after which a transaction is tried again; a start
  deletes those that ran out, and those without a limit once they are older than 90 days (the
  archive may be gone without the drone seeing it again). A fallback with a stop already
  pending sends nothing more and notes nothing. Both notes of an archive (the fallback and its kept paths) go
  when the archive is through (with or without a transaction) or settled for good: gone,
  closed, without a work type, a final failure, or new content (which tries a transaction
  again).
- Other reasons (`tx.expired`, `tx.too_large`, any other refusal, the refusals a new round
  avoids) are unchanged; so is a `module.timeout` of `finishUnpack` (rolled back, then as
  without a transaction).

Without a transaction the archive's parts become valid group by group: should that attempt break
off, some parts are visible before the archive is through, as on the path without a transaction
in general.

## E-invoice mode

`--mode einvoice` (setting `mode: einvoice`, rights by the e-invoice seat or a profile with a room,
see [manifest.md](../operator/manifest.md)) reads e-invoices
for dms 0.7.0-alpha.15 and later, after section 10 of dms's drone contract. The drone needs kernel 0.13.0 or later (the
kernel's `fail`). It reads the version of dms at start: a dms known to be older (or one that
names no version) is refused with a line, and the drone ends with exit code 3. A version not read
at start is asked for again every 30 seconds; no work is taken until it is read. It is read again
every 10 minutes, and a dms found older then stops the drone the same way.

**Taking work.** Each round locks one document of the named filter `@dms:einvoice`
(`POST /v1/locks` with `"filter": "@dms:einvoice"`), kept alive while it is read; more only to
pass over documents on the skip list, which are released at once. Without work the drone waits
for events of the filter (or of `--events-filter`).

**One document.**

1. `GET /v1/objects/<id>`. The hash of the work is `sha256:` and the `einvoiceSha256` of the
   document's `dms:EInvoicePending`; it is the `contentHash` of the finish. A document without the
   work type is settled (a filter that lags behind); one whose content names another hash than
   the work is released and rests 60 seconds on the skip list (three times in a row: for the
   skip list's usual time), and comes again with the new content. A document without content gets one finish
   (outcome `none`), which dms answers with `done: "no_content"`.
2. The content is downloaded, at most 64 MiB (more is a final `einvoice.too_large` at the kernel,
   before or during the download), and checked against the hash; a mismatch goes to the kernel
   without `final` (`einvoice.hash_mismatch`).
3. The content is read (below), in a child process. With `einvoiceDataType` set
   (`--einvoice-data-type ns:Type`) and an invoice found, its data is written to the
   document as a part of that type, in one order under the drone's lock (`POST /v1/orders` with
   `locks`): `attach`, after a `detach` in the same order when the document has such a part
   already, so nothing of an earlier reading stays (an attribute the invoice does not give is left
   out). New content read as `none` or `failed` takes a part of an earlier reading off (`detach`
   alone, the same way); without the setting nothing is touched. The data follows the type
   `procurement:EInvoiceData` of the procurement module (below), the value to set once that
   module offers it; until then the setting stays empty. The drone's account needs `create` and
   `delete` on the type (procurement's profile `procurement:einvoiceWriter`, at the same rooms as
   the e-invoice reading rights). Without the setting nothing is written and the finish carries
   the note `einvoice.data_not_stored`. A refused write is `einvoice.data_refused` (below); a
   required value refused (`value.required`) is one too, not final, its log naming the attribute.
4. `dms:finishEInvoice` under the lock (`I3cm-Lock`): `{"id", "contentHash", "outcome", "tool":
   "i3cm-einvoice", "toolVersion": <the drone's version>, "notes"?}`, then the lock is released.

**Reading in a child.** The drone starts itself again (`i3cm-drone --extract einvoice`, as the
unpacker's reading child) with limits on CPU time (the reading's 30 seconds plus 5), address
space (2 GiB), file size, open files and processes, hands it the content on standard input and
takes one line of JSON back, whose note codes and paths must be the reader's own fixed ones. A
child still running 10 seconds after its time is killed. How the child ends is the outcome of
that one document; the drone and its lock go on:

| End of the child | Drone |
|---|---|
| its answer | the reading's result (below) |
| out of time (its own deadline, the CPU limit, or killed) | to the kernel, not final: `einvoice.timeout` |
| out of memory (an allocation failed) | to the kernel, final: `einvoice.too_complex` |
| a panic, another signal, no usable answer | to the kernel, not final: `einvoice.read_crashed`; the kernel counts it, so a document that crashes the reader every time ends final after its last attempt |
| stopped with the drone | nothing reported |
| not started (the machine) | nothing reported, the document rests 60 seconds |

**Reading.** The content is XML (`application/xml`, `text/xml`) or a PDF (`application/pdf`;
another media type is taken by its first bytes). An invoice is an XML whose root is a UBL 2.1
`Invoice` or `CreditNote` (XRechnung UBL) or a CII `CrossIndustryInvoice` (XRechnung CII,
ZUGFeRD 2, Factur-X). XML with another root, or that cannot be read far enough to see its root,
is `none` with the note `einvoice.no_invoice`. XML is parsed without a DTD: on an invoice root a
document type declaration is the outcome `failed` with the note `einvoice.dtd`, an entity
reference `einvoice.entity`, other damage `einvoice.invalid` (path `xml`); at most 16 MiB and one
million nodes. In a PDF the drone reads the files of the catalog's `EmbeddedFiles` name
tree and its `AF` array: `factur-x.xml`, `zugferd-invoice.xml` and `xrechnung.xml` first, then any
other embedded `.xml` whose root is one of those. The PDF reader is the drone's own and small: it
finds objects by scanning for `N G obj`, expands object streams, and inflates `FlateDecode`
streams only. It is bounded: nesting of 64, two million elements (objects and their members) in
the whole document, strings of 1 MiB and names of 256 bytes, 500,000 objects, 256 MiB inflated in
all, 32 levels of the name tree, 1000 embedded files, and 30 seconds per reading (the clock read
by bytes scanned and parsed). An object stream whose offsets repeat or do not rise is not taken. An encrypted PDF is `none` with
the note `einvoice.pdf_encrypted`.

**Invoice data.** Every attribute carries the prefix `einvoice`. Amounts and quantities are text
with a point and no thousands separator, a sign allowed (a leading `+` is dropped); amounts of
the document level have two decimals at most; nothing is rounded. Dates are `YYYY-MM-DD`, also
in lists; a date with a zone is not taken. A value is the text of its element (CDATA joined); an
element with a comment, an element or a processing instruction inside is malformed, and so is a
single value given twice (two `PayableAmount`, say). Payment terms left out take all discounts
with them, with a second note at `BT-20`. Integers
(`einvoiceLineCount`, `days`) are JSON integers, decimals strings. Required (a reading without one is `failed`):

| Attribute | Term |
|---|---|
| `einvoiceContentHash` | `sha256:<hex>` of the content read |
| `einvoiceSyntax`, `einvoiceSource` | `ubl` or `cii`; `xml` or `pdf` |
| `einvoiceNumber`, `einvoiceIssueDate`, `einvoiceTypeCode`, `einvoiceCurrency` | BT-1, BT-2, BT-3, BT-5 |
| `einvoiceSellerName` | BT-27 |
| `einvoiceNetAmount`, `einvoiceGrossAmount`, `einvoicePayableAmount` | BT-109, BT-112, BT-115 |
| `einvoiceLineCount` | the number of positions in the invoice |

Optional: `einvoiceBuyerReference` (BT-10), `einvoiceOrderNumber` (BT-13),
`einvoiceDeliveryDate` (BT-72), `einvoicePreceding` (BG-3: `number`, `issueDate`),
`einvoiceSellerVatId` (BT-31), `einvoiceSellerTaxNumber` (BT-32), `einvoiceBuyerName` (BT-44),
`einvoiceBuyerVatId` (BT-48), `einvoiceLineTotal` (BT-106), `einvoiceTaxAmount` (BT-110, in the
invoice's currency), `einvoicePrepaidAmount` (BT-113), `einvoiceRoundingAmount` (BT-114),
`einvoiceTaxes` (BG-23: `category`, `rate`, `base`, `amount`, `reason`), `einvoiceAdjustments`
(BG-20 and BG-21 of the document level: `charge`, `amount`, `category`, `rate`, `reason`),
`einvoiceDueDate` (BT-9), `einvoicePaymentTerms` (BT-20 as written), `einvoiceDiscounts`
(`days`, `percent`, `base`: from XRechnung's lines `#SKONTO#TAGE=…#PROZENT=…#` with an optional
`BASISBETRAG=…#` in BT-20, else from CII's structured discount terms; other text is not
interpreted), `einvoicePaymentMeans` (BT-81), `einvoicePaymentReference` (BT-83),
`einvoicePayeeName` (BT-59), `einvoiceAccounts` (BG-17: `iban` without spaces and otherwise as
given, `holder`, `bic`) and `einvoiceLines` (BG-25 in the invoice's order: `id`, `name`,
`description`, `sellerArticle`, `buyerArticle`, `gtin`, `orderLine`, `quantity`, `unit`, `price`,
`priceBase`, `allowance` and `charge` (the sums of the position's allowances and charges),
`net`, `category`, `rate`). In a list a member's absent values are left out.

An optional value that is malformed is left out with the note `einvoice.value_left_out` and its
term as the path, and the reading stays `found`. A list with a member that lacks a required value
of its own (or with more than 200 members) is left out as a whole, with the note at the list's
term; so is the list of positions when one position cannot be read, or when a position's
`priceBase`, an allowance or a charge (BG-27, BG-28) is given but cannot be read (without it the
price would be wrong); its other optional members go alone. `einvoiceSellerTaxNumber` is the
seller's tax scheme `FC`, else the first scheme other than `VAT` (one without an id counts as
none; CII: `schemeID="FC"`). `einvoicePaymentMeans` is written only when all payment means name
the same code, else it is left out with a note; `einvoicePaymentReference` is the first payment
means'; the accounts come from all of them. Up to 2000 positions are
written; with more, `einvoiceLines` is left out as a whole (never a part), `einvoiceLineCount`
names the true number, and the note `einvoice.lines_left_out` (path `BG-25`) counts them. The
same happens when the positions would make the reading child's answer larger than 24 MiB. An
invoice without positions is `found` with the note `einvoice.value_left_out` at `BG-25` and
`einvoiceLineCount` 0. The drone
checks the structure only, not the rules of EN 16931.

| Result of the reading | Drone |
|---|---|
| an invoice whose required values can be read | data written (or `einvoice.data_not_stored`), `found`, with notes of what was left out |
| no invoice (XML of another kind, a PDF without one) | `none`, note `einvoice.none` (with `einvoice.no_invoice` for XML content, and `einvoice.attachment_skipped` with a count for embedded XML that was no invoice) |
| an invoice that cannot be read | `failed`, notes `einvoice.invalid` with the business term of EN 16931 of a required value that is missing or malformed (`BT-1`, `BT-2`, `BT-3`, `BT-5`, `BT-27`, `BT-109`, `BT-112`, `BT-115`), then `einvoice.value_left_out` for optional values left out, each with a `count`; a file under an invoice's name that is no invoice `pdf.root`; a DTD, an entity, too large (`einvoice.too_large`, path `xml`, `xml.nodes` or `pdf.attachment`) |
| a PDF beyond the reader's bounds, or the child out of memory | to the kernel, final: `einvoice.too_complex` |
| the time ran out | to the kernel, not final: `einvoice.timeout` |

Notes never carry a name or a value of the document, only fixed codes, paths and counts; at
most 100.

**Answers of `finishEInvoice`** (contract 10.3):

| Error | Drone |
|---|---|
| `object.not_found` (404) | gone: lock released, nothing reported; counts towards the stop after 20 different documents gone in a row |
| `dms.einvoice_closed` (409) | done: lock released, nothing reported |
| `dms.content_changed` (409) | lock released, nothing reported; the document comes again with the new hash |
| `dms.failure_open` (409) | lock released, nothing reported; the document rests |
| `rights.denied` (404), 403 | for this document only (it may lie in a room the drone may not write besides one it may): lock released, nothing reported, the document rests 10 minutes (in memory); the log line names what is missing, `write` on `dms:EInvoicePending` (the e-invoice seat at the channel room, or `dms:readsEInvoices`, under dms 0.7 `dms:einvoiceReader`, with a room). After 20 different documents refused so with no success or reported failure between, the drone stops (exit code 3). Known limit: each refused document is logged with the missing rights every time it comes again; a room the drone may not write that holds 20 or more pending documents still stops it, while a missing right on fewer pending documents shows only in the log. After such a refusal the loop pauses as for other infrastructure (10 s) |
| `dms.bad_params` (400) | the drone stops: its own error |
| `lock.held` (409) | lock released, nothing reported; the document rests until `params.expires` (a minute to an hour) |

**Failed attempts** go to the kernel (`POST /v1/objects/<id>/fail`, type `dms:EInvoicePending`,
then the lock is released), with a fixed code in the message: `einvoice.read_refused` (reading
the document or its content refused), `einvoice.hash_mismatch`, `einvoice.timeout`,
`einvoice.read_crashed`, `einvoice.data_refused` (the write of the invoice data refused; the log
names the error id and the attribute, never the description), `einvoice.finish_refused`
(another refusal of the finish), `einvoice.bad_work` (the work names no valid hash), without
`final`: the kernel counts three attempts. `einvoice.too_large` and `einvoice.too_complex` are
final. Rights refused on the data write three times in a row (no success between) stop the
drone; before that each is `einvoice.data_refused`. `type.unknown` stops it at once. A lost lock, a
stop and passing trouble of the network release the lock and report nothing.

## Skip list

Objects a drone does not work on again for a while, per filter and worker, in
`<out>/work/skip-<filter>-<hash>.json` (the filter's `@` dropped, other signs as `_`, and 12 hex
digits of a hash over filter and worker: `skip-dms_needsUnpack-<hash>.json`, so `@a:b` and `@a_b`,
or two workers on one filter, never share a file; a file under the earlier name `skip-<filter>.json`
is taken over, without its frozen entries, by each worker of the filter that has no file under the
new name yet; it stays in place and may be deleted once every drone of the filter has run):

| Reason | Kept |
|---|---|
| frozen (TNEF; the unpacker only after `object.frozen`) | 24 h |
| texts refused on a frozen object (`derive` missing) | 24 h, in memory only |
| `ticket.invalid` twice in a row | 4 h |
| the render key stays taken | 4 h |
| the record's document is gone or not readable (unpacker) | 24 h |
| the downloaded content differs from its hash, three times in a row (unpacker) | 4 h |
| resting: `dms.unpack_stale`, `lock.held`, a record gone or settled with an unknown mark (unpacker) | 10 min, in memory only |
| core mode: document gone, not readable, or without a valid `sha256` | 24 h |
| core mode: a record without `documentId` from a filter of another module | 24 h |
| core mode: content differs from its hash three times in a row | 4 h |
| core mode: content or record changed three times in a row | 4 h |
| core mode: `dms.bad_binding`, `dms.too_many_images` | 24 h |

For the unpacker the entries are ids of records.
The core mode keeps one file per filter of its list; their fingerprint covers the whole ordered
list and the worker (not `--work-on-frozen`, which has no effect there). Each file carries
`"format": 2`; a file without it, or of another format, loses all its entries at start.

At most 10,000 entries; the oldest go first. The file holds ids, reasons and times, never a
ticket, and is read at start, so a restart neither works on nor uploads for a listed object again.
It carries a fingerprint over filter, worker, `--work-on-frozen` and the drone account's profiles
(from `GET /v1/drones/me`): when it differs at start, the frozen entries are dropped (and those for
unreadable documents); when the
entry could not be read, nothing is compared and the stored fingerprint stays. At start the drone also reads one listed frozen object again; when it
is no longer frozen, all frozen entries go; the unpacker reads the listed record and then the
archive it names in `documentId`, and drops an entry that names none. The unpacker's fingerprint
leaves out `--work-on-frozen`, which decides nothing there. Delete the file to empty the list.

Per round the drone asks for the locks it wants plus the length of the list, at most 50, so the
filter hands out the objects behind the listed ones. When the locks on listed objects are freed
depends on the mode: the text ladder frees them once the round's locks are taken and the objects
to work on are read; the unpacker and the job mode free them at once, right after picking the one
object they work on. None is held while the work runs. The SMTP lanes do not use the list.
Fewer than 50 locks, all listed, is no work: the drone waits 30 s and asks again. Resting records
are freed like listed ones but never count as listed: a window with a resting record starts the
count again. Only a full window
of 50 locks, all listed, in three rounds in a row ends it with exit code 5 and a line that names
counts and reasons (for example that the module's filter lacks `_frozen`). An entry lives until
its time is up, also when the object is long gone from the filter; the counts of `ticket.invalid`
per object start again past 10,000 objects. Work that lies only
behind more than 50 listed objects also halts the drone; that is a setup error made visible. A
supervisor should not restart a drone after exit code 5: a restart without a fix ends the same
way after three rounds.

## Extract child

TNEF and archives are untrusted input. The drone never parses them in its own process: it starts
itself again as `i3cm-drone --extract tnef|archive IN OUT LIMITS_JSON CPU_S MEMORY` with an
emptied environment (`env_clear`) that holds only `I3CM_DRONE_PID`, the parent's process id. The child sets its own limits first:

| Limit | Value |
|---|---|
| CPU time | 60 s (TNEF), 600 s (archives); soft limit, so the child gets SIGXCPU; hard limit 5 s above |
| address space | 2 GiB |
| file size | the entry limit plus 1 MiB |
| open files | 64 |
| new processes | none |
| core dumps | none |
| parent | SIGKILL when the drone dies; ends at once if the drone is already gone |

The OCR worker flattens a transparent image the same way: `i3cm-drone --extract flatten IN OUT_DIR
EXT CPU_S MEMORY` (120 s CPU time, 2 GiB address space, 1 GiB file size, the other limits as
above) writes `OUT_DIR/flat.png` and prints `flat` or `as-is`. A child that dies, runs out of its
limits or answers otherwise leaves the image as it is: the original goes to `img2pdf`, so an image
cannot make the drone loop. The directory lies in the drone's work directory and is removed after
staging, whatever came of it.

A wall clock of twice the CPU time plus 10 s ends a child that sleeps. The child writes each entry
to `OUT/e-NNNNNN`, never under a path from the container, and prints a JSON report, then, on a line
of its own, an HTML body converted to Markdown. The drone checks the report before it uses it:
files named `e-NNNNNN`, plain files inside the output directory, each once; plain media types;
bounded names, notes (at most 200 kept) and body (at most 2 MiB).

| Child ends | Result |
|---|---|
| out of CPU time or wall clock | `skipped`, `tnef.limit` or `archive.limit` |
| an entry over the file size limit | `skipped`, `*.limit` |
| SIGTERM or SIGINT while the drone itself stops (within 0.3 s) | `unpack.start`: infrastructure, nothing reported |
| on another signal (memory, parser fault; SIGTERM or SIGINT without a stop of the drone) | `failed`, `unpack.crashed` |
| report not usable | `failed`, `unpack.crashed` |
| did not start | `unpack.start`: infrastructure, nothing reported |

The cutting executor reads a mail the same way: `i3cm-drone --extract mail-cut IN OUT CPU_S
MEMORY FILE RECEIVED_AT` (600 s CPU time and wall clock, address space three times the original plus
256 MiB, each file the original or 16 MiB, whichever is larger, plus 1 MiB; the other limits as
above). The file size limit holds per file, not for all of them: the child stops itself at the
original times four plus 64 MiB in all, and the drone checks that bound again on the report. It
writes every part, nested mail and text to `OUT/e-NNNNNN` and prints one JSON report of
descriptors (path, file, size, sha256, name, media type, headers). The drone checks it as above,
and also that each file has the size named, that the sizes together stay within the bound, that
`OUT` holds no file the report does not name, that paths are MIME paths, and that texts sent
inline are UTF-8. These checks protect the drone's resources (disk, memory, uploads), not
confidentiality: the child runs under the drone's own user, held by resource limits only. A child that times out or dies is
`retry` with `cut.crashed`; one that did not start or could not write is infrastructure; the
reader's own refusals (`mail.unparsable`, `mail.no_date`, `mail.too_many_parts`) are `failed`.

Sizes in a container's directory are not believed: entries, headers and bytes are counted as they
are read, and the bytes of skipped and broken entries count as well. Paths become cleaned labels:
`/` only, no leading `/`, drive or UNC prefix, `..` as `_`, no control characters, at most 1024
bytes, unique within the container.

## Outcomes and verdicts

| Outcome | Meaning | Next |
|---|---|---|
| `ok` | text produced, verdict passed | done |
| `poor` | text produced, verdict below threshold | the next rung tries; on the last rung the text is kept |
| `empty` | no text (a scan without text layer on `textlayer`) | the next rung tries |
| `skipped` | not for this tool: wrong type, encrypted (`pdf.encrypted`), too large, a limit | the module decides |
| `failed` | the tool or worker failed on this input | dms retries up to its limit; this drone pauses the object for 10 min |

The fixed verdict thresholds (from `i3cm-text`): at least 100 visible characters per page, at most
1 % replacement characters, at least 20 characters in total. They are starting values.

## Error classes

The class is decided by `error_id` first, then by status. See
[core-client.md](core-client.md#error-classes).

| Class | Examples | Effect |
|---|---|---|
| infrastructure | network, 5xx, 408, 429, `server.busy`, `order.retry`, `tenant.busy`, `tenant.syncing`, `upload.too_many`, `upload.staging_full`, `ticket.too_many` | free the lock, write nothing; the attempt does not count |
| stop for every object | 401, `auth.*`, `module.inactive`, `module.unknown_operation`, `mail.kernel_too_old`, `upload.kernel_too_old` (a core before 0.12, no upload tokens), `upload.bad_address` (an upload address that is not `/upload/<tenant>`), any refusal of the filter itself | free the lock, stop with exit code 3 |
| rights on one object | 403, `rights.denied` (sent as 404), `mail.not_a_mailbox`, `mail.no_sender` (the drone's account cannot read the job's mailbox) | leave the object; 20 distinct objects without a success between stop the drone |
| refusal of this request | other 4xx | core mode: free the lock and go on; job mode: the job fails |

At start-up (`GET /v1/drones/me`, the worker package) the drone waits out infrastructure trouble,
trying every 10 s until `--max-minutes` has passed (counted from the start of the process), and
stops at once on any other error. In the core and files modes, an object that fails on
infrastructure three times is given up for this run without being recorded.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | normal end: the queue is done, `--objects` are done, or `--max-minutes` has passed |
| 2 | bad arguments; token file, trusted keys, worker package or work directory not usable; a start-up request refused, or still failing at the deadline |
| 3 | stopped on a refusal that holds for every object or job, with `--fail-with kernel` on a kernel before 0.13.0 or a `--fail-type` that is no processing type, on rights refused for 20 distinct objects, on `ticket.invalid` on 20 objects in a row, or because results could not be written |
| 5 | the filter offers only listed objects: a full window of 50, three rounds in a row ([skip list](#skip-list)) |
| 128 + signal | ended by SIGTERM (143) or SIGINT (130), after releasing the locks it held (at most 5 s; a second signal ends it at once) |

An extract child exits with 2 on bad arguments or limits it could not set, and with 3 when its
parent was gone before its limits held.
