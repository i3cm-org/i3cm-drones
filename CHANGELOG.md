# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) (before 1.0, a minor version may break).

## [Unreleased]

## [0.7.10] - 2027-01-02

`i3cm-scan` takes over a folder whose old files are in dms already (`--baseline-before`), no
longer uploads a file again that was only touched, and can keep file names out of its log
(`--no-names`). `i3cm-imap` tells mail the role of a folder (`folderUse`, mail 0.27; older mail
ignores it). A held state-file lock ends both importers with exit code 75.

### Added

- **`i3cm-imap` sends `folderUse`** on `mail:import` and `mail:addSource` (mail 0.27) when the
  IMAP server names the folder's role: its own attribute (`\Sent`, `\Drafts`, `\Trash`,
  `\Junk`, `\Archive`, `\All`) or the folder INBOX. A folder known only by its name, `\Flagged`
  and folders below a special one get none. The value is kept with the message's held body, so a
  repeat sends it as first sent; entries of earlier versions go again without it.
- **`i3cm-imap` gives `folder` on `mail:addSource`** as well, the same folder as `path`: mail
  0.27 fills a missing folder of a mail that is not frozen from it (never from `path`); an older
  mail ignores it. An `addSource` left pending by an earlier version goes with the new body under
  its old key; should the core answer `idempotency.conflict`, an earlier call under that key went
  through (the core keeps only successes): the duplicate is booked with its source, no warning.
- **`i3cm-scan --baseline-before DATE`** (`YYYY-MM-DD` or RFC 3339), for taking over a folder
  whose old files are in dms already: the baseline pass of a new state file books files older
  than DATE with the new status `baseline`, with size, modification time and SHA-256 (each read
  once, a progress line every 1,000 files), without upload or import call; files at or after
  DATE are imported in the same round. The pass saves every 1,000 files and goes on after a stop;
  old files it cannot read (named in a warning, at most ten) or that have not settled keep it
  open, and no old file is imported while it is open: old files that arrive meanwhile are booked
  as `baseline` too. The JSON line then has `baseline_open` and `unreadable`. A DATE later than
  now is refused with exit code 2. Once done, later files go the normal way, also
  copies with an old modification time. The value is kept in the state file; later runs give
  the same value or none, another value ends with exit code 2. The round's JSON line counts them
  as `baseline` (may be 0). A `baseline` file that changes later with new content is imported;
  with unchanged content it stays `baseline` (`touched`).
- **`i3cm-scan --no-names`**: the importer's own stderr lines name a file by `f:` and the first 12
  hex digits of the SHA-256 of its relative path instead of the path; in texts from dms or the
  system (also `infra` in the JSON line) the relative path and the file name are replaced as
  well. The state file keeps the
  paths.
- **`--version` for `i3cm-drone`**, as for the importers: as the first argument it prints
  `i3cm-drone <version>` and ends with exit code 0, without any request.
- **`--version` for `i3cm-scan` and `i3cm-imap`.** As the first argument it prints the
  program's name and version and ends with exit code 0; every other run starts with that line
  on stderr.

### Changed

- **A held state-file lock ends `i3cm-scan` and `i3cm-imap` with exit code 75** (try later, as
  `EX_TEMPFAIL`) instead of 2, which stays for a state file that is not usable.
- **`i3cm-scan` keeps a channel's pause in its state file** (`paused_until`, `paused_why`),
  as `i3cm-imap` does. Single runs from a timer no longer upload one new file per run during a
  pause: until the wait is over no file goes, a single run ends at once with exit code 0 and
  `paused` in its JSON line, `--watch` keeps waiting. After the wait only a file that holds a
  ticket goes first, picked before `--max` counts; any answer other than a new pause ends the
  pause, and so does a round that finds no such file or reaches none. A dry run ignores the
  pause. State files of earlier versions load unchanged.

### Fixed

- **`i3cm-scan` sends a touched file with unchanged content no more.** A file whose size or
  modification time changed and whose entry is `imported`, `duplicate` or `baseline` is read
  again; with the same SHA-256 only size and modification time are updated (counted as
  `touched`). Before, the same body went again under the same key, and once the key's answer was
  gone after 24 hours dms stored a second document with `duplicateOf`.
- **`paused` in the JSON lines of `i3cm-scan` and `i3cm-imap` is the bare error id**
  (`dms.channel_paused`, `module.upgrade_pending`) in every case; the round or run that met
  the pause printed the whole message, and `i3cm-imap` kept `HTTP 409 …` in its state file
  and in the entry's note.

## [0.7.9] - 2027-01-02

The importers follow the current client contracts of dms and mail (a paused channel waits, a
refused channel stops, no second key and so no second document after a conflict, further
origins of mail duplicates), the unpacker defaults to the `part` contract and reports fixed
codes to the kernel.

### Added

- **`i3cm-imap` honours the mailbox's switch `fetch`** (mail 0.24). When the `mail:Mailbox`
  named by `--target-mailbox` has `fetch: false`, the run ends at once without an IMAP login
  and with exit code 0, and the state file stays untouched; the summary line says
  `"fetch": false`. The switch is read from the core also when a `--mailboxes` file gives the
  connection. A missing switch or `true` means fetch, as before.

### Changed

- **`i3cm-imap` follows mail's delivery contract in its answers.** `mail.not_importer`,
  `mail.not_a_mailbox`, `dms.channel_retired` and `mail.no_room` stop the run at once (the
  message keeps its ticket). `dms.channel_paused` and `module.upgrade_pending` end the run
  without a failure (`paused` in the JSON line); the pause is kept in the state file, so runs
  end before the IMAP login for 10 minutes, and after them only messages that hold a ticket go
  until one is answered; a run in which none comes ends the pause. `order.aborted`, `version.changed`, `lock.held` and
  `idempotency.in_progress` are never final: the ticket stays and the same body goes again under
  the same key after a growing wait (2 minutes up to an hour); `idempotency.in_progress` no
  longer ends the run. `upload.not_found` and `upload.consumed` bring a new upload under the same
  key, as `ticket.invalid` does. Before, these booked the message `failed` and dropped its
  ticket (`idempotency.in_progress` ended the run).
- **`i3cm-imap` records the further origin of a duplicate.** After `mail.duplicate` (or
  `integrity.not_unique` naming the mail) it calls `mail:addSource {mail, origin: "imap",
  account, path}` with the mailbox's account and the folder as sent; a passing answer keeps only
  that call for later (`mail.not_importer` for 24 tries, about 20 hours, as mail answers it in a
  protected room too), a refusal books the duplicate without the source and logs a warning.
  `mail:import` now names `origin: "imap"` (mail reads it since 0.16; an older mail ignores it).

- **The unpacker reports two refusals to the kernel instead of resting a day in silence.**
  `422 dms.not_an_archive` and an unexpected answer to the finish of an archive without
  content (no `done: "no_content"`) used to leave the archive on the skip list for 24 hours
  without a report, so it came back every day. Both now go to the kernel with the lock freed:
  `unpack.not_an_archive` as a final failure (only new content changes it, and new content
  resets the work), `unpack.unexpected_answer` without `final`, so the kernel counts the
  attempts and ends the work after its retries. The kernel's answer is handled as for every
  other failure (a protected room, an open failure, an unknown outcome).
- **The kernel's failure `message` of the unpacker and the e-invoice reader is a fixed code
  only**, as dms's drone contract requires (for example `archive.damaged`,
  `unpack.interrupted`, `einvoice.timeout`); the description moves to `log`. A refusal of dms
  that is no fixed code of the unpacking goes as `unpack.interrupted` (a file larger than the
  kernel takes as `archive.too_large`), its id in `log`.
- **The unpacker's default contract is `part`** (dms 0.7.0 and later). The contract `record`
  of dms 0.5 and 0.6, the former default, gets no work from dms 0.7.0 on; it stays selectable
  with `unpackContract: record` (or `--unpack-contract record`) and will be removed.
- **`i3cm-scan` waits while its channel is paused and stops on a channel that takes nothing.**
  `409 dms.channel_paused` no longer counts as a failure: the file keeps its ticket, no
  attempt counts, the round ends and the same body goes again under the same key after 10
  minutes. Until a file goes in again no round starts a new upload: one file that holds a
  ticket goes per round as the probe, also after the wait. The pause is kept while the importer
  runs. `dms.bad_channel`, `dms.channel_retired` and `dms.reserved_room` stop the importer
  at once instead of failing five files first.
- **A write refused for rights on one document no longer stops the e-invoice reader or the
  unpacker.** A document can lie in a room the drone may not write besides one of its own;
  dms then answers `404 rights.denied` (or 403) for that document only. `finishEInvoice`,
  `addParts`, `finishUnpack` and the begin of an unpacking transaction refused so free the
  lock, report nothing and let the document rest 10 minutes (in memory); the log line still
  names the missing rights. Only 20 different documents refused so without a success
  between stop the drone, as the renderer does. The e-invoice data write keeps its own
  count (three in a row).
- **The manifest kind `einvoice` names no profile any more.** Its rights work only with a
  room (see Documentation below), and dms 0.8.0-alpha.5 retired `dms:einvoiceReader`. The
  log line of a finish refused for rights (the document then rests) names the seat or
  `dms:readsEInvoices` (dms 0.7: `dms:einvoiceReader`) with a room.

### Fixed

- **`i3cm-imap` no longer sends a message under a second key after `idempotency.conflict`.**
  The first conflict waits 15 minutes and sends the same body under the same key once more; the
  second books the message as `duplicate`. An entry an earlier version left on its second key
  goes under the first key again.

- **`i3cm-scan` could store a file twice.** After `idempotency.conflict` it sent the same
  content under a second key, which dms 0.7.0-alpha.1 and later stores as a second document
  (with `duplicateOf`). A new key now comes only with new content. A conflict proves that the
  content is in dms under its key: the first one waits 15 minutes and sends the same body once
  more, the second books the file as `duplicate` (naming the document of another file of the
  state with the same content, when known) and lets its ticket go. Entries an earlier version
  left on its second key go under the first key again.
- **`i3cm-scan` keeps the ticket of a refused import**, as dms's client contract allows (a
  ticket of a failed call stays valid): the next try sends it again instead of uploading the
  file once more. `ticket.invalid` still drops it.
- **`i3cm-scan` let the wait after `room.protected` stay at 15 minutes**; it now grows to 30
  and 60 minutes as documented.

- **`i3cm-scan --receipt` no longer overwrites a file that appears in the receipt folder
  while a file is moved there.** On Linux the move is one atomic rename that refuses a taken
  name (`renameat2` with `RENAME_NOREPLACE`), whoever owns the scanned file. Where that is not
  offered, the file is linked under its new name first; where links are refused too, it is
  renamed after a name check as before, and a log line says so once.
- **`i3cm-scan --dry-run` no longer creates a missing receipt folder**; it says that a real run
  would create it.

### Documentation

- `I3CM_BOUND_SECRETS_ONLY` also applies to the IMAP importer when the core names the host.
- `i3cm-imap --dry-run` logs in to the IMAP account and reads the messages; it imports nothing.
- The e-invoice drone gets its rights only with a room: create its account without a dms
  profile, then give it the e-invoice seat at each channel room, or `dms:readsEInvoices`
  (dms 0.8) or `dms:einvoiceReader` (dms 0.7) at the module room `dms` or a channel room. Given
  with the account or at the root, these profiles grant nothing.

## [0.7.8] - 2026-12-31

Everything of 0.7.7, which has no image: its release missed a lock file.

### Fixed

- **The lock file of the `archive-pdf` component names the current version** of the
  workspace crate it uses (`i3cm-mailpage`). In 0.7.7 it still named 0.7.6, so the locked
  test build failed and the image workflow published no image for 0.7.7.

### Changed

- **The importers are in the image from this version** (they were meant for 0.7.7, which
  has no image).

## [0.7.7] - 2026-12-31

### Changed

- **`room.protected` is a pending report, never a failure.** Kernel 0.13.0-beta.6 refuses
  writes into a protected room while it is protected (`room.protected`, `400`; `403` from
  beta.7). Every drone recognises it by its id before any status: a `403` of it is never a
  refusal of rights, never counts towards a stop and never stops a drone.
  - On a write or report (the done or fail operation, the kernel's `fail`, a step portion and
    the re-lock between portions, `dms:render` with or without text and the `skipped` report
    of a document too large, the unpacker's parts, finish and transaction begin, the
    e-invoice reader's finish and data writes, the mail cutter's and re-check's reports) the
    lock goes back, nothing is reported or counted, and the object rests 5 minutes, doubled
    each time in a row up to an hour (in memory); a report that goes through ends the streak.
  - The same report goes again after the rest from the SMTP drone (its journal: a mail that
    went out is reported again, never sent again; a refused begin counts no attempt), the
    mail cutter (its kept report and uploads: the mail is read again, nothing uploaded
    again), the operations executor (the same portion under the same key) and the
    importers (below).
  - A lock by filter refused so takes nothing, without a stop or a count; the next lock of
    that filter (in the core: of that lane) waits 10 seconds, doubled each time in a row up
    to an hour, logged once per streak; any lock of the filter that goes through, an empty
    one too, ends the streak.
  - `i3cm-scan` and `i3cm-imap` keep the item `pending` with its tickets and import the same
    body under the same key again after 15, 30, then 60 minutes: no new upload, nothing
    booked as `failed`. A pickup ticket that expires during a long protection is answered
    `ticket.invalid`; then the same body is uploaded once more, under the same key.
- **The image carries the importers.** `ghcr.io/i3cm-org/i3cm-drone` now holds
  `/i3cm/i3cm-scan` and `/i3cm/i3cm-imap`, run with `--entrypoint`. `i3cm-imap` takes its TLS
  roots from `SSL_CERT_FILE` or `SSL_CERT_DIR`: the image has no CA bundle, so mount one.

### Known limits

- After a `room.protected` rest the component job drones, the renderer, the e-invoice reader
  and the unpackers do the work again: the tool or reader runs anew and the files it makes
  are uploaded to the staging area anew (the earlier tickets expire unused); nothing is
  stored twice. Only the drones
  named above send the very same report again.

## [0.7.6] - 2026-12-30

### Fixed

- **Sending drone, order contract: `send: false` no longer drops a send the journal knows.**
  From mail 0.22.3 on, `sendJob` also answers `{send: false, state: "unclear"}` when it marks an
  earlier, unreported attempt unclear; the order then waits for a person. Until now the drone
  released the lock and dropped its journal entry, so the only proof that the server had taken the
  mail was lost. It now treats `send: false` like `mail.not_waiting`: a send the journal knows as
  accepted is first reported `sent` under the journal's number (mail 0.22.3 takes that report when
  the number is the one it holds), and the entry goes only once the module took it; on any other
  refusal, a stale number included, the entry stays, the order rests and a stale number is logged
  as a warning. Without such an entry nothing is reported, as
  before. The log line names the module's `state` instead of always saying "reported sent before".
- **Sending drone, order contract: the journal notes `skipped` when no copy is wanted.** A late
  `sent` report from the journal said `sentCopy: failed` for a mail that wanted no copy.

## [0.7.5] - 2026-12-29

**The scan importer names its channel as dms expects it.** dms 0.7.0-alpha.3 and later refuse
the former parameter `source` of `dms:import` (`dms.bad_params`), so with those every scanned file
ended as `skipped` and no document was created. Those files stay `skipped` after the update;
to import them, keep the state file and touch the files (`docs/operator/importers.md`, "Files an
earlier version skipped"). A fresh state file would upload the files that did arrive once more.

### Fixed

- **`i3cm-scan` sends `channel` to dms 0.7.0-alpha.3 and later, `source` to an older dms.** The
  importer reads the version of dms at start and every 10 minutes and chooses the name by it;
  while the version cannot be read, or dms is listed without one, it sends `channel` (the
  current line) and reads the version again before each import. When dms refuses the very name
  sent (`dms.bad_params` naming `source` or `channel`), the call goes once more with the other
  name under the same key, with a line in the log; refused again, as any refusal.
  The start line on stderr names the parameter chosen and why. Importer and dms can be updated in
  either order. The idempotency keys and the state file are unchanged: a state file of 0.7.4 goes
  on without new uploads, and a ticket it holds goes under the same key.
- **The unpacker takes the end of the count as progress.** An answer whose `next` carries
  `counted: true` (dms 0.7.0-alpha.28: the call that ended the count) goes on to the log call
  even when `counted` did not grow (the last page was full), instead of failing with "more
  without progress". The cap of calls stays.

### Changed

- **`--channel ID` names the scanner's channel**; `--source ID`, its former name, is still taken,
  with a line on stderr; both given must name the same channel. The JSON line of each round
  names the channel as `channel` and, for this release only, also as `source` (to be dropped
  in a later release).
- **Docs: the finish of dms 0.7.0-alpha.28** (`docs/developer/drone-modes.md`): 1,000 parts per
  counting call, a call that ends the count (`next` with `counted: true`), a call that writes
  the log (`next` with `close: true`), then the close: 12 calls for 10,000 files, within the
  drone's cap of `ceil(files / 500) + 4`. With kernel 0.13.0-beta.4.1 or later 10,000 files go
  through inside one transaction; before it the end of a transaction was limited to 300 s, so
  large archives needed `--unpack-transaction off`. The default stays `off`.
- **New library crate `crates/dms-version` (`i3cm-dms-version`)**: the reading of dms's version
  (`GET /v1/modules`), its order and the watch that reads it again every 10 minutes, moved out of
  the drone so that the drone and `i3cm-scan` share it. No change in the drone's behaviour.

### Checked

- The other dms operations the drones call (`render`, `addParts`, `finishUnpack`,
  `finishEInvoice`, the work and event lists) against the drone contract of dms
  0.7.0-alpha.31: no other parameter the drones send was renamed or removed.

## [0.7.4] - 2026-12-28

**The unpacker follows the finish of dms 0.7.0-alpha.26** (2,000 parts counted per call, a close
in a call of its own). With 0.7.3 such a finish of 10,000 parts failed after four calls.

### Fixed

- **Finish in steps of any size.** The number of `finishUnpack` calls no longer assumes 5,000
  parts per call: another call goes as long as `counted` grew since the one before, plus at
  most two closing answers (`next.close`), and never more than `ceil(files / 500) + 4` calls.
  10,000 parts take six calls with dms 0.7.0-alpha.26; dms before it (5,000 a call, no close)
  works as before. The `next` of a close goes back unchanged, as every `next`.
- **The last call is the one after the close.** With dms 0.7.0-alpha.26 or later (as watched),
  only a `module.timeout` on the call after an answer with `next.close` counts as the last one
  (final `archive.too_large` past dms's limit); a timeout of a counting call stays passing.
  Older dms, or a version not known: as before.
- **A repeated close is the finish's success.** `dms.unpack_closed` in answer to the close
  itself (the call that carried `next.close`), outside a transaction, means the close went
  through and its answer was lost: the archive ends as unpacked, with one line in the log.
  On any other call, or inside a transaction, it stays a refusal: a closed archive that
  rests, as before.
- **A refused `next` inside a transaction costs at most one new round per attempt.** A `next`
  of the finish refused (`dms.bad_params`, `param: "next"`) aborts the transaction; the new
  round from the start without `next` now happens once per attempt. Refused again, the
  transaction is rolled back and the attempt fails without `final` (`unpack.interrupted`),
  with nothing of it visible, instead of up to five rounds of all parts. No fallback without
  a transaction: that path would store the parts visibly and meet the same refusal.

### Added

- **Each finish call is logged with its time**, its count and whether it closes
  (`unpack: <id>: dms:finishUnpack step 3: counted 6000, 1.2 s`).

## [0.7.3] - 2026-12-28

**The unpacker waits for the answer of a transaction's end until the transaction's deadline**
instead of 300 s, so large archives on slow hosts no longer rest and fail at every attempt.

### Fixed

- **The end of a transaction is no longer cut after 300 s** (`--unpack-transaction on` or
  `auto`). For 10,001 objects on a slow host the end took 9 to 15 minutes in a test (kernel
  0.13.0-beta.3). Up to 0.7.2 the drone dropped the connection after 300 s, the kernel then
  aborted the end, and the transaction stayed `ending` until its deadline and ended
  `aborted`/`expired`; the drone, which rightly takes `ending` as undecided, let the archive rest
  for the deadline and a minute, and the next attempt met the same. Fixed in 0.7.3: the answer
  is waited for until the transaction's deadline plus 30 s, at least 300 s; the deadline is the
  later of the one the kernel named and the begin's time plus the deadline taken. Only the read
  of the answer is bounded, not by `--max-minutes`: a run can last up to that deadline longer.
  An end not answered is handled as before: `ending` never falls back, its state is read until
  it settles. A proxy between drone and kernel must keep the request open as long; a stop or
  restart during the end leaves the transaction `ending` and the archive resting up to its
  deadline.
- `workers/archive-pdf/Cargo.lock` still named `i3cm-mailpage` 0.7.1, so the archive-pdf
  component did not build with `--locked` at the v0.7.2 tag. The drone binaries of 0.7.2 are
  not affected. Its lock file now names 0.7.3.

## [0.7.2] - 2026-12-28

**An archive whose transaction the kernel discards for `module.timeout` or `object.referenced`
is unpacked without a transaction in the same attempt** instead of failing three times.
Without a transaction a group that runs into `module.timeout` goes again in smaller groups.

### Changed

- **Fallback without a transaction** (only with `--unpack-transaction on` or `auto`). Two
  reasons for which the kernel discards the transaction of an archive no longer count as a
  failed attempt: `module.timeout` of `dms:addParts` (on slow
  hosts from some thousand parts; the attempt began anew in a transaction and failed for good
  after three) and `409 object.referenced` at the end (kernel 0.13.0-beta.3: an old part of the
  archive lies in a folder of dms, which dms does not see inside the transaction; without one dms
  keeps the part and names it in `referenced`, from dms 0.7.0-alpha.25 on; this one falls back
  only with dms 0.7.0-alpha.25 or later as read by the drone, else it fails as before, with a
  hint in the log). Once the rollback is
  confirmed (rolled back, `aborted`), the drone unpacks the same archive in the same attempt on
  the path without a transaction and logs one line naming the reason and the fallback. An outcome
  not known (`ending`, the rollback not answered) never falls back: as before, nothing is
  reported and the archive rests. The tickets the transaction held are valid again and used
  without a new upload; the idempotency keys without a transaction hold no transaction id, so
  none meets a key of the discarded one. Should the path without a transaction fail too, its own
  handling applies. The fallback is noted per archive and content in `<out>/work/tx-kept/`, so
  later attempts on that content (also after a restart) skip the transaction, with the paths dms
  keeps learnt before: after `module.timeout` for 24 hours, after `object.referenced` as long as
  the content. The notes go when the archive is through or settled for good (gone, closed, no
  work type, a final failure, new content); a start deletes timeout notes that ran out, and notes without a limit older than 90 days
  (their archive may be gone unseen). All other reasons (`tx.expired`, `tx.too_large`, the refusals a new
  round avoids, a `module.timeout` of `finishUnpack`) are unchanged. Without a transaction the
  parts become valid group by group: an attempt that breaks off leaves some of them visible.
- **A smaller group after `module.timeout`.** Without a transaction a `module.timeout` of
  `dms:addParts` (the query or the call with tickets) now sends the group again in two halves,
  each with keys of its own, down to one file, as dms's contract asks; the tickets already
  uploaded are used again. The groups after it are cut at the half, and that cap doubles after
  20 groups through in a row, up to `--batch`, but never to the size of a group that timed out
  in the attempt (at most one below it); a fallback after `module.timeout` starts at half
  of `--batch`. Before, the attempt failed without `final`. A group of one file that times out,
  or a 17th timeout in one attempt, still does. This applies with `--unpack-transaction off`
  as well.
- **Status line of the README** corrected (it still named 0.4.0).

## [0.7.1] - 2026-12-26

**Renderers wait on the event lists of dms 0.7.0-alpha.20 and later** instead of only asking
their work lists in pauses. Older dms: the same waits as 0.7.0.

### Changed

- **Renderers wait on dms's event lists** (dms 0.7.0-alpha.20 and later, kernel
  0.13.0-beta.2). dms's rendering work lists answer `400 filter.not_bindable` for events since
  0.6.0-alpha.5, so renderers only asked them in pauses. From 0.7.0-alpha.20 on the core mode
  follows `<list>Events` for each dms filter, the events of each filter of another module, and
  `dms:contentPendingEvents`, each from its own cursor, asked in turn within the longest wait of
  55 s. Any event of `dms:contentPendingEvents` and an `enter` of its own lists wake it; a `leave`
  of its own lists alone does not. It locks by its filters as before and still asks them in
  pauses. A list that answers `filter.not_bindable`, and a derived list or
  `dms:contentPendingEvents` that answers `404 filter.unknown`, is dropped with one line (pauses,
  no stop); a change of the dms version asks them again. `--events-filter` replaces the derived
  lists from 0.7.0-alpha.20 on; `404 filter.unknown` on it, or on the events of a filter of another
  module, counts towards the stop after three in a row, as in the job mode. The account must read the event lists of `dms:RenderRecord` and
  `dms:Document`; the profile `dms:renderer` does.
- **Also on older dms:** the core mode now reads the version of dms (`GET /v1/modules`) at start,
  which delays the start by up to about 35 s when it is not answered, and again every 10 minutes.
  The start line gains `; dms <version>; events <lists>` (or `no events (pauses)`). Against dms
  before 0.7.0-alpha.20, or a version not read, the drone waits on the first filter's events and
  ignores `--events-filter`, as in 0.7.0.

## [0.7.0] - 2026-12-26

**The e-invoice reader writes its invoice data as `procurement:EInvoiceData`**, after the
procurement module's interface in a first form: attribute names with the prefix `einvoice`,
positions, payment, taxes, allowances and charges, and references. `einvoiceDataType` stays
empty by default until the procurement module offers the type; until then nothing is written
and the finish carries `einvoice.data_not_stored`. The write is untested against the real type.
The attribute names differ from 0.6.0. Still needs dms 0.7.0-alpha.15 or later.

### Changed

- **E-invoice data for the procurement module** (`procurement:EInvoiceData`, its paper of
  2026-12-26 in a first form). The attributes carry the prefix `einvoice` (`einvoiceNumber`,
  `einvoiceIssueDate`, `einvoiceSellerName`, `einvoicePayableAmount`, `einvoiceLineCount`,
  `einvoiceContentHash`, …), replacing the names of 0.6.0. New: the order number (BT-13),
  the buyer reference (BT-10), the delivery date (BT-72), preceding invoices (BG-3), the seller's
  tax number (BT-32), the line total, prepaid and rounding amounts (BT-106, BT-113, BT-114), the
  VAT breakdown (BG-23), allowances and charges of the document level (BG-20, BG-21), payment
  terms (BT-20) with XRechnung's `#SKONTO#` lines (or CII's structured discount terms) as
  `einvoiceDiscounts`, the payment means and reference (BT-81, BT-83), the payee (BT-59), the
  accounts (BG-17, the IBAN without spaces and otherwise as given) and the positions
  (`einvoiceLines`, BG-25). Amounts are text, those of the document level with two decimals at
  most; nothing is rounded. `einvoiceDataType` stays empty by default; `procurement:EInvoiceData`
  is the value to set once that module offers the type, with `read`, `create`, `write` and
  `delete` on it for the drone's account (profile `procurement:einvoiceWriter`). The write is as in 0.6.0: detach and attach in
  one order, detach alone on `none` and `failed`.
- An optional value that is malformed no longer makes the reading `failed`: it is left out with
  the new note `einvoice.value_left_out` and its term, and the reading stays `found`. The buyer's
  name (BT-44) is optional, and an invoice without positions is `found` with a note at `BG-25`.
  A list with a member lacking a required value, or with more than 200 members, is left out as a
  whole; so are the positions when a position's price base, allowance or charge is given but
  unreadable. More than 2000 positions are left out as a whole with the note
  `einvoice.lines_left_out` and their count; `einvoiceLineCount` names the true number. The
  positions are also left out, with the same note, when the reading child's answer would pass
  24 MiB.
- A value whose element holds a comment, an element or a processing instruction is malformed
  (CDATA is text), and so is a single value given twice. Payment terms left out take the
  discounts with them (a second note at BT-20). A tax scheme whose id is malformed is not taken
  for BT-32. Allowances or charges of a position whose sum has more digits than a decimal may
  take the positions out (note at BG-25). Dates are checked digit by digit before the calendar; a date with a zone is
  not taken.
- The reading child's answer is read straight into its types: unknown fields are refused, lists
  are bounded while read (notes 100, positions 2000, other lists 200), and the parent checks the
  formats of dates and amounts again.
- Tested: a required value refused on the data write (`value.required`) is
  `einvoice.data_refused`, not final, its log naming the attribute (as in 0.6.0).

## [0.6.0] - 2026-12-25

**The e-invoice reader needs dms 0.7.0-alpha.15 or later**; against an older dms the mode does
not start, and the other modes are unchanged. The reader is a first form, following section 10
of dms's drone contract in a first form. Writing the invoice data (`einvoiceDataType`) is
untested until a module offers a data type for it; without the setting the work closes with the
note `einvoice.data_not_stored`. Tested against dms 0.7.0-alpha.15.

### Added

- **E-invoice reader** (`--mode einvoice`, manifest kind `einvoice`, profile
  `dms:einvoiceReader`; dms 0.7.0-alpha.15 or later, section 10 of its drone contract in a first
  form, kernel 0.13.0 or later). Documents of `@dms:einvoice` are locked, their content is checked
  against the hash of `dms:EInvoicePending` and read for an e-invoice: XRechnung UBL (Invoice,
  CreditNote), CII, and ZUGFeRD / Factur-X (CII embedded in a PDF). The work closes with
  `dms:finishEInvoice` under the lock: `found`, `none` or `failed`, with notes of fixed codes and
  EN 16931 business terms, never values of the document. With `einvoiceDataType` the invoice's
  core (number, dates, type code, currency, seller and buyer, totals, line count) is attached to
  the document as that type first; without it the note `einvoice.data_not_stored`. Failed
  attempts go to the kernel (`einvoice.timeout`, `einvoice.read_refused`, …; `final` only for
  content or a PDF beyond the reader's bounds). The answers of `finishEInvoice` follow the
  contract's table: gone, closed, content changed and a failure open release the lock and report
  nothing; `rights.denied` and `dms.bad_params` stop the drone; `lock.held` waits for the other
  lock's expiry. Against an older dms the mode does not start. The reading runs in a child
  process with the limits of the unpacker's reading child (CPU time, 2 GiB of address space, a
  wall time after which it is killed): a crash is `einvoice.read_crashed` (not final; the kernel's
  attempts end it), a hang `einvoice.timeout`, exhausted memory a final `einvoice.too_complex`,
  and the drone goes on. XML is read without DTDs or entities; XML with another root is `none`
  (`einvoice.no_invoice`). The PDF reader is the drone's own and bounded (nesting, elements of the
  whole document, string and name length, objects, inflated bytes, object-stream offsets, time
  by bytes worked); an embedded file inflates only up to the XML limit and one byte. One document is locked at a time. The invoice data is replaced by detach and
  attach in one order, and taken off when new content holds no invoice. A work naming other
  content rests 60 seconds ("content hash not yet moved"); the third time in a row it is listed
  as content that keeps changing. Rights refused on the data write stop the drone after three in a
  row.
- New dependency `roxmltree` 0.21 (MIT OR Apache-2.0); `flate2` becomes a normal dependency.

## [0.5.0] - 2026-12-25

**Upgrade order: first this drone, then dms.** Drones before 0.5.0 know neither "404 means
done" (dms 0.7.0-alpha.10 and later) nor the stepwise `dms:finishUnpack` with `more`/`next`
(dms 0.7.0-alpha.11 and later). Update the drones of a tenant to 0.5.0 before dms goes past
0.7.0-alpha.9. Tested against kernel 0.13.0-alpha.4 with dms 0.7.0-alpha.13; the default limit of
10 000 files per archive follows dms's contract from 0.7.0-alpha.14.

### Added

- **Unpacker: each archive in one transaction** (`--unpack-transaction off|on|auto`, setting
  `unpackTransaction`, default `off`; contract `part` only; kernel 0.13.0-alpha.2 or later with
  the feature `module-transactions`). After the pre-check the drone opens an explicit transaction
  of the kernel (`POST /v1/transactions`, sent once, the archive's version expected, deadline
  `--unpack-tx-minutes` 60 or the tenant's lower limit), sends `dms:addParts` and
  `dms:finishUnpack` inside it (`?transaction=<id>`, keys holding its id, the lock by filter with
  every call; the transaction takes no locks of its own) and ends it (each `end` sent once with a
  bounded wait of 300 s, 300 s or 2 minutes plus 30 ms per part (when longer) in all; while it is `ending` its state
  is read, not the end sent again): the parts become valid at once. Every other way out rolls the
  transaction back first, and only a rollback the kernel confirms (`rolledBack`, `aborted`) leads
  to the kernel's `fail`, so a failed attempt leaves nothing stored; a rollback that finds the
  transaction committed is a success, and an outcome that stays unknown (an end still `ending`,
  no answer; one still `ending` is read until its deadline) reports nothing: the archive rests,
  the note and the tickets it may hold stay, and the next pick of the archive or the next start
  settles it (releasing the tickets once it is rolled back or aborted). Tickets a
  rollback made valid again are used in the next round, not uploaded again; a call with tickets
  whose answer was lost (or whose key is still running) is asked again as a query, never with
  the same tickets.
  `dms.duplicate_part` on a query starts a new transaction without the paths named, and a refused
  table of contents one without `md` (at most five per attempt); the kept paths are noted in
  `<out>/work/tx-kept/` for the next attempt, which reads each such part again first (gone or no
  longer frozen: dropped). Someone else's `lock.held` rolls back without counting; `lock.held`
  naming the drone's own account stops the drone, unless the account has another transaction
  open (then it rests the same way). `tx.too_large` is a final
  `archive.too_large`; an archive with more than 10,000 files (dms contract 9.4) is unpacked
  without a transaction;
  `tx.expired` and a refused end are failures without `final` (`unpack.timeout`, the refusal's
  id); `tx.unsupported` stops the drone. A lost answer of the begin rolls back the one open
  transaction of the account that matches it by time and deadline. A begin refused in a later
  round is not counted. `on` without the kernel's feature ends the drone with exit code 3; `auto`
  takes transactions when the kernel lists it and dms is 0.7.0-alpha.9 or later, decided once
  at start (a version not read then: no transactions for that run). Open
  transactions are noted in `<out>/work/tx-open/`, and a start rolls back what a crash left
  there (a stop that rolls one back drops its note). With a transaction `unpackMaxParts` applies as
  well (by default 1000 with dms before 0.7.0-alpha.11), and every call of a finish in steps
  joins the transaction (a refused `next` aborted it: rolled back, a new round finishes without
  `next`). Without the switch the unpacker works as before (each call an order of its own, the
  whole package checked first); the `record` contract is unchanged.
- **Unpacker: files per archive at most** (`--unpack-max-parts N`, setting `unpackMaxParts`;
  contract `part`). Without one, 1000 when dms is older than 0.7.0-alpha.11 or listed without a
  version (its `finishUnpack` runs into the kernel's 10 s `module.timeout` from about 1,500
  parts, D-27), else 25,000, dms's own limit per archive (contract 9.4); dms not listed counts as not read. The drone reads the version of dms at start (asked
  again while not answered), every 10 minutes after, and logs the limit. A larger archive is a
  final `archive.too_large` before the first `addParts`; after the dms update it needs a
  `dms:retry`. While the version is not read, the default is read for again at once and, still
  not answered, the archive rests without a report: never a final failure then.
- **Unpacker: the finish in steps** (dms 0.7.0-alpha.11): an answer `{more: true, next,
  counted}` of `finishUnpack` is followed by the same call with `next`, unchanged, until one
  without `more` (at most `ceil(files / 5000) + 2` calls, then a failure without `final`). A
  `next` refused (`dms.bad_params`, `param: "next"`) starts the finish again once without it;
  a second time is a failure without `final`. `module.timeout` on the last call of an archive
  past dms's limit of 25,000 (an `unpackMaxParts` set higher, warned about at start) is a final
  `archive.too_large` (dms contract 9.4); within the limit it stays passing.
- **A lock refresh that failed passing is tried again soon** (5 s, 10 s, … up to half the lock
  time), not only at the next cadence, so a short outage does not leave the lock to expire. An older dms answers in one call as before.
  **Upgrade order: update the unpacking drones before dms 0.7.0-alpha.11**; a drone without
  `more` takes its first answer as done and the archive comes back without end.

- **Unpacker for dms 0.7.0: contract `part`** (`--unpack-contract part`, setting
  `unpackContract`; kernel 0.13.0 or later, checked at start). The work list is the named filter
  `@dms:unpack` (default with this contract) on the archives themselves, which carry the work type
  `dms:UnpackPending {sha256}`; its hash is the `contentHash` of every call. All or nothing: the
  whole package is downloaded (the bytes downloaded count against the disk limit) and read in the
  work directory before anything is sent to dms; a package that cannot be unpacked (encrypted, an
  unknown method, a damaged entry or archive, a format not read, over a limit: "too large for this
  unpacker", naming the limit) goes to the kernel's `POST /v1/objects/{id}/fail` (type
  `dms:UnpackPending`, `final`), and nothing is stored. The message carries fixed texts and
  counts only; entry names, what the package says about itself and what the reading child wrote
  go to the log. Documents and programs in ZIP form (OOXML, ODF, EPUB, JAR) are unpacked like any
  ZIP: what is an archive is dms's filter's decision. Parts go in groups of at most 50 files and
  `unpackGroupMiB` bytes; each group is first a query, and only files answered `needsUpload` are
  uploaded, so parts of an earlier attempt are never sent again. Tickets no operation took are
  given back (`POST /v1/tickets/release`). `dms.duplicate_part` (the whole call refused): the
  named parts are taken with their ids and the rest is sent again; on a query each also gets a
  note `part.kept_other_bytes` in the finish. `finishUnpack` takes `ok` (with the table of contents) or `empty`, links go as
  notes `link.skipped`, beyond 100 notes one `link.skipped.more` with a `count`. A work type
  without content gets one `finishUnpack`, which dms answers `done: "no_content"`. After the first
  call to dms only passing failures can come; they go to the kernel without `final`, which counts
  the attempts and offers the archive again; no redo markers. Not counted: `lock.held` (an outer
  archive being written; the archive rests until that lock expires), a full staging space
  (`upload.staging_full`, 30 minutes), a lost lock, a stop. Without `final`: another hash
  downloaded (`archive.hash_mismatch`), a refused read, the reading child killed (signal 9) or
  past its wall time. `dms.too_deep`, `dms.container_chain` (a circle), `dms.nesting_limit` (32 levels, dms
  0.7.0-alpha.7) and `upload.too_large` are final,
  `rights.denied` stops the drone; `dms.bad_params` and the other refusals for every archive
  count the archive once without `final`, then stop the drone. Inner archives are parts like any
  file and are unpacked as their own archives later. The drone clears old `unpack-*` work
  directories at its start; its own trouble before the first call to dms lets the archive rest,
  longer each time.
- The contract `part` needs dms 0.7.0-alpha.1 or later: an older pre-release refuses the note
  `link.skipped.more` with its `count`. A full staging space three times in a row for one archive
  is reported to the kernel without `final` (`upload.staging_full`).
- **Upgrade order:** the manifest now proposes `unpackContract: "part"` for the `unpack` kind.
  Upgrade dms to 0.7.0 first, pause the unpacker while `dms:upgradeStock` runs, then let it take
  the new configuration. Against dms 0.6 set `unpackContract: "record"` and the filter
  `dms:needsUnpack`. Without a setting or flag the contract stays `record` (dms 0.5 and 0.6).
- **Operator limits per package** for the contract `part`: `--unpack-disk-gib` (50),
  `--unpack-files` (100000), `--unpack-memory-mib` (4096: address space, the virtual memory the
  reading child may map, not what it uses), `--unpack-cpu-minutes` (60), `--unpack-max-entry-gib`
  (8, below the account's staging space of 8 GiB in the core), `--unpack-group-mib` (2048),
  settings `unpackDiskGiB`, `unpackFiles`, `unpackMemoryMiB`, `unpackCpuMinutes`,
  `unpackMaxEntryGiB`, `unpackGroupMiB`. The reading stays in its limited child process.
- `i3cm-unpack`: `Report::package_failure()` names why a package is not to be stored at all
  (`archive.too_large`, `archive.encrypted`, `archive.unknown_method`, `archive.damaged`,
  `archive.unsupported`, `archive.document`) for callers that store all or nothing, with a summary
  of fixed text and the report's notes apart (`detail`); the outcomes `partial` and `skipped` stay
  for the `record` contract. `Limits::documents_as_archives` unpacks documents and programs in
  ZIP form instead of skipping them. Cleaned paths cut at their length limit never end in a `.`
  or `..` segment any more (or an empty name: `_`); this also changes names of the `record`
  contract and of TNEF parts whose cut ended so.
- Manifest: the `unpack` kind suggests `droneConfig` for the contract `part` (filter
  `dms:unpack`) and a data volume of 60 GiB.

- **Failures to the kernel** (`--fail-with kernel --fail-type ns:Type`, settings `failWith`,
  `failType`; kernel 0.13.0 or later, checked at start with `GET /v1/version`, an older kernel
  ends the drone with exit code 3). The job mode can report a failed attempt to the kernel's
  `POST /v1/objects/{id}/fail` instead of the module's fail operation: `type`, a one-line
  `message` `<error_id>: <description>` of at most 1000 characters (for `smtp` only the id and the
  SMTP status code), `final`, `tool`, `toolVersion` (each at most 200 characters) and a `log` of
  technical details only, tickets redacted; sent after the drone dropped its own work and while it
  still holds the lock, which goes afterwards. `fail` is sent once: again only when it provably did
  not arrive (no connection, `server.busy`, `tenant.busy`, `order.retry`); after an unknown
  outcome the object rests and nothing is sent again, so no attempt is counted twice. The kernel
  counts the attempts; `--attempts-attr` and `--max-attempts` are ignored with a warning.
  Every `fail` carries an `Idempotency-Key` (object, lock, processing type); after a lost answer
  it goes once more with the same key, but only on a kernel that lists the feature `failures`
  (0.13.0-alpha.2, which honours the key: a repeat is the same attempt) or `fail-idempotency`;
  on 0.13.0-alpha.1 it is still sent once. That repeat comes on top of at most three sends that
  provably did not arrive; `idempotency.in_progress` on it is an unknown outcome, not a refusal.
  `final` follows the drone's own classification for worker and executor failures and
  `params.final: true` for refusals; `--retry-ids` keeps an attempt open. `failure.open`,
  `failure.not_attached` and any other refusal let the object rest, `failure.bad_message` and
  `failure.log_too_large` send once more shortened, `lock.held` passes, `failure.not_processing`
  (a wrong `--fail-type`) stops the drone with exit code 3. The default stays `module`, so
  today's modules keep working. tpl 0.5's renderers (`tpl:Rendering`) need it.
- **Mail's order contract** for the TNEF, archive PDF, cutting and re-checking drones: the work
  is an order on the object (`mail:TnefOrder`, `mail:ArchiveOrder`, the open `mail:ArchivePdf` of
  a frozen mail, `mail:CutRecord`, `mail:RecheckOrder`, `mail:Recheck`), locked from mail's new
  filters, and a failed attempt goes to the kernel's `fail` on that type, which counts (3
  attempts); no module fail operation, no attempts attribute. Selected per kind with `failWith:
  kernel` and `failType`; without them each executor keeps the earlier contract. New manifest
  kinds `tnef-order`, `archive-pdf-order`, `archive-pdf-stock`, `mail-cut-order`,
  `mail-recheck-order` and `mail-recheck-stock`; the earlier kinds stay. `mail-cut` and
  `mail-recheck` now take `--fail-with kernel`: `failed` is final, `retry` is not, `restart` stays
  with `mail:failCut` (which `mail-cut` then needs), a restart refused with
  `mail.too_many_restarts` or `mail.report_to_kernel` goes to the kernel, and the mark of a cut
  that died goes to the kernel at the next start. TNEF's `mail.no_progress` is the kernel's `fail`
  without `final`. Work that the input operation names on another object than the one locked
  (`archivePdf`/`archiveOrder` of `archiveJob`, another `task.id` of `recheckJob`) is released
  unread and left to the filter that offers it.
- **`--failed-ids` in the job mode** (setting `failedIds`), on the kernel's path only: module
  refusals reported with `final: true` (mail's `mail.no_content`).
- **Operations contract** in the `op` executor with `--fail-with kernel`: `stepX {id, tx?,
  portion}`, the answer's `tx` carried to the next portion, numbered after the `portion` the
  answer names (a resumed transaction goes on from the module's count), keys `op:<id>:<tx>:<portion>`,
  `op:<id>:<lock>:<n>` without a `tx` (`n` the drone's distinct calls under that lock, from 1,
  so a rollback to portion 1 repeats no key) and `op:<id>:new:<lock>` for a new start; a refusal
  with `params.final: true` (or in `--failed-ids`) goes to `failX` with `kind: "failed"` and then
  to the kernel with `final`, any other one to `failX` with `kind: "retry"` and the kernel
  without `final`; `failX` is optional there and does not release the lock. The tpl 0.5
  configurations (renderers and `templates-run`) are documented in
  `docs/developer/drone-modes.md`.
- **`later` from the step operation** (`op` executor, both failure paths): a 2xx answer
  `{"later": true, "retryAfter": s}` (also with `more: true`, which it goes before) means the
  module cannot go on now and is no failed attempt. The drone releases the lock, reports nothing
  (no `failX`, no kernel `fail`), logs it and lets the object rest `s` seconds (60 when missing or
  not a whole number, clamped to 5 to 3600, so minimum 5 s, in memory only; a `later` that is no
  boolean is logged and ignored; ten in a row on one object bring a warning); the next run starts
  anew, so the module resumes its open transaction, and its resuming call names the `portion` it
  applied.
- **Configuration read while running.** The drone's entry (`base:DroneConfig`) is read again every
  `--config-minutes` (setting `configMinutes`, default 5) and after a lock by filter that found
  nothing. While it says `paused`, the core, job and unpack modes take no new work, log "paused"
  once (also at a paused start) and wait without locking or waiting for events; "resumed" when
  lifted. `retryIds` and `closedIds` take effect while running in the job mode (not in the smtp
  lanes, not when a flag gave them, not for a drone started from flags alone); other changes are
  logged and wait for the next start.
- **Order contract of the sending drone** (`--send-contract order`, setting `sendContract`; mail
  0.16 and later). The `smtp` executor speaks mail's order contract: `sendJob` (attempt, mailbox
  object, `sentCopy`, `started`), `beginAttempt` (`--begin-op`, setting `beginOp`) before the SMTP
  dialogue, `recordAttempt` with `sent`, `retry` (then the kernel's `fail` on `mail:SendOrder`),
  `failed` with `final` (no `fail`, unless the module only recorded it) or `unclear` (an attempt
  begun elsewhere that no journal entry here settles; sent again when the module answers
  `resend`). The journal notes `begun`, `taken`, `accepted`, `retry` or `failed` with the
  attempt's number: an attempt begun here and never at a server is sent under the same number, a
  mail the journal knows as accepted is only reported again. `mail.stale_attempt` asks `sendJob`
  again (three rounds per lock), `mail.not_waiting` and `{send: false}` close the order,
  `mail.campaign_paused`, `mail.campaign_cancelled` and `mail.mailbox_retired` release it without
  a report; `repeated` answers count as the first. The envelope sender is the job's `sendFrom`.
  Faults of a mailbox's setup (`setup.config`, `setup.secret`, `setup.connect`, `setup.login`)
  report nothing and pause the mailbox's lane (10 minutes, doubled up to 2 hours, a WARNING line per pause; only a
  mail sent ends it); no usable connection (connect, DNS, TLS, STARTTLS, greeting) and a refused
  login (any 5xx at AUTH) after `beginAttempt` are reported `not_sent` with `setup.connect` or
  `setup.login`, so the module takes the attempt back. A connection broken after the message was
  sent is reported `unclear`, one broken after the greeting and before the message `retry`; the drone sends again
  only when the module answers `resend: true`, at most twice under one lock, and reports no
  `fail` after `unclear`. What the journal tells is reported before the lane's pause and the
  mailbox's setup are looked at. A `sendJob` refusal with
  `params.final` and `params.attempt` is recorded `failed` with `final`; other refusals of the mail
  report nothing. `mail.not_waiting` with a journal that knows the mail as sent reports `sent`
  under the journal's number first. Nothing is sent when the journal cannot note `begun` or
  `taken`; `at` is the server's time of acceptance.
  It needs `--fail-with kernel`; the default stays `--send-contract mail`, the earlier contract,
  for one release. New manifest kind `smtp-order` (profile `mail-smtp:dispatcher`, egress 465 and
  993).
- **Copy in the sent folder** (order contract, `sentCopy.wanted`): after the send the mail is
  appended unchanged, `\Seen`, to the job's folder or the IMAP server's `\Sent` folder (else
  `Sent`, `Sent Items`, `Sent Messages`, `Sent Mail`), over the mailbox's `server`, `account` and
  `credentialRef` with the SMTP secrets file (port 143 STARTTLS, else implicit TLS; folders marked
  `\Noselect` left out, the usual names in English and German, a top-level one first); reported
  as `sentCopy` `ok`, `failed` (reason in `message`; the mail stays sent; also after a stop while
  it appended) or `skipped`, once per mail.

### Changed

- **Unpacker: 10,000 files per archive by default** (dms 0.7.0-alpha.14, contract 9.4: at most
  10,000 parts per archive, with and without a transaction). Against dms 0.7.0-alpha.11 and
  later the default of `unpackMaxParts` is 10,000 instead of 25,000 (25,000 files ran into
  `module.timeout` in `dms:checkArchives` on a filled tenant, 3 times of 3); a larger archive is a
  final `archive.too_large` before the first `addParts`. The setting stays adjustable: above
  10,000 the start line warns that this is beyond dms's contract and works only on small
  tenants, above 25,000 as before. A `module.timeout` on the last finish is final past dms's hard
  limit: 10,000 from dms 0.7.0-alpha.14 on, 25,000 for alpha.11 to alpha.13 (the version of dms
  is watched also with `unpackMaxParts` set, so the rule and the start line agree). With the default an
  archive never has more files than one transaction takes; with a limit set higher such an
  archive still goes without a transaction, and the start line names that limit (10,000 files
  per transaction). **Upgrade order: the drone first, then dms.**
- **A filter not visible stops the drone; refused waits are logged.** The kernel's `404
  filter.unknown` (an account without the profile that names the filter) 3 times in a row on the
  same filter, its lock and its events counted together (a non-empty grant or an answered wait
  for events starts the count again, an empty grant does not), stops
  the drone with exit code 3 and the line "check the account's profile" (unpackers, the renderer
  and the job mode). A 404 with another id or none (a proxy during a redeploy) and
  `route.not_found` stay infrastructure. Any other refused wait for events is logged once per
  error id, then paused and asked again as before (it was silent).
- **Unpacker: no line for the lock of a gone archive.** Its release answering 404 (`lock.unknown`:
  the lock went with the object) is not logged any more.

- **A content the account cannot see is gone** (kernel 0.13.0-alpha.4, which answers `GET
  /v1/objects/{id}/content` and `/texts/{type}` with `404 object.not_found` naming the object for
  one the caller cannot see at all, as for an unknown one; an object it sees without the content
  right still answers `rights.denied`, handled as before). Every download of the drones takes
  such an answer whose `params.id` names the work item's own object as gone: the renderer's
  document, the unpackers' archive (before any transaction is begun), the cut's and the
  re-check's original. The lock is freed, nothing is reported, the item rests 10 minutes; it is
  neither a failure nor an infrastructure error. Before, the renderer counted it as a refusal, the
  cut, the re-check and the record unpacker reported a failure, and the part unpacker a failure
  without `final` (`unpack.read_refused`). A job's input is not the job: the first such answer
  for an input rests the job (nothing reported), the next one on a later offer fails it as before
  (`object.not_found` through the fail operation); the drone keeps that in memory only, a restart
  forgets it. The renderer's and the unpackers' metadata reads answering so (the record, the
  document, the archive) keep their rest and are counted, too. A 404 without the id, or naming
  another object, is handled as before.
  Gone items count towards the existing safeguard for an account that sees nothing: 20 different
  ones in a row with no success between stop the drone (a job's input counts by the input's id,
  so jobs sharing one deleted input count once).

- **A gone document or archive is done** (dms 0.7.0-alpha.10): `404 object.not_found` from
  `render`, `addParts` or `finishUnpack` whose `params.id` names the work item (the document,
  the archive or the record) settles it: the lock is freed, nothing is reported, it rests 10
  minutes. Before, the unpacker reported it as a failure. A 404 naming another object, or none
  (the kernel's answer for a missing link target, too), is handled as before. A gone answer is
  no success (the count of refusals of rights goes on); 20 different items gone in a row (one
  repeating counts once) with no success or reported failure between
  stop the drone ("every item answers gone: check the account's profile").

- **A stop gives back the locks.** On SIGTERM or SIGINT the drone (every mode) first marks itself
  as stopping, removes the cut's mark as before, then releases every lock it holds, in parallel,
  and ends with 128 + signal when the releases are answered, at the latest after 5 s; a second
  signal ends it at once. Before, it ended at once and left its locks to expire, and kernel 0.13
  counts an expired lock taken through a filter on a processing type as a failed attempt: on the
  kernel's path (`--fail-with kernel`, the `part` unpacker, `mail-cut` on the order contract) each
  stop during work cost one attempt, so `failCut restart` reached the failure list after fewer
  restarts than counted, with the kernel's wait before the next round. A lock released before it
  expires is not counted. Open transactions of the unpacker are rolled back by the stop within
  the same 5 s, beside the releases (the log line counts them, and apart from them those found
  committed or still ending).
  - While stopping, workers may go on for up to 5 s on released locks, but they take no lock (a
    grant that still arrives is released), begin no new effect (no SMTP dialogue starts) and
    report nothing: no module operation and no kernel `fail` goes out, so a child killed by the
    group's signal (the runner's `killpg`, Ctrl-C) is not reported (`cut.crashed`,
    `unpack.crashed`): a child ended by SIGTERM or SIGINT while the drone itself stops (within
    0.3 s) is the machine's matter (infrastructure). Without a stop of the drone (an operator, a
    userspace OOM killer) such a child stays a crash and is counted, so a poison input still
    reaches the failure list.
  - A lock under a send that has begun (`smtp`, both contracts) is not released by a stop, so no
    other drone can take the order while the dialogue runs: it is left to expire, and the kernel
    counts that attempt. Its report (sent, retry, failed) still goes out if the dialogue ends in
    time.
  - A lock whose release does not get through in time (the core not reachable) still expires and
    is counted. The signals are taken by a thread of their own (`sigwait`), not in a signal
    handler. `stopGrace` from 5 s on stays an upper bound.
- Log: the pause of an `smtp` lane says "nothing reported to the kernel" (the module may have got
  `not_sent`), and its mails rest on the skip list with their own reason, "mailbox paused for a
  fault of its setup", instead of "step operation unavailable". A crash mark reported at start is
  logged in words ("reported retry (cut.crashed)").
- On the kernel's failure path a lost lock (`lock.expired`, `lock.unknown`, `lock.not_in_lock`)
  is no longer reported to the kernel, the object rests on the skip list, and
  `drone.input_changed` is never final. `failedIds` follows the entry while running for the
  job frame on the kernel's path, like `retryIds` and `closedIds`; on other paths (the operations
  executor, the `smtp` lanes, the module's path) its change is logged as taking effect at the next
  start.
- `mail-cut` on the earlier contract stops (exit code 3) when `mail:failCut` answers
  `mail.report_to_kernel` or `mail.too_many_restarts`: the module speaks the order contract
  (kind `mail-cut-order`); before, the mail was taken as closed and offered again at once. The
  same answer to the report of a crash mark at start stops the drone before it takes work and
  keeps the mark.
- The core client is pinned to kernel 0.13.0-alpha.1 (8276f94); the drones work with kernel
  0.13.0 or later (the pre-release included).
- The kernel's `fail` message of `smtp` finds the status code in the SMTP client's own error text
  as well (`send.transient: SMTP 451` instead of `no SMTP status code`); a refusal of the module
  (not `send.*`) keeps its description there.
- `smtp` (both contracts, which share the send): the mail goes out with CRLF line endings (a bare
  LF or bare CR of the stored original becomes CRLF), the copy in the sent folder too. Addresses
  beyond ASCII to a server without SMTPUTF8 fail as `send.no_smtputf8` instead of a retry. With
  the earlier contract, a server that offers no AUTH (or no common mechanism) is a refusal of the
  mail (`send.rejected`) instead of a retry, and an unreadable `--smtp-ca` a retry instead of
  `send.rejected`. 8-bit content to a server without 8BITMIME fails as `send.no_8bitmime` (it was a
  retry). A missing or not host-bound password stays an infrastructure error for the mailbox,
  no mail fails; 530, 534 and 535 at `MAIL` or `RCPT` are the login's as before.
- The SMTP journal must note `taken` before a send: when it cannot (a full volume), the earlier
  contract does not send either and treats it as an infrastructure error.
- Note for modules: on the kernel's path the `op` executor's fail operation gets the contract's
  fields `kind` and `error: {id, message}` (and `tx`) instead of `status`, `errorId`,
  `description` and `error` as one line; on the default path nothing changes.
- The extraction child's report is read up to 64 MiB, more for limits that allow more entries
  (at most 1 GiB).

### Fixed

- The docs said a stop during a cut counts no attempt; on kernel 0.13 it did (the lock expired).
  See *Changed*: the lock is now released.
- TNEF (`tnef.broken` and other failures of the reader): the description no longer repeats the
  error id ("tnef.broken: tnef.broken; …" in the kernel's message).
- `workers/archive-pdf/Cargo.lock` named `i3cm-mailpage` 0.1.0 while the path gives 0.4.0, so
  `cargo build --locked` failed. The tests now build the workers with `--locked` and build
  `archive-pdf` as well, so a lock file behind its path dependencies fails CI.
- `i3cm-unpack`: a tar is recognised by a valid header checksum (v7, GNU, ustar), not by the
  `ustar` magic only, also inside gzip. An empty tar (zero blocks only, a multiple of 512 bytes
  from 1 KiB to 1 MiB) is `empty`, plain or gzipped, with the note "only zero blocks, read as an
  empty tar", instead of `archive.unsupported` or one part of zeros. This changes the `record`
  contract and TNEF as well: v7 tars are unpacked now; a block with the `ustar` magic but a wrong
  checksum is no tar any more (`archive.unsupported` instead of damaged); inputs of zeros only
  from 1 KiB to 1 MiB are empty; a part whose content starts with a valid tar header gets the
  media type `application/x-tar` when its name says nothing. A header with the signed checksum
  of old writers is taken as tar but refused by the reader (damaged). On the contract `part` such
  an empty tar finishes `empty` with the note `{code: "archive.zero_blocks"}`.
- Contract `part`: the message of `archive.too_large` names only the limit exceeded, with its
  number in the right grammar ("more than 1 file", bytes below 1 MiB).

## [0.4.0] - 2026-12-24

### Added

- **Unpacker: 7z.** Archives whose content starts with the 7z signature are unpacked like ZIPs
  (pure-Rust reader `sevenz-rust2`, without its default features: LZMA, LZMA2, copy, and the
  BCJ, BCJ2 and delta filters). The media type `application/x-7z-compressed` alone is not believed: a
  file without the signature is `skipped` (`archive.unsupported`). An encrypted 7z (content or
  header) is `skipped` (`archive.encrypted`) as a whole, nothing of it is taken out. The limits
  (files, headers, bytes per entry and in all, the tree's) count the bytes as they are decoded,
  in solid blocks also those of entries not taken out; a decoder may take a dictionary of up to
  256 MiB (7-Zip 24.09 and later at `-mx8`/`-mx9`) and 16 MiB for its buffers, the four of one
  block together four times that, and it runs in one thread: the extraction child may take about
  1.3 GiB for a 7z. Entries compressed with PPMd, BZip2, Deflate or Zstd are `unsupported` (the
  archive `partial`); BCJ2 is read. Links (Unix symlinks in the attributes) are listed only,
  like in a ZIP; a Windows reparse point is taken out like a file. An unreadable entry is `broken` (in a solid block
  with the rest of the block), the next block is read. Inner 7z archives are parts like inner
  ZIPs and are unpacked as the next level. RAR stays `archive.unsupported`.
- **Cutting executor `--worker mail-cut`** in the job mode, for mail's `mail:cutJob` →
  `mail:cutMail` / `mail:failCut`: a mail the module could not read itself is read in a child
  process with limits (three times the original plus 256 MiB of memory, 10 minutes) and reported in
  groups of at most 100 parts, 20 nested mails and 32 MiB of texts as tickets, in the order of
  the MIME paths; group 1 carries `totals`, `headers`, `texts` and `warnings`; only the last
  report releases the lock. Each report has the key `cut:<id>:<sha256>:<round>:<group>:<toolVersion>`
  and is kept in `<out>/work/pending.cut/` until answered, so a lost answer is repeated with the
  same body and tickets. A changed reader restarts the mail's cut (`restart`, `cut.parser_changed`)
  instead of going on with another reading's groups; a drone that died during a cut reports the
  mail at its next start (`retry`, `cut.crashed`). New flag `--max-mail-size MiB` (default 512;
  setting `maxMailSize`); the account needs mail's profile `mail:cutter`.
  It follows mail 0.14.1: work through `@mail:needsCut` and `@mail:readyToCut` on the part
  `mail:CutRecord`, no work room; `{"repeated": true}` counts as the group stored,
  `mail.part_mismatch` goes as `retry`.
- **Re-checking executor `--worker mail-recheck`** (mail 0.15) for mail's `mail:recheckJob` →
  `mail:recheckMail` / `mail:failRecheck`: a mail an earlier importer stored from a stripped copy
  is checked once against its original. The drone reads the original in the cut's limited child
  (`--extract mail-recheck`, no files written) with `mail-read`'s `Stored::of_streamed` and
  compares field by field with the task's `stored` (`null` not compared, `to` as a set, `sentAt`
  as an instant), reading with the limits the task names (`limits`: `"module"` →
  `Limits::MODULE`, `"cut"` → `Limits::CUT`; another or none is `failed` with `drone.bad_task`; a
  reading over them is `failed` with the reader's id, never a verdict); it reports `matches` and
  the mail key read under the key `recheck:<id>:<sha256>:<rev>`. It only reads: no uploads, no tickets. Manifest kind
  `mail-recheck` (size L, profile `mail:cutter`, filter `mail:readyToRecheck`).
- **The mail reader is built in:** the mail module's parsing library `mail-read`, pinned to
  revision `49d2dfa` (mail 0.15; the cut reads with its `Limits::CUT`; this changes the cut's
  `toolVersion`, so cuts begun with an earlier revision restart), read with `read_streaming` (paths, names, media types, inline flag,
  Content-IDs and key exactly as the module reads them). The manifest has the kind `mail-cut`
  (size L, profile `mail:cutter`, filter `mail:readyToCut`, at most 3 attempts).
- **Operations executor `--worker op`** for unfinished work a module does itself, in portions:
  the drone locks the object from `--filter` (woken by `--events-filter`), calls the module's
  `--step-op` with `{"id"}` and, while it answers `{"more": true}`, releases the lock, waits a
  second and locks the object again for the next portion (so others, the author or a cancel, can
  get in; `lock.held`, an object gone or not granted then rest it 30 s, nothing reported; a stop or
  the run's end during the gap ends without a re-lock), releases the lock when the step is done, and reports refusals through
  `--fail-op` (`retry` or `failed`). Passing errors and lost answers send the same portion again
  under the same key `op:<id>:<lock>.1` (each portion has its own lock); a stop, the end of the run time or a lost lock (also refused on a refresh) between portions releases
  the lock without a report. A step unavailable after all resends rests on the skip list; the
  third such run in a row reports `retry` with `drone.step_unavailable`. Refusals go as `retry`
  (the module counts), those of `--failed-ids` (`failedIds`) as `failed`. Only a boolean
  `more: true` goes on; a step offered again after it was done is worked again, and when it is
  done again within 2 minutes of the last done it rests 30 s; at most 100,000 portions in one run, across its re-locks. The drone writes only
  through those two operations. Manifest kind `massmail-prepare` (profile `massmail:preparer`,
  `massmail:stepPrepare` / `massmail:failPrepare`, closed and failed ids of massmail 0.13).
- The job framework's lock keeper notices a lock refused on a refresh (`lock.expired`,
  `lock.unknown`, `lock.not_in_lock`).
- **Executors are plug-ins** behind the trait `job::Executor`: the job mode finds, locks and
  reports; an executor turns an input into the done operation's body, or (the cutter) runs the
  whole job. The drone writes to an object only through the module's operations.

### Changed

- **Manifest:** `archive-pdf` needs the one profile `mail:archiver` (mail 0.13.5); the profiles
  `mail:archiverRead` and `mail:archiverWrite` never shipped.
- **i3cm-imap sends the original alone**, whatever its size, with the `Message-ID` as
  `messageId`. The stripped copy and the parts of messages above 16 MiB are gone. A mail that
  answers `cut: "pending"` cuts the message with the cutting drone; one that answers
  `mail.too_large` leaves the message `deferred` for a day, and the run goes on (before, such a
  message was `skipped`). Stripped copies and parts held in a state file are forgotten with a log
  line. Messages an earlier version skipped with `mail.too_large` or `mail.too_many_parts` are
  tried again, at most 20 a run; `mail.too_many_parts` from now on stays final.

## [0.3.3] - 2026-12-24

### Fixed

- **Unpacker: an interrupted run is never closed; the record is unpacked again in full.** 0.3.1
  and 0.3.2 closed a run that ended after its first parts (stop, end of runtime, a crash with a
  kept finish, trouble on the way) with `finishUnpack` `skipped` (`drone.interrupted`). From dms
  0.6.0-alpha.3 on, `skipped` after new content deletes the parts of the earlier content that the
  run did not reach: data loss. **Do not run drones 0.3.1 or 0.3.2 with dms 0.6.x.** Now a redo
  marker is written (atomically) in `<out>/work/redo.unpack-rec/<record>.json` before the first
  query or parts call, since dms opens the run with it (the record, its archive and the content
  hash, never a ticket), and an interruption sends no finish at all: the lock is released and the
  marker stays. Before new work, each round locks every marked record by id and unpacks it
  again in full (queries first, so parts already there are not uploaded again), then finishes
  it. `lock.held` or a gone record (404 on the lock) drops the marker, so does a settled end;
  passing trouble, a stop and `lock.held` on an operation keep it (a resting record waits for its
  rest, others are tried once a minute at the most; a stop ends the round). A drone's own trouble after parts
  closes as `failed`, which deletes nothing. A `409 dms.unpack_closed` on `dms:addParts` settles
  the record. Finishes kept by 0.3.1 or 0.3.2 in `<out>/work/pending.unpack-rec/` are not sent:
  each becomes a redo marker.
- **i3cm-imap: `"starttls": "true"` in a `--mailboxes` file.** The entry took only a JSON `true`,
  and the text `"true"` made the whole file unreadable. Now it is read as in the core's mailbox
  object: `true` or `"true"` ask for STARTTLS, anything else does not.

### Changed

- **Renderers and unpacker: `done: "content_changed"` is new content, not a success** (dms
  0.6.0-alpha.5, contract checked against tag `v0.6.0-alpha.5`). dms answers a call on a record
  taken by a stale mark with 2xx `done: "content_changed"` (reset, nothing stored). It is settled
  like `dms.content_changed`: the lock is released, nothing reported, no pause, and three in a row
  list the record for 4 hours. Before, the renderers took it as a success and the unpacker as a
  settled `done` that rests. `done: "archive_waiting"` settles like any other `done`.
- **SMTP drone: resting jobs stay unlocked during their rest.** A round of the send lanes that
  offered only resting jobs (after `mail.not_a_mailbox` or `mail.no_sender`) waited 30 s and
  locked them again, every 30 s for the whole rest. Now the lanes wait for an event of the filter
  (a job that does not rest enters it) or for the first rest to end; on a filter without events
  they ask again after 30 s, as before.
- **i3cm-imap: `imapSecurity` chooses the IMAP mode** (mail 0.16). The optional mailbox attribute
  `imapSecurity` (`"tls"` or `"starttls"`, as `smtpSecurity`) comes first: `"tls"` is implicit TLS
  even on port 143, `"starttls"` STARTTLS on any port. Without it `starttls` (`true` or `"true"`)
  applies, and without both the port (143 STARTTLS, every other implicit TLS). Any other value
  refuses the mailbox with a clear error, never plain text. The same holds for an entry in
  `--mailboxes`.
- **Unpacker: the line on kept parts counts those found by asking.** "N parts of earlier content
  kept" now includes the parts the query found there already (`(K found by asking)`), and is
  logged also when a group needed no upload at all.
- **Unpacker: only missing parts are uploaded** (dms 0.6.0-alpha.5). Each group of parts first
  goes to `dms:addParts` as a query (entries with `path`, `sha256`, `size`, `mediaType` and no
  ticket, under a key of their own); parts the archive has with the same bytes come back
  `kept` and go into the table of contents without an upload, and only the files answered
  `needsUpload` are uploaded and sent with their tickets. Nothing is staged before the answer.
  An older dms (0.5.x, 0.6 before alpha.5) refuses the query with `dms.bad_params` (`param`
  `ticket`), writing nothing: the drone then uploads every part, as before, for the rest of the
  process (until a restart, so restart the unpacker after a dms upgrade), and logs once which
  way it works. Confirmations count only under the lock of their query.

## [0.3.2] - 2026-12-20

### Changed

- **Unpacker: new content is no infrastructure error.** `dms.content_changed` on `dms:addParts`
  or `dms:finishUnpack` still gives the lock back without a report, but no longer counts as
  infrastructure and no longer pauses the drone for 10 s: the record comes again with the new
  content. Three in a row on a record still list it for 4 hours. (The renderers already worked
  so.)

- **i3cm-imap: timeouts on the IMAP connection.** A stalled connect, TLS handshake or answer used
  to hang the importer (seen: 300 s with no IMAP command reaching the server). The importer now
  opens the socket itself with a connect timeout (`--connect-timeout`, default 30 s) and read and
  write timeouts (`--io-timeout`, default 120 s), wraps it in rustls as the imap crate does
  and logs `connecting to <host>:<port> (<mode>)` first. A stall becomes
  an error, logged and ended like any other connection failure. The certificate is checked
  against the system's roots; `SSL_CERT_FILE` / `SSL_CERT_DIR` replace them (documented now). A server that
  does not answer is logged as `no answer from <host>:<port> within N s (greeting | STARTTLS | TLS
  handshake)`. Before STARTTLS, responses are matched by whole word in any case (`* ok` is a
  greeting, `a0 OKAY` no OK).
- **i3cm-imap: IMAPS on every port.** The imap crate's default mode used implicit TLS only on
  port 993 and STARTTLS on every other port, so an IMAPS server on another port hung. Now every
  port is IMAPS (implicit TLS) except 143, which uses STARTTLS; `"starttls": true` in the mailbox
  (the attribute in the core, or the entry in `--mailboxes`) forces STARTTLS on any port; plain
  text is never used.

- **SMTP drone: `mail.no_sender` is a setup error too.** Mail 0.14.x answers `mail:sendJob` with
  400 `mail.no_sender` when the drone's account lacks `read` on the job's mailbox (the core hides
  the reference to it), so 0.3.1's handling of `mail.not_a_mailbox` never applied there and the
  mail was reported `failed`. `mail.no_sender` now gets the same handling: nothing reported, the
  mail stays queued, a warning ("the drone's account cannot see the job's mailbox (read missing?)
  or the mail has none"), a growing rest, and on 20 distinct jobs in a row exit code 3 (which
  also bounds mails that really have no mailbox, as from mail 0.15). The warning names a mailbox only
  from `params.mailbox`, never from `params.id` (with `mail.no_sender` that is the mail's id).

## [0.3.1] - 2026-12-20

### Changed

- **SMTP drone: `mail.not_a_mailbox` is a setup error, not a failed mail.** When `mail:sendJob`
  or `mail:sent` answers 404 `mail.not_a_mailbox` (the drone's account lacks `read` on the
  mailbox), the drone no longer reports the mail `failed`: nothing is reported, the mail stays
  queued and the lock is released. A warning names the job and the mailbox id, and the job rests
  for 30 minutes, doubled on each refusal in a row up to 8 hours (the send lanes now pass over
  such resting jobs). It counts as a refusal of rights: on 20 distinct jobs without a success
  between, the drone stops with exit code 3.

- **Unpacker for dms 0.6** (v0.6.0-alpha.3), still working with dms 0.5: every part of
  `dms:addParts` names its bytes' bare hex `sha256`, and both operations always carry
  `contentHash` (`sha256:<hex>` from the archive's metadata; required by dms 0.6, optional in
  0.5, which ignores `sha256`). Parts of an earlier run that dms keeps (`kept: true`) count as
  parts, and the tickets uploaded for them (which dms does not take) are logged as forgotten;
  `replaced` is logged. An answer with `partsMore: true` (dms deleted parts of an earlier
  run and took nothing else) repeats the same call under a new key, for `addParts` and for
  `finishUnpack`; the lock is held through the calls and released after the finish's last answer,
  so `finishUnpack` no longer releases it itself. `dms.content_changed` on the finish now also
  gives the lock back without a report; three in a row on a record list it for 4 hours, as for
  the renderers (any settled outcome in between, done, gone or resting, starts the count again).
- dms 0.5.4: `done: "no_content"` and `dms.not_an_archive` settle the record and let it rest on
  the skip list.

## [0.3.0] - 2026-12-09

### Changed (breaking)

- **Unpacker on unpacking records (dms 0.5).** `--mode unpack` locks the `dms:UnpackRecord`
  the filter hands out, never the archive, resolves the archive through the record's `documentId`
  and sends `dms:addParts` and `dms:finishUnpack` with `id` set to the archive under the record's
  lock. An object without `documentId` (dms before records, or a profile that may not read them)
  frees the lock and stops the drone with exit code 3. Run it with dms 0.5 only, and stop it before
  dms is updated.
- **Frozen archives are unpacked like any other**; dms makes loose parts of their files. No
  empty `parts` list is ever sent. `--work-on-frozen` has no effect in the unpack mode (a line at
  start says so) and is no longer part of the unpacker's skip-list fingerprint.
- **Kept finishes** live in `<out>/work/pending.unpack-rec/<record>.json` and are replayed under a
  lock on the record. The old directory `pending.unpack/` is left alone and named in a log line
  at start; let it run empty before the switch.
- **Core mode: an ordered list of filters.** `--filter` may be given more than once, and the core
  mode takes the whole list of its `base:DroneConfig`. Each request starts at the first filter and
  goes on to the next only while the earlier ones give nothing to work on, with one lock per
  request from a later filter. Each filter at most once. Errors (20 in a row), `failed` (10 in a
  row) and full windows of passed-over records (three in a row) pause a later filter and those
  after it; the first filter never pauses.
- **Render records.** The drone locks the record (`dms:RenderRecord`), takes `documentId`, `hasMd`
  and the record's version, reads the document and checks the download against its `sha256`.
  Every render carries `contentHash`; the idempotency key uses the record's version. A record
  without `documentId` from a dms filter stops the drone (exit code 3).
- **No `mdplain`** in any render or `dms:finishUnpack` body: dms cuts it from `md`.
- **docling:** figures always as fields, `pages` left out when unknown; images go as they are
  (`--from image`, original bytes); the page picture docling exports for an image input is not
  uploaded. Frozen documents get their images like any other; `--work-on-frozen` has no effect in
  the core mode.
- **The pass after an earlier stage** (`docling` on a record with text): only `ok` carries `md` and
  images.
- **Skip lists** carry `"format": 2`; a file without it loses its entries. This holds for the
  skip files of every mode (core, unpack, job, TNEF): each loses its entries once, on the first
  start of this version. The core mode keeps one
  file per filter, with a fingerprint over the whole ordered list.
- **Manifest:** the `ocrmypdf` kind is gone; the ladder kinds name their suggested
  `droneConfig` (worker and filters).

### Changed

- **IMAP importer: special folders.** Special folders go to mail under fixed names in `folder`:
  `Trash`, `Drafts`, `Junk`, by their attribute (RFC 6154) or, without one, by a short list of
  common names (Trash, Deleted Items, Gelöschte Elemente, Papierkorb; Junk, Spam, Junk-E-Mail; and
  Drafts, Entwürfe at the top or right below INBOX only). Folders below keep their path under the fixed name (`Junk/Old`); `INBOX/Spam`
  becomes `Junk`. The state file and the message keys stay at the server's names.
- **IMAP importer: junk is imported.** `--folders all` now takes junk (and drafts); trash stays
  out unless `--include-trash`, which no longer concerns junk. New `--skip-junk` leaves junk out
  for a mailbox. The importer now always lists the folders, also with `--folder`.
- **Manifest:** `archive-pdf` needs the profiles `mail:archiverRead` and `mail:archiverWrite`
  (was `mail:archiver`) and carries its setup with mail's archive tasks in `droneConfig` (worker, filters and the new
  `settings`).

### Added

- The chain of archives reads the counts from the records of the archives above (reference end
  `unpackRecord`): `unpackParts` of each level, `partial` at the last one read, and the counts of
  the whole tree from the outermost record only (unknown when the walk ends at the depth limit).
  Where a level has no `container`, the walk follows `containerOf` (a loose part of a frozen
  archive); with both, `container` wins. New `UnpackConfig` settings `container_of_end`
  (`containerOf`) and `record_end` (`unpackRecord`).
- A success with `done` (any mark) or `dms.no_content` ends the record at once: nothing more is
  sent or uploaded, a kept finish is deleted, and the record counts as done even after a `failed`
  finish. `dms.unpack_stale` and `lock.held` let the record rest for 10 minutes in memory: the lock
  is freed, no `failed`, and resting records never count towards exit code 5.
- The downloaded archive is checked against the `content.sha256` read before; a mismatch frees
  the lock, and three in a row on one record list it for 4 hours. An archive that is gone, not
  readable or without a valid `content.sha256`, and a record whose `documentId` is no object id,
  list the record for 24 hours; a gone record, and one settled with an unknown `done` mark, rest
  for 10 minutes. A changed setup also drops the entries for unreadable documents (every mode).
- `dms.outermost_not_unpacked` on `dms:addParts` is waited for like `dms.archive_waiting`.
- The skip-list probe at start reads a listed record's archive through `documentId`.
- A kept finish whose record is gone is deleted; after a try that did not get through it waits a
  minute; failures to lock its record log once per file in 10 minutes.
- Answers of `dms:render`: `done` (settled, counted as a success), `dms.md_present` (the same),
  `dms.content_changed` and `version.changed` (freed; listed after three in a row),
  `dms.bad_binding` and `dms.too_many_images` (listed for 24 hours), `lock.held` (rests),
  `dms.bad_stage` (exit code 2), `imagesOmitted` (a log line).
- Documents that are gone, not readable or without a valid `sha256` list the record for 24 hours.
- An upload refused for the account's limits rests the record and takes no new work for a minute.
- A refusal of `dms:render` without a way of its own, a record that cannot be prepared, and a record
  without `_version` rest for 10 minutes; three refusals in a row list the record for a day.
- `poor` never carries images; the note is redacted; on a stop every held lock is freed.
- **Token changes while running** (`i3cm-drone`, `i3cm-scan`, `i3cm-imap`). A timer thread reads
  the token file every 60 s (`I3CM_TOKEN_TICK`); a new token is taken at once and confirmed with
  `GET /v1/drones/me`, repeated on every tick until the change is decided. The previous token is
  kept until then and taken back when the core refuses the new one; a refused token is not taken
  again while the file still holds it. A call refused with `auth.invalid_token`,
  `auth.revoked_token` or `auth.expired_token` is repeated once with the token another thread took,
  or after the pending change is decided, or with a new token from the file. With a container
  starter's token bridge a timely file change causes no refusal at all.
- **Exit code 4**: no token is accepted any more. One thread waits up to 120 s
  (`I3CM_TOKEN_WAIT`) for a new token file, taking no new work meanwhile, then the program ends
  with a log line naming the error id; the importers save their state first.
  `auth.invalid_token` waits only during a token change; otherwise it stops at once as before
  (drone 3, importers 1).
- Lock renewals and releases never wait for a token (they fail fast as infrastructure errors and
  are tried again), a token the timer takes ends the wait at once, the drone cuts the wait to a
  quarter of its `--lock-ttl` (locks are renewed at half their time), and every call whose lock ran
  out during a wait ends as an infrastructure error, never as `failed`.
- `auth.invalid_token` on the first request after the start (before the core ever answered one
  with this token) ends drone and importers at once with exit code 4.
- `I3CM_TOKEN_TICK` and `I3CM_TOKEN_WAIT` that are no whole number, a tick above 600 s and a wait
  of 0 get a log line.
- The importers acknowledge their token with the first request of a run (`GET /v1/drones/me`;
  404 `drone.not_a_drone` counts as an answer); `i3cm-scan --watch` decides a pending change at
  the start of every round.
- New crate `crates/token` (`i3cm-token`): the kernel's client with the token's lifetime handled,
  under the same name and calls.
- Job mode: `--closed-id ID` (repeatable; `closedIds` in the drone's settings): refusals of the
  input or done operation that say the job is closed already. No fail operation, the lock is
  freed, one log line, the job counts as done and rests for 10 minutes; with one set,
  `object.not_found` naming the job itself at the input operation too. Without the setting
  nothing changes.
- Job mode: warnings in the answer of the done or fail operation (for example
  `mail.cannot_freeze`) are logged, one line each (control characters replaced, at most 20); they
  never change the outcome.

### Changed

- The kernel's client is pinned to a commit that holds the previous token until the new one is
  confirmed (`confirm_token`, `token_pending`).
- A revoked or expired token no longer stops the drone at once with exit code 3 (importers: 1):
  it waits for a new token file and ends with exit code 4 when none comes.

### Fixed

- The unpacker uploads an archive entry that sits in a folder under the
  last segment of its path; the core refuses file names with path
  separators, so such archives used to fail as a whole. The full path
  still goes to the module.
- The docling tool version is recorded without its "Docling version:"
  label.

## [0.2.0] - 2026-12-08

### Changed (breaking)

- **Kernel 0.12 only.** Drones and importers hand over files as pickup tickets (`POST
  /v1/upload-tokens`, then the upload endpoint); a core before 0.12 stops them with
  `upload.kernel_too_old`. There is no fallback to the older upload ids.
- **State files.** The importers' state files hold tickets, upload counts and the new status
  `pending`; 0.1.x cannot read a state file once an entry is `pending`. Keep a copy of the state
  files from before the switch to be able to go back.

### Added

- Pickup tickets kept in the importers' state files (mode 600) from the moment the upload gives
  them; a repeat after a break sends the same body under the same key. `idempotency.conflict`
  books nothing and waits for a second key; at most `--max-uploads` (default 3) new uploads per
  item in 24 hours, a failed item included; a try that provably left nothing in the core is taken
  back.
- One log line for each ticket no operation took (`ticket forgotten`) and for each upload whose
  answer was lost (`upload interrupted`); tickets and upload tokens are redacted in every error
  text.
- A skip list on disk (`skip-<filter>-<hash>.json`, per filter and worker) for objects a drone
  cannot work on for a while (frozen, texts refused for lack of `derive`, `ticket.invalid` twice, a
  render key that stays taken). A list under the name of earlier builds (`skip-<filter>.json`) is
  taken over by each worker of the filter, without its frozen entries, and left in place; delete
  it once every drone of the filter has run.
- Exit code 5: the filter offers only listed objects, a full window three rounds in a row.
- Transparent images are laid onto white before `img2pdf`, in a child process with limits,
  keeping their resolution; animations go as they are.
- The drone always reads its entry (`GET /v1/drones/me`) at start, for the mode and the skip
  list's fingerprint.

### Exit codes

- Drone: 0 normal end, 2 bad arguments or start-up error, 3 stopped on a refusal for every object,
  5 halted on the skip list.
- Importers: 0 normal end, 1 stopped on a refusal for every item, 2 bad arguments or an unusable
  state file.

## [0.1.5]

- SMTP: one lane per mailbox with bounded connections; a lane survives a panic.

## [0.1.4]

- SMTP: each mailbox is paced by its send rate, down to one per minute; `--smtp-rate-max`.

## [0.1.3]

- `convert`: HTML from LibreOffice above 32 MiB is skipped, not fetched.

## [0.1.2]

- HTML beyond the limits of the text library is skipped, not failed; plain Markdown and HTML to
  Markdown from the shared text library.

## [0.1.1]

- Unpacker: an archive whose parts could not be finished is skipped; the last, minimal finish
  also after a skipped one.

## [0.1.0]

- First release: the drone frame (core, files and job modes), the workers (`ocrmypdf`,
  `docling`, `convert`, `text`, `textlayer`, worker components), TNEF and archive unpacking in a
  limited child process, the scan and IMAP importers.

[0.2.0]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.5...HEAD
[0.1.5]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/i3cm-org/i3cm-drones/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/i3cm-org/i3cm-drones/releases/tag/v0.1.0
