# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) (before 1.0, a minor version may break).

## [Unreleased]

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
- **`mdplain` is no longer sent** with `dms:finishUnpack`; dms cuts it from `md`.
- **Kept finishes** live in `<out>/work/pending.unpack-rec/<record>.json` and are replayed under a
  lock on the record. The old directory `pending.unpack/` is left alone and named in a log line
  at start; let it run empty before the switch.
- **The unpacker's skip-list file carries `"format": 2`.** Such a file without it loses all its
  entries once at start (its ids named archives, not records). Other drones' files are unchanged.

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
  for 10 minutes. A changed setup also drops the entries for unreadable archives.
- `dms.outermost_not_unpacked` on `dms:addParts` is waited for like `dms.archive_waiting`.
- The skip-list probe at start reads a listed record's archive through `documentId`.
- A kept finish whose record is gone is deleted; after a try that did not get through it waits a
  minute; failures to lock its record log once per file in 10 minutes.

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
