# Importers

Two importers bring outside data into the core: `i3cm-scan` (a scan folder into dms) and
`i3cm-imap` (IMAP folders into mail). They run under a drone account of their own, like a drone.
Flags and exit codes are in [configuration.md](configuration.md#i3cm-scan); the reasons in
[decision 0006](../decisions/0006-idempotency-from-business-facts.md) and
[decision 0007](../decisions/0007-importers-read-only-towards-their-source.md).

Both share these rules:

* **Read-only towards the source.** The scan importer never changes the folder unless told to
  move files to a receipt folder; the IMAP importer opens folders with `EXAMINE` and fetches with
  `BODY.PEEK[]`, so no flag is set and nothing is moved or deleted.
* **A state file** (mode 600, written atomically through a temporary file with the extension
  `.tmp`) records what was handled. A lock file next to it keeps a second importer off the same
  state file: the state file's extension is replaced by `.lock` (`scan.json` → `scan.lock`), and
  the importer holds an exclusive `flock` on it. The operating system drops the lock however the
  process ends, so a lock file left behind does not block. Give state files of different importers
  different base names in one directory: `a.json` and `a.state` would share `a.lock`. Without a
  state file an importer starts fresh; a state file it cannot read or parse ends it with exit
  code 2, so a damaged file never makes it import everything again.
* `i3cm-imap` writes each upload through a private temporary file next to the state file, again
  with the extension replaced (`imap.json` → `imap.upload.tmp`), and removes it afterwards.
* **Idempotency from business facts.** Every write carries a key derived from what identifies the
  item; a retry after a break sends the same body under the same key
  ([decision 0015](../decisions/0015-idempotency-with-pickup-tickets.md)). Beyond the core's replay window, the
  modules' own duplicate checks (`dms.duplicate`, `mail.duplicate`) catch a repeat.
* **Tickets in the state file.** Every pickup ticket is written to the item's entry as soon as its
  upload returns it, before the call that names it. After a lost answer the next try sends the
  same body (same ticket, same key) and uploads nothing new. The entry has the status `pending`
  while it holds tickets; `retry_at` (seconds since 1970) holds it back until then.
* **Answers that need another try.** `ticket.invalid`: the tickets are forgotten, the item is
  uploaded anew and sent under the same key, once per round; a second `ticket.invalid` leaves it
  `pending` for the next round. `idempotency.conflict` books nothing: the entry keeps its
  tickets. Neither importer takes a second key for the same item (the module could store it
  twice): i3cm-imap sends the same body under the same key once more after 15 minutes and books
  the message as `duplicate` after the second conflict (an entry an earlier version left on its
  second key, `second_key`, goes under the first key again). i3cm-scan: after the first conflict it sends the same body under the same key once more after
  15 minutes, after the second it books the file as a duplicate (see below). In i3cm-scan `idempotency.in_progress` (the call under the key still runs once the client's own
  repeats are used up) ends the round like a network break: the tickets stay and the stored body
  goes again later; i3cm-imap treats it as a passing answer of one message (see its answers
  below). An item is uploaded anew at most `--max-uploads` times (default 3) in 24 hours
  (`uploads` keeps the start times); beyond that it waits. The limit holds for a `failed` item as
  well: it keeps its count, and once the count is used up it waits (`retry_at`) until the oldest
  upload is a day old; only `imported`, `duplicate` and `skipped` clear the count. Every new upload counts, also one whose
  answer was lost, and the count is saved before the upload starts; resuming an interrupted
  session adds none. A try is taken back when the error proves that nothing reached the core: no
  connection (DNS, connection refused), the core's answer that it did not take the request
  (`server.busy`, `tenant.syncing`, `upload.too_many`, `upload.staging_full`, `ticket.too_many`,
  also on the request for an upload token), or a stop (token, rights, a kernel before 0.12), and only
  while no upload session was opened: once a large file's session is open, such an error may come on
  a later part after the core took earlier ones, and the try counts (`i3cm-scan` keeps the session
  and resumes it; `i3cm-imap` uploads anew). A
  bare 5xx, a reset or a timeout may come after the core stored the upload and still counts, so an
  outage does not use up an item's uploads, but a flaky link that loses answers cannot upload it
  without end.
* **State files and 0.1.x.** A state file written by 0.2 cannot be read by 0.1.x once an entry is
  `pending`: 0.1.x does not know that status. To be able to go back, keep a copy of the state
  files from before the switch to 0.2.
* **Log lines.** Every ticket given up is logged as `<importer>: ticket forgotten: <cause>; <n>
  bytes`, every interrupted upload as `<importer>: upload interrupted: <cause>; <n> bytes`. The
  ticket itself never appears in a log line, a note or the state file's notes.
* **Stops.** A refusal that holds for every item (401, 403, `rights.denied`, an inactive module)
  stops the run with exit code 1, and so do five equal failures in a row. Network and server
  trouble end the round with nothing booked as done; the next run continues.
* **Token** from `--token-file` (mode 600 or 400), never from argv. The file is read again every
  60 s and after a refused token; the first request of a run (`GET /v1/drones/me`) acknowledges the
  token, and a new token is confirmed the same way. A revoked or expired token waits up to 120 s
  for a new file; when none comes, the state is saved and the run ends with exit code 4 (see
  [tokens.md](tokens.md#token-changes-while-running)).

## i3cm-scan

```sh
i3cm-scan --dir /srv/scans --channel <scanner channel id> --server https://i3cm.example \
          --token-file /etc/i3cm/scan.token --state /var/lib/i3cm-scan/scan.json \
          [--receipt /srv/scans-done] [--watch 60]
```

Per round the importer walks `--dir` (sorted, symlinks not followed; names starting with `.` or
`~`, ending in `.tmp`, `.part`, `.crdownload`, and `Thumbs.db` left out) and handles each file
that is new, changed (size or modification time) or failed before (within the upload limit), once it has not changed for
`--settle` seconds (default 30).

| Step | What |
|---|---|
| media type | from the first bytes (PDF, TIFF, JPEG, PNG, WebP, GIF; BMP only with the extension `.bmp`), else from the extension checked against the content (DOCX, XLSX, PPTX, ODT, ODS, ODP, DOC, XLS, PPT, RTF), else from the extension (TXT, MD, CSV, HTML); otherwise `skipped` |
| upload | with media type and file name, no key; an interrupted session is resumed with the missing parts only (same content only) |
| import | `dms:import {ticket, mediaType, filename, channel}`, key from `i3cm-scan`, `v1`, channel, SHA-256; on `dms.duplicate` the ticket is forgotten with a log line |

| Status in the state file | When |
|---|---|
| `imported` | `dms:import` answered; `document` names the document, `duplicateOf` if dms linked a duplicate |
| `duplicate` | `dms.duplicate`; `document` names the existing one |
| `skipped` | empty file, larger than 16 GiB, unknown media type, or a final refusal (`upload.too_large`, `dms.bad_params`, `dms.unsupported_media_type`, `content.bad_media_type`) |
| `failed` | any other refusal; the ticket stays (a refused call leaves it valid), so the next round sends it again without a new upload; a ticket that expired meanwhile (`ticket.invalid`) is dropped and the file uploaded once more. At most `--max-uploads` uploads, and as many refused imports under a kept ticket (`refused`), in 24 hours, then it waits for `retry_at` |
| `baseline` | in the baseline pass of `--baseline-before`, a file whose modification time lies before the baseline: booked with size, modification time and SHA-256, not uploaded, not imported, not moved to `--receipt`; afterwards taken again only when its size or modification time changes: touched with the same content it stays `baseline`, with new content it is imported as a new file |
| `pending` | holds a `ticket` (or an `upload` session to resume), or waits for `retry_at`; also after `room.protected` (`400` from kernel 0.13.0-beta.6, `403` from beta.7, never taken as a refusal of rights: the target room is protected for now): the ticket stays, the same import goes again after 15, 30, then 60 minutes, no new upload, never `failed`; a ticket that expires meanwhile (`ticket.invalid`) brings one new upload of the same body under the same key. Also after `409 dms.channel_paused` (an administrator paused the channel): no attempt counts, the round ends at once (so the pause costs no further uploads), and the same body goes again under the same key after 10 minutes; the pause is kept in the state file (`paused_until`, `paused_why`), so single runs from a timer keep it too. Until the wait is over no round sends any file: a single run ends at once with exit code 0, without a request to the core, and a JSON line with `paused`; `--watch` keeps waiting. After the wait the first file sent is one that holds a ticket, the probe, picked before `--max` counts; any answer to it other than a new pause ends the pause, and the other files follow. When no waiting file holds a ticket, or no round reaches one (the file left the folder or changed), the pause ends, so it never holds forever. A dry run ignores the pause. The round's JSON line names it as `paused` |

**Channel.** A scanner is a dms channel (of kind `scanner`); since dms 0.7.0-alpha.3 a scan
source of an earlier version is a channel with the same id. `--channel ID` names it; `--source ID`,
its former name, is still taken (with a line on stderr). The importer reads the version of dms at
start and every 10 minutes and names the channel in `dms:import` as dms expects it: `channel` from
dms 0.7.0-alpha.3 on (which refuses `source` with `dms.bad_params`), `source` before it (dms 0.5.x
and 0.6.x); while the version cannot be read, or dms is listed without a version, `channel`, and
the version is read again before each import until it is known. When dms refuses the very name
sent (`dms.bad_params` naming `source` or `channel`), the importer reads the version again, logs
one line and sends the call once more with the other name under the same key; refused again,
the file is handled as for any refusal. So the importer and dms can be updated in either order. The start line on stderr names the parameter chosen and why. The key and the state
file do not depend on the name sent: a state file of an earlier version goes on without new
uploads. The JSON line of each round names the channel as `channel` and, in 0.7.5 only, also
as `source`.

**Taking over a folder imported elsewhere (`--baseline-before DATE`).** On a first run without a
state file i3cm-scan uploads every file in the folder. When the old files are in dms already (from
another importer), dms 0.8 stores the repeated content as a document of its own with
`duplicateOf`. To avoid that, start the new state file with `--baseline-before DATE`
(`YYYY-MM-DD`, meaning 00:00 UTC, or an RFC 3339 time). The first round then runs the baseline
pass (a `DATE` later than now is refused with exit code 2): every file of the folder whose modification time lies before DATE is booked as `baseline`,
with its size, modification time and SHA-256, so each such file is read once (a line on stderr
every 1,000 files), but without upload or import call; `--max` does not count them. Files at or
after DATE go the normal way, in the same round, after the pass. Each run while the pass is open,
and the run that closes it, says on stderr how many it booked (`i3cm-scan: baseline pass: 1234
files modified before 2026-01-01T00:00:00Z booked as baseline, not uploaded`) and counts them as
`baseline` in the round's JSON line (which may be 0); while the pass is open, or when old files
could not be read, the JSON line also has `baseline_open` (true or false) and `unreadable` (their
number).
The state file keeps the value (`baseline_before`), whether the pass is done (`baseline_done`) and
the count so far (`baseline_count`):

* **Resumable.** The pass saves the state every 1,000 files. A run that is stopped or killed
  leaves the pass open; the next run goes on with the files not in the state yet and never reads
  a booked file again, then imports as usual.
* **Old files it cannot take yet.** Old files that cannot be read (their metadata or their
  content) are named in one line, `WARNING: N old files could not be read: <file>, … and M more;
  the baseline pass stays open …` (at most ten, by the token with `--no-names`); an old file that
  has not settled yet (changed within `--settle`) likewise keeps the pass open and is taken by a
  later run. While the pass is open, no file with a modification time before DATE is imported,
  so no duplicate slips in: the next run takes every old file not in the state yet, those left
  over and also those that arrived in the meantime with an old modification time, which are
  booked as `baseline` too, not imported. A single file that stays unreadable keeps the pass open
  for good; repair or remove it to close the pass.
* **Once done, done.** When a pass took every old file, it is closed for good. A file that turns
  up later goes the normal way, also when its modification time lies before DATE (a copy that
  kept its old time): it is new in the folder, so it is imported.
* Later runs may give the same value or leave the flag out, so a timer can keep one command line;
  a run without the flag goes on with an open pass under the stored value. Another value, or the
  flag on a state file started without it, ends the run with exit code 2 and a message, before
  anything is sent.
* A dry run shows the count and writes nothing, as always.
* A `baseline` file that changes later (size or modification time) is read again: with the same
  content it stays `baseline` (counted as `touched`), with new content it is imported as a new
  file.
* Pauses, tickets and the probe are not affected.
* i3cm-scan 0.7.9 and earlier refuse a state file with `baseline` entries (exit code 2, the state
  file is not usable: an unknown status) rather than starting over; they ignore the three new
  fields.

**Touched, not changed.** A file whose size or modification time changed is read again. When its
entry is `imported`, `duplicate` or `baseline` and the SHA-256 is the one stored, only size and
modification time are updated: no upload, no call, status and document stay, and the round counts
it as `touched`. Sending it again would store a second document once the key's answer is gone
after 24 hours. New content goes the normal way; `skipped` and `failed` files are taken again as
before.

**Logs without file names (`--no-names`).** The importer's own lines on stderr then name a file
by `f:` and the first 12 hex digits of the SHA-256 of its path relative to `--dir` (stable for the
same path) instead of the path. Texts that come from the core, dms or the system (an error's
description, a failed entry's note) are printed as received, but the file's relative path and its
file name (each when four characters or more) are replaced in them by the same token; a text may
still name a file in another form. The JSON line on stdout names no file of its own; its `infra`
text is replaced in the same way. The state file (mode 600) keeps the paths.

**Another run on the state file.** When another run holds the state file's lock, i3cm-scan and
i3cm-imap end at once with exit code 75 (try later), not 2 (a state file that is not usable).

**A channel that takes nothing.** `404 dms.bad_channel` (the channel does not exist, is not
visible, or has no room), `409 dms.channel_retired` (the channel is out of use) and
`dms.reserved_room` stop the importer at once (exit code 1), as a refused token or missing rights
do: the configuration is wrong, not the file. The file keeps its ticket; nothing else is sent.

**Files an earlier version skipped.** i3cm-scan 0.7.4 and earlier sent `source` to every dms;
dms 0.7.0-alpha.3 and later refused it, so those files are booked `skipped`, which is final. A
skipped file is taken again only when its size or modification time changes. To import them,
keep the state file and touch the skipped files (for example `touch` on each path the state file
books as `skipped` with `dms.bad_params`); the next round imports them, and files that did arrive
are left alone. Do not start over with a fresh state file: files that arrived before are then
uploaded again, and dms may keep the repeated content as a second document.

The state file names its channel; a state file of another channel is refused. With
`--receipt DIR` an imported or duplicate file is moved there, keeping its relative path and never
overwriting (a taken name gets a number before its extension: `a.pdf`, `a.1.pdf`, `a.2.pdf`, …). The receipt folder must be outside `--dir` and on
the same file system. Each round prints one JSON line with the counts.

The key follows the content, not the name: the same content under two names in one channel is one
document, and a new key comes only with new content. A second file with the same content sends
another body (its own ticket and name) under the same key, so it gets `idempotency.conflict`.
The core keeps the answers of successful calls only, so a conflict means the content is in dms
already (or its call still runs). The first conflict books nothing: the same body goes once more
under the same key after 15 minutes. The second books the file as `duplicate`, with `document`
naming the document of another file of the state with the same content when there is one (else
without), and forgets its ticket with a log line; it is not sent again. Waiting longer would not
help: once the key's answer is gone after 24 hours, dms would take the same body again and store a
second document (`duplicateOf`), as it does under a new key. i3cm-scan 0.8 and earlier sent such a
file under a second key; an entry an earlier version left so (`second_key`) goes under the first
key and follows this rule.

## i3cm-imap

```sh
i3cm-imap --secrets /etc/i3cm/secrets.json --folders all \
          --server https://i3cm.example --token-file /etc/i3cm/imap.token \
          --target-mailbox <mail:Mailbox id> --state /var/lib/i3cm-imap/imap.json
```

### The connection

With `--target-mailbox` (and `--server`, `--token-file`, no `--mailboxes`), the connection comes
from that `mail:Mailbox` in the core:

| Attribute | Meaning |
|---|---|
| `server` | `host` or `host:port`, 993 by default; no IPv6 literals |
| `imapSecurity` | optional (mail 0.16): `"tls"` (implicit TLS) or `"starttls"`, on any port; comes first. Any other value refuses the mailbox |
| `starttls` | optional, `true` (or `"true"`): STARTTLS on any port, if `imapSecurity` is absent (a server without STARTTLS is refused) |
| `account` | the login |
| `credentialRef` | the key of the password in the secrets file |
| `access` | empty or `imap-password`; any other value is refused |
| `connection` | must be empty; a mailbox reached through a connection is refused |

Only the password stays local. The state file and the keys of imported messages follow the
mailbox's id, so a rename in the core changes nothing.

The mailbox's switch `fetch` (mail 0.24) is read at the start of every run, also when a
`--mailboxes` file gives the connection: `false` ends the run at once, before any IMAP login,
with exit code 0, the state file untouched, and the summary line
`{"mailbox": …, "fetch": false, "handled_now": 0}`. A missing switch or `true` means fetch. A
run already logged in when the switch changes fetches to its end. With a `--mailboxes` file a
mailbox the core cannot give is logged and fetched as before.

Without a target mailbox in the core (`--room`, or a dry run without `--server` and
`--token-file`), or to keep a state file written under another name,
`--mailboxes mailboxes.json --mailbox <name>` names it instead:

```json
[{"name": "office", "server": "imap.example.org", "port": 993,
  "account": "office@example.org", "secretRef": "office"}]
```

An entry may carry `"imapSecurity"` and `"starttls"` as in the core. Only TLS with certificate
check is supported; an entry with `"tls": false` is refused.

**Opening the connection.** Before it connects, the importer logs `connecting to <host>:<port>`
(no account, no password) and the mode, chosen in this order (the attributes in the core, or the
entry in `--mailboxes`):

1. `imapSecurity`: `"tls"` is implicit TLS, even on port 143; `"starttls"` is STARTTLS on any
   port. Any other value (`"none"`, `"TLS"`, `true`, …) refuses the mailbox with
   `mailbox <id>: imapSecurity "<value>" refused` (exit code 2); an empty value counts as absent.
2. `starttls: true`: STARTTLS on any port.
3. The port: 143 uses STARTTLS, every other port implicit TLS.

Plain text is never used. Opening the TCP connection may take `--connect-timeout` seconds (default 30); every
read and write on the socket afterwards, the TLS handshake and the greeting included, may stall for
at most `--io-timeout` seconds (default 120). A stall then becomes an error, logged and ended like
any other connection failure (exit code 2; the next timed run tries again), instead of a hang.

**Certificates.** The server's certificate is checked against the system's root certificates
(rustls with `rustls-native-certs`, not a built-in list): on Linux the usual CA bundle of the
distribution. `SSL_CERT_FILE` (a PEM file with any number of certificates) replaces them, and
`SSL_CERT_DIR` (an OpenSSL hashed directory) as well; use them to trust a private or test CA. A
container image needs a CA bundle, or one of these variables, or no certificate verifies.

### What is imported

* **Folders:** `--folder` (repeatable, default `INBOX`), or `--folders all`: every selectable
  folder, INBOX first, then by name. Folder names are decoded from IMAP's modified UTF-7, the
  separator becomes `/`.
* **Special folders** go to mail under fixed names in `folder`, whatever the server calls them:
  1. by their attribute (RFC 6154): `\Trash` → `Trash`, `\Drafts` → `Drafts`, `\Junk` → `Junk`;
  2. without one, only by these names (case ignored): Trash, Deleted Items, Gelöschte Elemente,
     Papierkorb → `Trash`; Junk, Spam, Junk-E-Mail → `Junk`, at any depth; Drafts, Entwürfe →
     `Drafts` only at the top or right below INBOX (`INBOX/Drafts`), so `Projects/Drafts` keeps
     its name. Any other folder keeps the server's name;
  3. folders below a special folder keep their path under the fixed name (`Junk/Old`); a special
     folder below another folder (`INBOX/Spam`) becomes the fixed name as a whole (`Junk`).

  mail leaves mails in `Trash`, `Drafts` and `Junk` unfrozen.
* **Which special folders `--folders all` takes:** junk and drafts (and what lies below them)
  are imported; trash and what lies below it is left out unless `--include-trash`. `--skip-junk`
  leaves junk out for this mailbox. Folders named with `--folder` are imported as asked, under
  their fixed name, `--skip-junk` or not. The importer lists the folders to learn their
  attributes; if that fails with `--folder`, it says so and goes by the names alone (with
  `--folders all` it stops).
* **State and keys** stay at the server's folder names; only `folder` in the body sent to mail
  changes. Renaming a folder on the server starts it again under the new name.
* **Per folder** the state keeps UIDVALIDITY and every UID handled. When UIDVALIDITY changes, the
  folder starts again. Deferred messages are tried again on every run, failed ones within the
  upload limit.
* **Fetching:** groups of at most `--batch` (20) messages and 64 MiB.
* **Key** per message: `i3cm-imap`, `v3`, target, mailbox, folder (the server's name), UIDVALIDITY, UID.
* **`--new-only`:** the first such run records the highest UID of each folder and takes only
  messages above it, for a standing run next to a mailbox imported only in part.

### Target mailbox

`mail:import {mailbox, ticket, receivedAt, folder, flags, folderUse?, messageId, origin: "imap"}`:
every original goes as a pickup ticket, alone, whatever its size (mail reads the origin since 0.16;
an older mail ignores it).

* **Folder role (`folderUse`, mail 0.27).** Sent only when the server names the folder's role:
  its own attribute (RFC 6154) `\Sent` → `sent`, `\Drafts` → `drafts`, `\Trash` → `trash`,
  `\Junk` → `junk`, `\Archive` → `archives`, `\All` → `all`; with more than one, the first of
  sent, drafts, trash, junk, archives, all counts, whatever the order in LIST. The folder `INBOX`
  (any case) is always `inbox`, whatever attributes it has. Nothing for `\Flagged`, for a folder
  known only by its name (the list of common names that gives the fixed folder names), or for a
  folder below a special one without an attribute of its own. The attribute comes from LIST, also for folders named with `--folder`. The fixed
  folder names are not affected. `direction` is never sent: a folder proves no direction, as mails
  can be moved there.

* **Rights.** The importer's drone account gets mail's profile `mail:fetcher`, assigned without
  a room: it reads the mailboxes and may deliver mails into them, but reads no mail (mail's
  interface documentation). An account that should also read the mails gets `importer` instead.
  Only `--target-mailbox` follows mail's delivery contract; `--room` is the older contract.
* **One run per mailbox.** The lock file keeps a second importer off the same state file, not off
  the same mailbox: never let two runs with different state files fetch the same mailbox (or the
  same folder), as mail does not serialise imports into one mailbox.
* **Duplicates.** After `mail.duplicate` (or `integrity.not_unique` naming the mail) the importer
  records where it found the message as well: `mail:addSource {mail, origin: "imap", account,
  path, folder, folderUse?}` with the mailbox's IMAP account and the folder as sent to mail (special folders under
  their fixed names) as both `path` and `folder` (mail 0.27 fills a missing folder of a mail that
  is not frozen from `folder`, never from `path`; an older mail ignores it), under a key of its own per message. With a `--mailboxes` file the account
  comes from that file: spelt otherwise than at the mailbox object, it only adds a superfluous
  source record, never a second mail. `created: false` is fine. A passing answer (`room.protected`,
  `400` or `403`, `lock.held`, `version.changed`, `idempotency.in_progress`, `order.aborted`,
  `mail.ambiguous_mailbox`) keeps the message `pending` with the mail named, and only `addSource`
  goes again, after 2, 4, 8, … minutes, at most an hour; `order.retry` and `tenant.busy` end the
  run as infrastructure, a refused token or missing rights stop it, and the next run calls only
  `addSource`. `dms.channel_paused` and `module.upgrade_pending` end the run as for `import`
  (below). `mail.not_importer`, which mail also answers in a protected room until a later mail
  answers `room.protected` there, is passing for 24 tries on the same ladder (about 20 hours); after them, and at
  once for an older mail without the operation (`module.unknown_operation`) or any other refusal,
  the duplicate is booked without the source and a `WARNING` logged: only the note of the
  further origin is lost.
* **Answers of `import`** (mail's delivery contract):
  * stop (exit code 1, the message keeps its ticket): `mail.not_importer`, `mail.not_a_mailbox`,
    `dms.channel_retired`, `mail.no_room`, a refused token or missing rights;
  * wait for the whole mailbox: `dms.channel_paused` and `module.upgrade_pending` end the run
    without a failure (the JSON line names it as `paused`, exit code 0; no further folder); the
    message keeps its ticket. The pause is kept in the state file (`paused_until`): for 10
    minutes every run ends at once with exit code 0, before the IMAP login and without an
    upload, printing only `{"mailbox", "paused", "handled_now": 0}`. After them a run sends only
    messages that hold a ticket (the same body under the same key, chosen before `--max`, also
    below a `--new-only` baseline) until one gets an answer other than a pause, which ends the
    pause; messages without a ticket wait for a later run. When no such message comes in a run
    (it left its folder, its folder is not fetched) or none exists, the pause ends; at worst one
    upload sets it again;
  * passing, never final: `order.aborted`, `version.changed`, `lock.held`,
    `idempotency.in_progress`: the ticket stays, the same body goes again under the same key
    after 2, 4, 8, … minutes, at most an hour; `order.retry` and `tenant.busy` (which the client
    repeats itself first) end the run as infrastructure, and the same body goes in the next run;
  * `room.protected`: as below;
  * `ticket.invalid`, `upload.not_found`, `upload.consumed`: a new upload, the same key.

* `messageId` is the message's `Message-ID` header without angle brackets, read from the fetched
  message (folded lines joined; left out when there is none or it holds spaces). Mail uses it to
  find a message, never to refuse one.
* A message above 16 MiB: mail keeps it uncut and answers `cut: "pending"` (the cutting drone
  cuts it); the entry is `imported` with the note `cut pending`. A mail that does not take such
  originals yet answers `mail.too_large`: the message is `deferred` and tried again after a day,
  and the run goes on. The importer never sends a stripped copy or parts.
* A message above 512 MiB is kept as `deferred` and tried again on every run.
* Until an answer settles it, the message's entry holds `held`: the ticket, and `folder`, `flags`,
  `received_at` and `folder_use` as first sent, so a repeat sends the same body even when the flags changed in
  between. An interrupted run uploads only when no ticket is held. A stripped copy or parts held
  by an earlier version are forgotten with a log line and not sent.
* Messages an earlier version booked as `skipped` with `mail.too_large` or `mail.too_many_parts`
  are tried again, at most 20 a run.

With `--room` (older mail contract) the original goes as base64 (`{room, base64, receivedAt}`) up
to 25 MiB; larger messages are `deferred`.

| Status | When |
|---|---|
| `imported` | imported |
| `duplicate` | `mail.duplicate`, or the core's uniqueness check on the mail's content hash (then the source via `addSource`, see above), or a second `idempotency.conflict` |
| `skipped` | `mail.too_many_parts` (final), or a dry run |
| `deferred` | larger than the target takes, or `mail.too_large` from a mail without the cutting path (again after a day) |
| `failed` | any other refusal; tried again on every run, at most `--max-uploads` uploads in 24 hours, then it waits for `retry_at`; `held` keeps the count and the body's parts, no tickets |
| `pending` | holds tickets, or waits for its `retry_at` (the first conflict, a passing answer, a paused channel, an `addSource` still to call (`source_of`), upload limit, or `room.protected`, `400` or `403`, never taken as a refusal of rights: the target room is protected for now; the tickets stay and the same import goes again after 15, 30, then 60 minutes, no new upload, never `failed`; a ticket that expires meanwhile (`ticket.invalid`) brings one new upload of the same message under the same key) |

The account's staging limits (`upload.staging_full`, `ticket.too_many`) are infrastructure:
the run ends and continues later. Each run prints one JSON line with counts, bytes and messages
per minute.

## Secrets files

The IMAP importer and the SMTP drone read passwords from a secrets file. It maps a credential
reference to a password, plainly or bound to hosts:

```json
{
  "office": {"password": "…", "hosts": ["imap.example.org", "smtp.example.org"]},
  "legacy": "…"
}
```

* The file must not be accessible to group or others (mode 600 or stricter), or the program
  refuses to start.
* A password never appears in a log or an error. A missing reference and a binding that does not
  fit give the same message, so whoever may edit a mailbox cannot probe which references the file
  holds.

### Host binding

Server and reference of a mailbox come from the core, so whoever may edit a mailbox could point
it at a host of their own. Therefore:

| Entry | Host named by the core | Host from a local `--mailboxes` file |
|---|---|---|
| bound (`{password, hosts}`) | sent only if the host is in `hosts` (exact names, case ignored, no wildcards) | the same |
| plain | sent, with a warning once per reference and host; refused with `I3CM_BOUND_SECRETS_ONLY` | sent |

`I3CM_BOUND_SECRETS_ONLY=1` (any value but empty or `0`) refuses unbound passwords where the core
names the host. It is opt-in and recommended for new deployments; whether it becomes the default
is open ([decision 0020](../decisions/0020-host-bound-passwords.md)).

A binding is by host (punycode for international names), not by port. A mailbox whose SMTP
access falls back to `credentialRef` (no `smtpCredentialRef`) needs its SMTP host in `hosts` too.

## Running the importers

* Run one importer per state file; give each mailbox and each scanner channel a state file of its own.
* `i3cm-scan --watch N` runs until stopped; `i3cm-imap` runs once per call, so start it on a timer.
* Both keep the state after every item; killing them at any point loses at most the item in hand,
  which the idempotency key makes safe to repeat.
* Their drone accounts need the right profiles: the dms module's profile that may call
  `dms:import` into the scanner's channel, the mail module's profile that may call `mail:import` into the
  mailbox. The profile names belong to those modules; see their documentation.
