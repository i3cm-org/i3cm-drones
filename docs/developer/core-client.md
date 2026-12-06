# The core client (`crates/core-client`)

`i3cm-core-client` is the client for the i3cm core as drones and importers use it, cut to what
they need. It is synchronous on purpose (`ureq`): a drone does one thing at a time per thread, and
a blocking client keeps that simple to reason about. This page describes the crate as it is on
`main`. A successor lives in the kernel repository and is planned to replace it with kernel 0.12
(see [Planned](#planned)).

## Client and token

```rust
let client = Client::from_token_file("https://i3cm.example", Path::new("/run/secrets/token"))?;
```

* `from_token_file` reads the token from a file that group and others cannot access (mode 600 or
  400); any other mode is refused with a hint (`chmod 600 …`). There is no way to pass a token
  through argv in the programs of this repository.
* The token goes as `Authorization: Bearer …`. Neither the token nor a password ever appears in
  `Debug` output.
* Timeouts: 10 s to connect, 600 s to read an answer (a long poll sets its own).

## Requests and retries

`get`, `post` (with an optional idempotency key), `delete` and `module_op` share one retry rule:

| Constant | Value | Meaning |
|---|---|---|
| `RETRIES` | 3 | attempts per call while the trouble is infrastructure or `idempotency.in_progress` |
| backoff | 4 s, then 8 s | pause before the second and the third attempt (2 s × 2ⁿ for attempt n = 1, 2) |
| `MAX_RETRY_AFTER` | 60 s | a longer `Retry-After` (seconds) from the core is honoured up to this |

A refusal is final and not repeated. The account's upload limits (`upload.too_many_open`,
`upload.staging_full`) are infrastructure that lasts: the call returns at once (`is_lasting`), and
the caller decides when to come back. A successful answer is a `Reply` with `status`, `body`
(JSON) and `replay` (`Idempotent-Replay: true`: the core answered from its store).

`module_op(module, op, body, key, lock)` calls `POST /v1/modules/{module}/ops/{op}` with
`Idempotency-Key`; `lock` adds `I3cm-Lock` and, if asked, `I3cm-Lock-Release: true`.

## Idempotency

```rust
let key = idempotency_key(&["i3cm-scan", "v1", &source, &sha256]);
```

`idempotency_key` gives 32 hex characters of SHA-256 over the parts joined with NUL. The same
facts give the same key, also after a restart, so a repeat after a broken connection replays the
first answer instead of writing twice. This holds on kernel 0.11; for kernel 0.12 see
[decision 0015](../decisions/0015-idempotency-with-pickup-tickets.md). Callers build keys from business facts:

| Caller | Key parts |
|---|---|
| `i3cm-scan`, upload | `i3cm-scan`, `upload`, scan source, SHA-256 |
| `i3cm-scan`, `dms:import` | `i3cm-scan`, `v1`, scan source, SHA-256 |
| `i3cm-imap`, a message | `i3cm-imap`, `v3`, target, mailbox, folder, UIDVALIDITY, UID |
| drone, `dms:render` | object, content SHA-256, stage, object version when taken, tool, tool version |
| drone, job step | job, lock, step |
| drone, unpack parts | archive, lock, group number, round |

## Uploads

Valid for kernel 0.11 (deleting needs 0.11.1). Kernel 0.12 replaces upload ids with pickup tickets;
see [Planned](#planned).

```rust
let up = client.upload(&path, &sha256, &key, resume_id, &mut |id| remember(id))?;
// up.id, up.sha256, up.size
```

| Constant | Value |
|---|---|
| `SINGLE_LIMIT` | 64 MiB: up to this, one request `POST /v1/uploads?single=1` |
| `PART_SIZE` | 16 MiB per part above it |

Above the limit the client opens an upload (`POST /v1/uploads {"sha256"}`, with the key), reports
its id through `on_open`, sends the parts (`PUT /v1/uploads/{id}/parts/{n}`) and completes it
(`POST /v1/uploads/{id}/complete {"parts", "sha256"}`, key `<key>-complete`). **Resume:** given
the id of an interrupted upload, the client asks the core for its state and sends only the parts
it lacks; a complete one is returned as it is, an unknown one is opened anew. The completed
upload's SHA-256 must match (`upload.checksum_mismatch` otherwise).

`delete_upload(id)` deletes an own completed upload that was never assigned
(`DELETE /v1/uploads/{id}`, core 0.11.1 and later), so it no longer counts against the open
uploads; an assigned one answers `upload.consumed`.

## Downloads

`download(object, out)` streams `GET /v1/objects/{id}/content`; `download_text(object, type, out)`
streams `GET /v1/objects/{id}/texts/{type}`. Both retry infrastructure trouble like the other
calls.

## Error classes

`classify(status, body)` decides on `error_id` first (flat or under `error`), then on the status:

| Variant | When | Meaning |
|---|---|---|
| `Error::Infra` | network; 5xx; 408; 429; `server.busy`, `order.retry`, `tenant.busy`, `tenant.syncing`, `upload.too_many_open`, `upload.staging_full` | nothing is known to be written; try again later; never counts against the item |
| `Error::Auth` | 401; 403; `rights.denied` (the core sends it as 404), `module.inactive`, `module.unknown_operation`, `auth.invalid_token`, `auth.expired`, `mail.kernel_too_old` | about the account or setup, not the item |
| `Error::Refused` | any other 4xx, with `error_id`, `description`, `params`, `hint` | a refusal of this very request |

Helpers:

| Function | True for |
|---|---|
| `stops_all(e)` | `Auth` with 401, an `auth.*` id, `module.inactive`, `module.unknown_operation` or `mail.kernel_too_old`: stop the drone |
| `is_denied(e)` | other `Auth` (403, `rights.denied`): may concern one object only |
| `is_lasting(e)` | the account's upload limits |

`Denials` counts distinct items refused for rights since the last success; at
`MAX_DENIED_IN_A_ROW` (20) a drone stops, so a token that may read a filter but none of its items
does not fetch and refuse the same items until its deadline.

## Locks

| Call | Request |
|---|---|
| `lock_by_filter(filter, limit, ttl)` | `POST /v1/locks {"filter", "limit": 1, "mode": "write", "ttl"}`, up to `limit` times: one lock per object, so releasing one object leaves the others held; stops when nothing is free |
| `lock_object(id, ttl)` | `POST /v1/locks {"objects": [id], "mode": "write", "ttl"}`: all or nothing; `lock.held` if someone else holds it |
| `refresh_lock(lock, ttl)` | `POST /v1/locks/{lock}/refresh {"ttl"}` |
| `release_lock(lock)` | `DELETE /v1/locks/{lock}`: free without writing, after infrastructure trouble |

A lock is released on commit when the result goes with `I3cm-Lock-Release: true`.

## Events

`wait_events(filter, after, wait_s)` long-polls
`GET /v1/filters/{ns:name}/events?after=<seq>&wait=<s>` (wait at most 60 s). Without `after` the
answer starts at the current end (no events, only `next`). An old cursor is refused with
`events.gone`: start again without `after` and read the filter. Each event has `seq`, `kind`
(`enter` or `leave`) and the object id.

## Drone entry and worker packages

* `drone_me()`: `GET /v1/drones/me`, the drone's own entry with the fields of the control panel:
  `id`, `name`, `profiles`, `state`, `idleAfterSeconds`, `deactivated`, `lastContact`, `openLocks`,
  `validTokens`, `errors`, `config`, `queue` (see
  [../tenant-admin/README.md](../tenant-admin/README.md#watching-drones-the-control-panel)).
  Other accounts get `404 drone.not_a_drone`.
* `worker_package(name)`: `GET /v1/workers/{name}/package`; the bytes (at most 64 MiB), the
  signature from `I3cm-Signature` and the version from `I3cm-Worker-Version`. The caller verifies
  the signature.

## Files of an importer

| Function | What |
|---|---|
| `check_private(path)` | refuses a token or secrets file that group or others may access |
| `write_private(path, bytes)` | writes atomically with mode 600, through a temporary file with the extension replaced by `tmp`, then a rename |
| `StateLock::take(state)` | exclusive `flock(2)` on the state path with its extension replaced by `lock` (`scan.json` → `scan.lock`): one worker per state file. The kernel drops it when the process ends in any way, so a lock file left behind does not block |
| `load_secrets(path)` | reads `{reference: password \| {password, hosts}}`, mode 600 or stricter |
| `password_for(secrets, reference, host, host_from_core)` | the password for a host; see [../operator/importers.md](../operator/importers.md#secrets-files) |
| `sha256_file(path)` | SHA-256 as hex, streamed |

## Testing

The feature `mock` provides `mock::Mock`, a stand-in for the core on a local port: canned answers
per route (`answer`, `queue`), a request log with idempotency key, lock and authorization, uploads
in parts with failure injection (`fail_put_after`) and assembly, used by the tests of this crate
and of the drones.

## Planned

`main` works with kernel 0.11 (0.11.1 or later for `delete_upload`). Planned for kernel 0.12,
**not on `main`**: the drones use the core client from the kernel
repository instead of this crate. Operations that hand over a file then name a pickup ticket
instead of an upload id, uploads no longer carry idempotency keys of their own, and
`delete_upload` goes away. The kernel's client also learns to swap the token while it runs, for
the token bridge (see [../operator/tokens.md](../operator/tokens.md#planned-token-bridge)). It is
proposed, not yet confirmed, that the 0.12 drones speak only pickup tickets, with no dual
operation, and stop on an older kernel with `upload.kernel_too_old`
([decision 0013](../decisions/0013-pickup-tickets-without-dual-mode.md)).
