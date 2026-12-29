# The core client (`i3cm-core-client`)

`i3cm-core-client` is the client for the i3cm core as drones and importers use it, cut to what
they need. It lives in the kernel repository
([`crates/i3cm-core-client`](https://github.com/i3cm-org/i3cm-base/tree/main/crates/i3cm-core-client))
and the crates of this repository take it as a git dependency pinned to a commit (see the
`Cargo.toml` of `crates/drone`). It is synchronous on purpose (`ureq`): a drone does one thing at a
time per thread, and a blocking client keeps that simple to reason about. This page describes how
the drones use it; the crate's own documentation is authoritative for its details.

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

A refusal is final and not repeated. The account's staging limits (`upload.staging_full`,
`ticket.too_many`) are infrastructure that lasts: the call returns at once (`is_lasting`), and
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
first answer instead of writing twice, as long as the body is the same. A body that names new
pickup tickets is a different body, so callers keep their tickets for a repeat; see
[decision 0015](../decisions/0015-idempotency-with-pickup-tickets.md). Uploads carry no key. Callers
build keys from business facts:

| Caller | Key parts |
|---|---|
| `i3cm-scan`, `dms:import` | `i3cm-scan`, `v1`, channel (the former scan source, same id), SHA-256 |
| `i3cm-imap`, a message | `i3cm-imap`, `v3`, target, mailbox, folder, UIDVALIDITY, UID |
| drone, `dms:render` | object, content SHA-256, stage, object version when taken, tool, tool version |
| drone, job step | job, lock, step |
| drone, unpack parts | archive, lock, group number, round |

## Uploads and pickup tickets

```rust
let up = client.upload(&path, &sha256, Some("application/pdf"), Some("scan.pdf"), resume_session, &mut |s| remember(s))?;
// up.ticket ("tk_…"), up.sha256, up.size
```

The client asks for an upload token (`POST /v1/upload-tokens`, answer `url`, `token`,
`expires`) and sends the file to the upload address the kernel names, with
`Authorization: Upload <token>`. It uses only the path of that address (`/upload/<tenant>`) and
sends to its own base, so a drone that reaches the core through a relay keeps working and the token
goes to no other host. All threads of a client share one upload token; it is renewed after half its
life (at the latest after 30 minutes) and once when the upload endpoint refuses it
(`upload.bad_token`, `upload.token_expired`). A kernel without upload tokens (404) gives
`upload.kernel_too_old`, which stops the drone.

| Constant | Value |
|---|---|
| `SINGLE_LIMIT` | 64 MiB: up to this, one request `POST /upload/<tenant>?single=1` |
| `PART_SIZE` | 16 MiB per part above it |

Above the limit the client opens a session (`POST …/sessions`), reports its id through `on_open`,
sends the parts (`PUT …/sessions/{id}/parts/{n}`) and completes it (`POST …/sessions/{id}/complete
{"parts", "sha256"}`). **Resume:** given the session of an interrupted upload, the client asks for
its state and sends only the parts it lacks; a session that is over (finished, expired, unknown)
is opened anew. The SHA-256 and size the kernel reports must match (`upload.checksum_mismatch`
otherwise). The media type goes in the address and the file name as `X-Filename` where the caller
knows them; the operation that consumes the ticket names them as well.

A finished upload gives a **pickup ticket** that one operation consumes (`"ticket": "tk_…"`).
Every upload gives a new ticket, so a single upload and the completion of a session are not
repeated after a break once sent; the caller decides when to upload again. `content_ticket(id)`
asks for a new ticket for the content of a readable object. The kernel has no way to give a ticket
back: a ticket no operation took expires by itself and uses the account's staging space until
then. The drones forget such tickets with one log line each, naming the cause and the size, never
the ticket (the crate `i3cm-tickets` of this repository); see
[decision 0013](../decisions/0013-pickup-tickets-without-dual-mode.md).

## Downloads

`download(object, out)` streams `GET /v1/objects/{id}/content`; `download_text(object, type, out)`
streams `GET /v1/objects/{id}/texts/{type}`. Both retry infrastructure trouble like the other
calls.

## Error classes

`classify(status, body)` decides on `error_id` first (flat or under `error`), then on the status:

| Variant | When | Meaning |
|---|---|---|
| `Error::Infra` | network; 5xx; 408; 429; `server.busy`, `order.retry`, `tenant.busy`, `tenant.syncing`, `upload.too_many`, `upload.staging_full`, `ticket.too_many` | nothing is known to be written; try again later; never counts against the item |
| `Error::Auth` | 401; 403; `rights.denied` (the core sends it as 404), `module.inactive`, `module.unknown_operation`, `auth.invalid_token`, `auth.expired_token`, `auth.revoked_token`, `mail.kernel_too_old`; from the client itself `upload.kernel_too_old`, `upload.bad_address` | about the account or setup, not the item |
| `Error::Refused` | any other 4xx, with `error_id`, `description`, `params`, `hint` | a refusal of this very request |

Helpers:

| Function | True for |
|---|---|
| `stops_all(e)` | `Auth` with 401, an `auth.*` id, `module.inactive`, `module.unknown_operation`, `mail.kernel_too_old`, `upload.kernel_too_old` or `upload.bad_address`: stop the drone (`upload.wrong_tenant` comes as 401) |
| `is_denied(e)` | other `Auth` (403, `rights.denied`): may concern one object only |
| `is_lasting(e)` | the account's staging limits (`upload.staging_full`, `ticket.too_many`) |
| `is_ticket_invalid(e)` | `ticket.invalid`: a ticket unknown, consumed, expired or of another tenant; final for this call |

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
per route (`answer`, `queue`), a request log with idempotency key, lock, authorization and file
name, upload tokens, uploads in one request or a session with failure injection
(`fail_put_after`), the content behind a ticket (`assembled`), and frozen objects and refused
bearer tokens; used by the tests of the kernel's crate and of the drones.

## Token changes while running

The kernel's client swaps the bearer token while it runs (`reload_token_file`, `set_token`), holds
the previous one until `confirm_token` decided the change (`token_pending`, `TokenCheck`) and
counts changes (`token_generation`). The drone and the importers do not call it directly: the
crate `i3cm-token` (`crates/token`) wraps it in a `Client` of the same name and calls (the kernel's
client is reached through `Deref`), with a timer thread that reads the token file every 60 s, an
immediate confirmation of every new token, recovery of calls refused with
`auth.invalid_token`, `auth.revoked_token` or `auth.expired_token`, and a wait of up to 120 s for
a new token file before exit code 4. A `Client::new` without a file goes straight through, so
tests with a fixed token behave as before. Behaviour and exit codes:
[../operator/tokens.md](../operator/tokens.md).
