# Tokens

Every drone and every importer runs under a drone account of its own, with a token of its own
(see [decision 0005](../decisions/0005-own-account-and-token-file.md)). This page describes how the
programs read the token, how it is replaced while they run, and the exit codes around it.

## The token file

* The token is read from the file named by `--token-file`, never from argv or the environment.
  The programs have no flag that takes a token.
* The file must not be accessible to group or others: mode 600 or 400. Any other mode is refused
  with a hint (`chmod 600 <file>`). The check follows symlinks. A secret mounted with mode 444
  is therefore refused; mount it with mode 400 or 600 for the program's user.
* In the drone image the program runs as user 10001, so the file must be readable by that user.
* Surrounding whitespace (a trailing newline) is removed. The file holds the token only.
* The file is read at start and again while the program runs (see below). It need not be
  replaced atomically: an empty file counts as "not replaced yet", and a half-written token is
  refused by the core at its confirmation and taken over once the file holds the whole token.
* The token goes to the core as `Authorization: Bearer …` and appears in no log or error.

A token file that is missing or has a wrong mode ends `i3cm-drone` with exit code 2 and the
importers with exit code 2.

## Token changes while running

Since 0.3.0 the drone and the importers (`i3cm-drone`, `i3cm-scan`, `i3cm-imap`) take over a new
token from their file while they run (see
[decision 0014](../decisions/0014-token-bridge-handling.md)). They never issue a token themselves.

* **Timer.** A thread of its own reads the token file every 60 s (`I3CM_TOKEN_TICK`, seconds),
  independent of the work, also in the importers.
* **Confirmation.** A new token is taken at once and confirmed right away with
  `GET /v1/drones/me`. Only that request decides the change, ordinary work requests do not:
  * 2xx, or 404 `drone.not_a_drone` for an account that is no drone: **confirmed**, the previous
    token is dropped;
  * 401 `auth.invalid_token`, `auth.revoked_token` or `auth.expired_token`: **rolled back**, work
    goes on with the previous token; the refused token is not taken again while the file still
    holds it;
  * any other answer (network, 5xx, 403, a 401 without such an id; it may come from a relay):
    nothing is decided, both tokens are kept and the timer asks again at every tick.
* **Previous token in reserve.** Until the new token is confirmed, the previous one is kept, so a
  wrong or half-written file does not cut the program off.
* **A refused call.** A request refused with one of the three ids above is repeated once when
  another thread changed the token meanwhile; else a pending change is decided first and the
  request repeated (a change that cannot be decided ends the call as a network error: no stop,
  nothing reported as failed); only then is the file read again, and the request repeated with a
  new token from it.
* **Waiting for a new file.** When no token is accepted and the file holds nothing new (or only the
  token already refused), one thread reads it again after 1, 2, 4, 8 and then every 15 s, for at
  most 120 s (`I3CM_TOKEN_WAIT`, seconds). The drone cuts it to a quarter of its `--lock-ttl`:
  locks are renewed at half their time, so a lock renewed on schedule before the wait still has at
  least a quarter of its time left when the wait ends. A token the timer takes meanwhile ends the
  wait at once. Meanwhile the program takes no new work; lock renewals and releases never wait
  (neither for another thread nor for the file themselves) but fail like a network error and are
  tried again later. A call whose lock ran out during a wait anyway ends as a network error, never
  as `failed`. `auth.revoked_token` and `auth.expired_token` always wait; `auth.invalid_token` waits
  only during a token change (a previous token held, or a new one taken from the file in the last
  10 minutes). Outside a change it stops at once as before (drone: exit code 3, importers: 1), with
  one exception: on the first request after the start, before the core ever answered a request with
  this token, it ends the program at once with **exit code 4** (a container starter's provisional
  token that was deleted meanwhile; the starter sees "token rejected"). Other `auth.*` ids stop at
  once as well.
* **End.** When no token is accepted after the wait, the program ends with **exit code 4** and a
  log line with the error id. Locks expire on their own, unpack redo markers in the work directory stay
  there, and the importers save their state first.
* **Importers** acknowledge their token with their first request of a run
  (`GET /v1/drones/me`); `i3cm-scan --watch` decides a pending change at the start of every round.
* **Log lines** name every change, confirmation and roll-back, never a token. A confirmation that
  fails tick after tick, and a token file that cannot be read (missing, wrong mode, implausible),
  are logged at most once every 10 minutes; the program goes on with its current token.
* **Upload tokens** (`upload.bad_token`, `upload.token_expired`) are renewed by the client on its
  own and do not touch the token file; `upload.wrong_tenant` stops with exit code 3.

## Rotation by an administrator

A tenant administrator rotates a drone's token with `POST /v1/drones/{id}/rotate-token` (see
[../tenant-admin/README.md](../tenant-admin/README.md#rotating-a-drone-token)). The core issues a new
token and **revokes every other token of the drone at once**. The steps:

1. The administrator rotates the token and passes the new one, shown once, to the operator.
2. The operator writes it into the token file (mode 600 or 400, owned by the program's user).

Between step 1 and step 2 the running program holds a revoked token. Its next request is refused
with 401 `auth.revoked_token`; the program waits up to 120 s for the new file and goes on with it.
A file written later than that ends the program with exit code 4: write the file, then restart it.

A drone that starts with a revoked or expired token waits the same way and then ends with exit
code 4; one the core does not know (`auth.invalid_token`) ends it at once with exit code 4. Other
refusals of the token (403, other `auth.*` ids), and a later `auth.invalid_token` outside a token
change, stop the drone at once:

* **Exit code 2** when a start-up request is refused. The drone makes such a request only when it
  needs the core before work starts: `GET /v1/drones/me` when `--filter` or `--worker` is missing
  (or, in job mode, `--input-op` or `--done-op`), and the package fetch for `--worker worker:NAME`.
* **Exit code 3** otherwise. With all flags given, the drone still reads `GET /v1/drones/me` once
  (for its mode and the skip list's fingerprint) but does not stop on its refusal; the lock request
  (`POST /v1/locks`) that follows is refused too and stops the drone like any refusal while
  running.

The drone is built to be killed at any point (see
[decision 0010](../decisions/0010-built-to-be-killed.md)), so the stop loses no work: locks expire or
are released, and every write is idempotent.

Tokens expire after their ttl (default 90 days, set when the account is created or the token is
rotated). Rotate before the expiry; `GET /v1/drones` shows the number of valid tokens per drone.

## Token bridge

A container starter renews a drone's token through the kernel's bridge: it gets a provisional
token, the old one stays valid until the new one is acknowledged, and a provisional token that is
not acknowledged within 10 minutes expires. The starter writes the new token into the token file;
the drone confirms it within a tick (60 s), so it sees no refusal at all. The drone takes the
confirmation request as the acknowledgement; whether the kernel counts any accepted request with
the new token is still an assumption. After exit code 4 the starter restarts the drone only once
it has written a new token file; a restart without one ends with 4 again.

## Exit codes around the token

| Program | Situation | Code |
|---|---|---|
| `i3cm-drone` | token file missing, unreadable or wrong mode at start | 2 |
| `i3cm-drone` | `auth.invalid_token` on the first request after the start, before the core ever answered one with this token | 4 |
| `i3cm-drone` | `auth.invalid_token` outside a token change on a later request, other `auth.*` refusals, `upload.wrong_tenant` | 3 |
| `i3cm-drone` | no token accepted: the current one, the previous one and none from the file within the wait | 4 |
| `i3cm-scan`, `i3cm-imap` | token file missing, unreadable or wrong mode at start | 2 |
| `i3cm-scan`, `i3cm-imap` | `auth.invalid_token` on the run's first request (`GET /v1/drones/me`) | 4 |
| `i3cm-scan`, `i3cm-imap` | `auth.invalid_token` outside a token change later, other refusals of the token (401, 403, `auth.*`) | 1 |
| `i3cm-scan`, `i3cm-imap` | no token accepted (state saved) | 4 |

Open points:

* the kernel's acknowledgement semantics (whether any accepted request with the new token counts);
* the error id of a provisional token that expired or was replaced (treated as refused);
* how a drone outside a starter learns when its token expires.
