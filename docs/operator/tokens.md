# Tokens

Every drone and every importer runs under a drone account of its own, with a token of its own
(see [decision 0005](../decisions/0005-own-account-and-token-file.md)). This page describes how the
programs read the token today, how it is replaced, and what is planned.

## The token file

* The token is read from the file named by `--token-file`, never from argv or the environment.
  The programs have no flag that takes a token.
* The file must not be accessible to group or others: mode 600 or 400. Any other mode is refused
  with a hint (`chmod 600 <file>`). The check follows symlinks. A secret mounted with mode 444
  is therefore refused; mount it with mode 400 or 600 for the program's user.
* In the drone image the program runs as user 10001, so the file must be readable by that user.
* Surrounding whitespace (a trailing newline) is removed. The file holds the token only.
* The file is read once, when the program starts. A changed file takes effect at the next start.
* The token goes to the core as `Authorization: Bearer …` and appears in no log or error.

A token file that is missing or has a wrong mode ends `i3cm-drone` with exit code 2 and the
importers with exit code 2.

## Rotation today

A tenant administrator rotates a drone's token with `POST /v1/drones/{id}/rotate-token` (see
[../tenant-admin/README.md](../tenant-admin/README.md#rotating-a-drone-token)). The core issues a new
token and **revokes every other token of the drone at once**. The steps:

1. The administrator rotates the token and passes the new one, shown once, to the operator.
2. The operator writes it into the token file (mode 600, owned by the program's user).
3. The operator restarts the drone.

Between step 1 and step 3 the running drone holds a revoked token. Its next request is refused
with 401: the drone stops with exit code 3. A supervisor that restarts it after step 2 brings it
back with the new token.

A drone that starts with a revoked or expired token stops on its first request. Which code it
gives depends on that request:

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

## Exit codes around the token

| Program | Situation | Code |
|---|---|---|
| `i3cm-drone` | token file missing, unreadable or wrong mode | 2 |
| `i3cm-drone` | token refused on a start-up request (`GET /v1/drones/me`, worker package) | 2 |
| `i3cm-drone` | token refused on any other request (revoked, expired), including the first lock request when all flags are given | 3 |
| `i3cm-scan`, `i3cm-imap` | token file missing, unreadable or wrong mode | 2 |
| `i3cm-scan`, `i3cm-imap` | token refused (401, 403, `auth.*`) | 1 |

## Planned: token bridge

**Planned, not built yet.** Version 0.2 already needs kernel 0.12 (pickup tickets) and stops on an
older kernel (`upload.kernel_too_old`); the bridge handling below is not part of it yet.

Rotation by an administrator (`POST /v1/drones/{id}/rotate-token`) stays as it is, also with
kernel 0.12: it revokes every other token of the drone at once. The bridge is a second way, used
by a container starter:

* The starter asks for a provisional token. The old token stays valid until the new one is
  acknowledged; a provisional token that is not acknowledged within 10 minutes expires.
* The starter writes the new token into the token file. It is proposed that drones and importers
  (`i3cm-drone`, `i3cm-scan`, `i3cm-imap`) re-read their token file every 60 s and on a 401 with an
  `auth.*` id, and confirm a new token with `GET /v1/drones/me`. That this first request counts as
  the kernel's acknowledgement is an assumption, not yet confirmed by the kernel.
* It is proposed that drones and importers for which no token is accepted wait up to 120 s for a
  new file and then end with exit code 4, so a supervisor can tell a token problem from other
  refusals.

The details are in [decision 0014](../decisions/0014-token-bridge-handling.md). After exit code 4
the container starter restarts the drone only once it has written a new token file. Open points:

* the kernel's acknowledgement semantics (whether any accepted request with the new token counts);
* the error id of a provisional token that expired or was replaced;
* how a drone outside a starter learns when its token expires.

Until then, and for every rotation by an administrator, use the restart procedure above.
