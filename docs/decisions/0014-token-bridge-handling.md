# 0014 — Drones and importers take over a new token from their file while running

- Status: accepted
- Date: 2026-12-06

## Context

Extends [0005](0005-own-account-and-token-file.md). With kernel 0.12 a container starter can renew
a drone's token through a bridge: it gets a provisional token, the old one stays valid until the
new one is acknowledged, and a provisional token that is not acknowledged within 10 minutes
expires. The starter writes the new token into the token file while the drone runs. Rotation by an
administrator (`POST /v1/drones/{id}/rotate-token`) still revokes the other tokens at once. Today
the drone reads its file only at start.

## Decision

1. A drone or importer never issues tokens itself; it only re-reads its token file.
2. It re-reads the file every 60 s on a timer of its own, and on every 401 with an `auth.*` id. Outside a token
   change, `auth.invalid_token` still stops the process at once (exit code 3).
3. After a change it confirms the new token with `GET /v1/drones/me`, and repeats that on each tick
   until the change is decided:
   - **confirmed** only on 2xx, or on 404 `drone.not_a_drone` for an account that is not a drone;
     then the previous token is dropped;
   - **rolled back** on 401 with an `auth.*` id; work goes on with the previous token;
   - any other answer (network, 403, a 401 without `auth.*`) decides nothing, and both tokens are
     kept.
4. The previous token stays in reserve until the new one is confirmed. A refused token is not
   tried again while the file still holds it.
5. When neither the current, nor the previous, nor a new token from the file is accepted, the
   process waits for a new file for up to 120 s, taking no new work, and then ends with exit
   code 4. Locks expire on their own; pending work stays on disk.
6. The same rules hold for drones and for the importers `i3cm-scan` and `i3cm-imap`. An importer
   confirms at the start of every round.

## Alternatives considered

- **Restart on every token change:** each restart would need a fresh token from the bridge, and
  the bridge caps how many it gives per day.
- **Let the drone call the bridge itself:** it would need a right it should not hold.
- **Confirm by ordinary work requests:** uploads carry another token, so a busy drone might never
  confirm in time.

## Consequences

With the bridge, a timely file change causes no refusal at all. With rotation by an administrator
the drone sees a 401 first and recovers once the new file is written, or ends with code 4. After
code 4 the container starter restarts the drone only once it has written a new token file. Open
points:

- whether the kernel counts any accepted request with the new token as the acknowledgement (an
  assumption here);
- the error id of a provisional token that expired or was replaced;
- how a drone outside a starter learns when its token expires.
