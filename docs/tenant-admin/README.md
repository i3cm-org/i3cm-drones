# Tenant administrator guide

A tenant administrator creates the accounts the drones run under, gives them their profiles and
configuration, rotates their tokens and watches them. All of it happens in the core's API (and the
**Drones** page of the core's web interface). Running the containers is the operator's part
([../operator/README.md](../operator/README.md)).

The requests below need an administrator token in `$TOKEN`, and the right to grant rights at the
root room for creating accounts.

## Creating a drone account

```sh
curl -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
     -d '{"name": "ocr-1", "profiles": ["dms:renderer"], "ttl": 90}' \
     https://i3cm.example/v1/drones
```

| Field | Rule |
|---|---|
| `name` | 1 to 100 bytes after trimming (`drone.bad_name` otherwise); letters, digits and dashes are recommended; the account's login becomes `drone:<name>` |
| `profiles` | profiles of the active modules (`GET /v1/profiles` lists them); an unknown one is refused with `profile.unknown` |
| `ttl` | the token's life in days, 1 to 365, default 90 |

The answer holds `id`, `name`, `profiles` and `token` (`id`, `token`, `expiresAt`). **The token is
shown once.** Hand it to the operator, who stores it in the drone's token file
([../operator/tokens.md](../operator/tokens.md)). A drone account has no password and no
interactive login, and never grants rights or issues tokens, whatever its profiles say.

Create one account per drone and per importer, so that each can be switched off and rotated on its
own and the control panel shows each on its own (see
[decision 0005](../decisions/0005-own-account-and-token-file.md)).

## Profiles per kind of drone

From `deploy/drones.json` ([../operator/manifest.md](../operator/manifest.md)):

| Kind | Profile |
|---|---|
| `ocrmypdf`, `textlayer`, `docling`, `convert`, `text` | `dms:renderer` |
| `unpack` | `dms:unpacker` |
| `einvoice` | none with the account; the e-invoice seat or `dms:readsEInvoices` with a room (see [manifest.md](../operator/manifest.md)) |
| `tnef` | `mail:tnefReader` |
| `mail-cut` | `mail:cutter`, no room assigned |
| `mail-recheck` | `mail:cutter`, no room assigned |
| `massmail-prepare` | `massmail:preparer` |
| `smtp` | `mail:dispatcher` |
| `archive-pdf` | `mail:archiver`, no room assigned |

The profiles are defined by the modules dms and mail; a profile is available when its module is
active.

**The SMTP drone's account needs `read` on every mailbox it sends from** (the `mail:Mailbox`
objects the send jobs name). Without it, mail 0.14.x answers `mail:sendJob` with
`mail.no_sender` (the core hides the reference to the unreadable mailbox); from mail 0.15 the
answer is `mail.not_a_mailbox`, and `mail.no_sender` then means that the mail really has no
mailbox. The drone treats both as a setup error: nothing is reported, the mail stays queued, a
warning names the job, and the job rests (30 minutes, growing to 8 hours); on 20 distinct jobs in
a row without a success the drone stops with exit code 3. The rest is kept in memory only and stays
after the rights are fixed, until it runs out or the drone restarts: **after fixing the rights,
restart the drone or wait for the rest to end.** The importers `i3cm-scan` and `i3cm-imap` need the profiles of dms and mail that allow
`dms:import` and `mail:import`; this repository does not name them (see the modules'
documentation).

## Configuring a drone

Attach `base:DroneConfig` to the drone account to name its filters and worker. The drone reads it
at start (`GET /v1/drones/me`) when its flags leave `--filter` or `--worker` open, and again while
it runs: every 5 minutes (`configMinutes`), and at once when a lock by filter finds nothing.
`paused: true` holds the drone without a restart: it logs "paused" once, takes no new work and
reads the entry again every minute until the pause is lifted ("resumed"). `retryIds` and
`closedIds` take effect while it runs; any other change (filters, worker, mode, operations) is
logged and takes effect at the next start.

| Value | Meaning |
|---|---|
| `filters` | named filters, `ns:name`, in their order of priority; a ladder drone (core mode) works through all of them, the job and unpack modes use the first; the control panel shows the queue of each |
| `worker` | `ocrmypdf`, `textlayer`, `docling`, `convert`, `text`, or the name of an installed worker component |
| `concurrency`, `pollSeconds` | stored and shown; `pollSeconds` sets when a drone counts as idle. The drone itself takes neither: its threads follow its `--runner` flags |
| `paused` | `true`: the drone takes no new work until it is `false` again (see above) |

Free settings go into the text `base:settings` of the account (a JSON object). The core refuses
values that look like credentials (`droneconfig.secret`): credentials stay in files next to the
drone. The drone reads from it `mode`, `inputOp`, `doneOp`, `failOp`, `doneStatus`,
`eventsFilter`, `attemptsAttr`, `maxAttempts`, `echoSha256`, `retryIds`, `closedIds`, `workOnFrozen`,
`stepOp`, `failedIds`, `failWith`, `failType` and `configMinutes`, for example
`{"mode": "job", "inputOp": "mail:sendInput", "doneOp": "mail:sent"}`. A flag given to the drone
wins over the setting.

Where `deploy/drones.json` gives a kind a `droneConfig`, attach it as it stands:
`filters` and `worker` into `base:DroneConfig`, `settings` into `base:settings`.

## Rotating a drone token

```sh
curl -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
     -d '{"ttl": 90}' https://i3cm.example/v1/drones/<id>/rotate-token
```

`ttl` is optional, in days (1 to 365, default 90). The answer holds the new `token` (shown once)
and `revoked`, the number of other tokens of the drone that were revoked **at once**. The running
drone is refused on its next request and waits up to 120 s for the operator to write the new token
into its file; it goes on with it, or ends with exit code 4 and needs a restart after the file is
written ([../operator/tokens.md](../operator/tokens.md#rotation-by-an-administrator)). Agree on the
moment with the operator. This holds for kernel 0.12 as well: rotation by an administrator always
revokes the other tokens at once. A rotation without a gap goes through a container starter's
token bridge ([../operator/tokens.md](../operator/tokens.md#token-bridge)).

Rotate when a token nears its expiry, and at once when a machine that held it is no longer
trusted. A token unused for 90 days lapses.

## Switching a drone off and on

`POST /v1/drones/{id}/deactivate` stops a drone at once: its tokens no longer work, its locks are
released, its open event streams end. `POST /v1/drones/{id}/activate` switches it on again. Switch
a drone off before you change its profiles or configuration.

## Watching drones: the control panel

`GET /v1/drones` lists the drone accounts; `GET /v1/drones/{id}` shows one. The **Drones** page
shows the same.

| Field | Meaning |
|---|---|
| `id`, `name` | the account's id, and its name without the prefix `drone:` |
| `profiles` | the account's profiles |
| `state` | `active`, `idle` (no contact for three poll intervals, at least 5 minutes) or `deactivated` |
| `idleAfterSeconds` | the time after which the drone counts as idle (300 s, or three times `pollSeconds` if that is longer) |
| `deactivated` | `true` when the drone is switched off |
| `lastContact` | the last use of one of its tokens |
| `openLocks` | locks it holds now |
| `validTokens` | tokens neither revoked nor expired nor lapsed |
| `errors` | its last 20 errors: `at`, `errorId`, `description`, `hint` |
| `config` | `filters`, `worker`, `concurrency`, `pollSeconds`, `settings` |
| `queue` | per configured filter (the first 10): `filter`, `open` (counted up to 10,000, `more` beyond), or `open: null` with `errorId` and `description` when the filter cannot be read |

The queue figures are cached for 30 seconds.

**Reading the panel:**

* A queue that grows while the drone is `idle` means the drone or its tool is down. Look at its
  last errors, then ask the operator to look at the containers. Infrastructure failures release the
  lock and write nothing, so the objects come back into the queue by themselves.
* A queue that grows while the drone is `active` means it is too slow: the operator adds tool
  containers and `--runner` flags, or a second drone on the same filter.
* Locks of a drone that was killed stay in `openLocks` until their ttl ends (default 600 s); then
  their objects are free again.
* `validTokens` of 0 means the drone cannot work: rotate its token.

`GET /v1/workers` lists installed worker components and those named in drone configurations, with
their signature and the drones using them.
