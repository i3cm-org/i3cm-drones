# 0006 — Idempotency keys come from business facts

- Status: accepted
- Date: 2026-11-28

## Context

Drones and importers lose connections, are killed and restart. A write whose answer was lost must
be safe to send again. Random keys only help within one process life; after a restart they are
gone, and a repeat would import a mail twice or send it twice.

## Decision

1. Every write carries an idempotency key derived from the facts that identify it: for a scan the
   source and the content hash; for a mail the target, mailbox, folder, UIDVALIDITY and UID; for a
   rendition the object, content hash, stage, object version, tool and tool version; for a job step
   the job, its lock and the step.
2. The key is 32 hex characters of SHA-256 over the parts joined with NUL.
3. Where the outside world cannot replay (an SMTP server), a local journal records the intent
   before and the acceptance after the send, so a repeat reports without sending again.

## Alternatives considered

- **Random keys kept in the state file:** lost with the state file, and written before the request
  in any case.
- **No keys, duplicate checks only in the modules:** works for imports with a content hash, not
  for renditions or sends.

## Consequences

On kernel 0.11, a repeat after any break replays the first answer; with pickup tickets on kernel
0.12 a repeated body differs, see [0015](0015-idempotency-with-pickup-tickets.md). A new attempt (a new lock, a new tool version)
gets a new key on purpose. The modules' own duplicate checks remain as a second line beyond the
core's replay window. The SMTP journal must survive restarts: it lives in the drone's data volume.
