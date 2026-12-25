# 0010 — The drone is built to be killed at any point

- Status: accepted
- Date: 2026-12-05

## Context

Container starters stop and move drones at will, hosts reboot, and OCR on a large scan takes many
minutes. A drone that needs a graceful shutdown makes every stop slow and every crash a risk.

## Decision

1. The drone ends on SIGTERM and SIGINT, with exit code 128 plus the signal, without finishing
   the work in hand. From 0.5.0 on it first releases the locks it holds, within at most 5 s (a
   second signal ends it at once): the kernel counts an expired lock taken through a filter on a
   processing type as a failed attempt, and a stop is no failure. From the signal on nothing
   new begins and nothing is reported; a lock under a send that has begun is left to expire
   (counted), so no other drone sends meanwhile. Nothing else waits for the stop.
2. All state needed to continue lives in the core (locks, objects, results) or in files written
   atomically in the drone's data volume (SMTP journal, unpack redo markers).
3. Every write is idempotent ([0006](0006-idempotency-from-business-facts.md)). A lock that its
   drone no longer refreshes expires, and its object is free again.
4. Steps that must end together are arranged so that a kill between them is repaired on the next
   start: an unpacking run gets a redo marker on disk before its first call, and an interrupted run
   is unpacked again in full instead of being closed.

## Alternatives considered

- **Graceful shutdown that finishes the current item:** a stop grace of up to the longest tool
  run, and still no protection against a crash.
- **Checkpoints inside tool runs:** the tools do not offer them.

## Consequences

`stopGrace` in the manifest is an upper bound only. A killed drone loses the tool run in hand,
which is repeated later. Recovery code (redoing marked unpack runs, the SMTP journal) runs on every
start and must be tested; the SMTP drone has a test hook that aborts right after a server accepted
a mail.
