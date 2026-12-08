# 0013 — On kernel 0.12, drones hand over files only by pickup tickets, with no dual mode

- Status: accepted
- Date: 2026-12-06

## Context

Kernel 0.11 takes files as uploads with ids (`POST /v1/uploads`), and operations name the upload
id. Kernel 0.12 replaces this: an upload yields a pickup ticket, operations name the ticket, and
the upload endpoints of 0.11 go away. A completed upload no longer carries an idempotency key; each
upload yields a new ticket. The drones up to 0.1.x speak only upload ids.

## Decision

1. The drones and importers for kernel 0.12 hand over every file as a pickup ticket: rendition
   images, the file of a job's done operation, TNEF and archive parts, scans, and mails with their
   stripped copy and large parts.
2. The ticket goes in a field of the operation body, where the upload id stood in 0.1.x. The field is
   assumed to be called `ticket` until each module's contract names it; `mediaType`, `filename`, `size`
   and `sha256` stay where they are.
3. A drone uploads a file only right before the operation that names it; it keeps no tickets in
   stock.
4. There is no dual mode. A drone for 0.12 that finds a kernel without pickup tickets stops
   (`upload.kernel_too_old`). The 0.1.x releases remain the way to run against kernel 0.11.
5. The address for an upload comes from the kernel's answer, never built by the drone. Today the
   client uses only the path of that address, against its own base; whether another host may be
   used, and trusted with the upload token, is open.

## Alternatives considered

- **Speak both, chosen by the kernel's version:** two code paths for every file hand-over, each
  with its own retry and cleanup rules, for a kernel version that is going away.
- **Keep upload ids through a compatibility layer in the kernel:** the kernel drops the old
  endpoints entirely.

## Consequences

A deployment upgrades kernel and drones together. Retries change, because a repeated body now
carries a new ticket ([0015](0015-idempotency-with-pickup-tickets.md)). Tickets are capabilities:
they appear in no log, note or error text and are stored only in private files. Unused tickets
cannot be returned and count against the account's staging space until they expire.
