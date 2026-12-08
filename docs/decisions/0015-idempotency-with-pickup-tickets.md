# 0015 — Idempotency with pickup tickets: same body, factual key, bounded re-uploads

- Status: accepted
- Date: 2026-12-06

## Context

Extends [0006](0006-idempotency-from-business-facts.md). On kernel 0.11 a repeated upload returned
the same id, so a repeated operation had the same body and replayed the first answer. On kernel
0.12 every upload yields a new ticket, and a body with a new ticket is a different body. Under the
same key, a different body is assumed to be refused with `idempotency.conflict`, which is assumed
not to say whether the first call finished or is still running. Both are read from the kernel's
code, not guaranteed, and await the kernel's confirmation.

## Decision

1. The key stays factual: it holds no attempt number and no ticket.
2. While an attempt runs, the drone resends the same body with the same tickets under the same key.
3. Importers store each ticket in the item's entry of the state file (mode 600) as soon as the
   upload returns it, with the parts of the body that may change between rounds. After a break
   they resend the stored body. Tickets are dropped from the entry after success, a duplicate or a
   final refusal.
4. `idempotency.conflict` is not proof of success. An importer books nothing; it waits at least
   15 minutes, then sends once under a second key (the factual key extended by a marker), with its
   stored tickets or after one new upload. A duplicate answer books a duplicate; another conflict
   defers the item to the next day.
5. An importer uploads an item anew at most 3 times in 24 hours, a failed item as well: a failure
   keeps the count, and only a settled item (imported, duplicate, skipped) clears it.
6. The text ladder, on a conflict, reads the object's version again and sends once under a second
   key that adds the lock id; if that conflicts too, the object goes on the skip list
   ([0017](0017-skip-list-and-exit-code-5.md)). The unpacker and the job drone treat a conflict as
   an infrastructure error.
7. Tickets that are lost or no longer needed are forgotten, with a log line that names the cause
   and the size but not the ticket. Orphan tickets are tolerated until they expire.

## Alternatives considered

- **A ticket in the key:** every repeat would be a new write.
- **Treat a conflict as success:** a cut-off first call would leave the item missing for good.
- **Ask the kernel to derive tickets from a content fingerprint:** not offered by the kernel.

## Consequences

A repeat after a break no longer always replays; beyond the stored body, safety rests on the
modules' duplicate checks. That those checks are atomic, also for concurrent calls, is an
assumption the modules still have to confirm. Orphan tickets use staging space until they
expire.
