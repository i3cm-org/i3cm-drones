# 0007 — Importers are read-only towards their source

- Status: accepted
- Date: 2026-11-28

## Context

Importers read from places that people and other programs also use: a scan folder, a mail
account. A bug or a crash must never lose or alter the source, and a mail must not look read in a
person's mail client because an importer fetched it.

## Decision

1. The IMAP importer opens folders with `EXAMINE` and fetches with `BODY.PEEK[]`: no flag is set,
   nothing is moved, nothing is deleted.
2. The scan importer leaves the folder as it is by default. Progress is kept in a state file of
   its own. Only when asked, it moves imported files to a receipt folder on the same file system,
   never overwriting.
3. One importer per state file, enforced with a `flock` on a lock file next to it (the state file's
   extension replaced by `.lock`).

Note (2026-12-24): the points above describe what the importers do today, not a rule for all
time. What an importer or drone may do in the core is given by the module's profile for its
account; a later decision may change what an importer does with its source.

## Alternatives considered

- **Mark mails as seen or move them to a done folder:** changes what people see and needs write
  rights on the account.
- **Delete scans after import:** a failed import downstream would lose the only copy.

## Consequences

The source stays the record. The state file is the importer's memory; losing it means a full
second pass, which the idempotency keys and duplicate checks make safe
([0006](0006-idempotency-from-business-facts.md)). A scan folder grows unless a receipt folder or
another process clears it.
