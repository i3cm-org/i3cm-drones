# 0018 — The job mode knows no module, and a send job is stable

- Status: proposed
- Date: 2026-11-29

## Context

Modules need work done outside the kernel: mails sent, archive PDFs made, TNEF attachments read.
Building one drone per module would tie each release of a drone to a module's release. Sending
mail must happen exactly once, although the drone can be killed between the server's acceptance
and its report.

## Decision

1. The job mode is generic: a named filter of job objects, an input operation, a done operation
   and a fail operation, all given by configuration. The drone knows no module.
2. The SMTP executor follows a send contract that any module can offer: the input operation
   returns `eml`, `rcpt`, `mailbox` and optionally `messageId` and `sendRate`; the done operation
   receives the status, the server's answer and the time.
3. A send job is stable: the input operation returns the same `eml` with the same Message-ID on
   every call for the same job. A module builds the mail once, when the send is released, and
   stores it.
4. Exactly once is kept by a local journal file per job, with the stored Message-ID checked, not by the kernel.

Note (2026-12-24): the "named filter of job objects" is described today as a named condition pair
on a part type. A module marks an object by attaching a part type for an open step (the mark is
the order); an events condition (`@ns:needsX`, `--events-filter`) wakes the drone, a lock
condition (`@ns:readyToX`, `--filter`) is polled and locked from; the module takes the part type
off (or removes the job object) when the step is done (the acceptance). The job mode
(`--mode job`, the name it has today) is in this sense a part-type mode; its flags keep their
names. Today the module keeps the failure state and its counter itself and is told of failures
through the fail operation (`--fail-op`); a failure state kept by the core is not built. See [../developer/drone-modes.md](../developer/drone-modes.md#job-mode).

## Alternatives considered

- **A send drone per module:** the same SMTP, journal and rate logic copied for every module.
- **Build the mail in the drone:** the drone would need the module's templates and data model.
- **Rely on the kernel's idempotency for sends:** the SMTP server cannot replay; the gap is
  between the server and the report.

## Consequences

A module that rebuilds the mail on each call breaks the journal and may cause double sends; the
contract says so. Storing a copy of the sent mail in an IMAP folder is not built. Job settings come
from the drone account's free settings or from flags.
