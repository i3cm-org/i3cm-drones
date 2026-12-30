# 0018 — The job mode knows no module, and a send job is stable

- Status: accepted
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

## Alternatives considered

- **A send drone per module:** the same SMTP, journal and rate logic copied for every module.
- **Build the mail in the drone:** the drone would need the module's templates and data model.
- **Rely on the kernel's idempotency for sends:** the SMTP server cannot replay; the gap is
  between the server and the report.

## Consequences

A module that rebuilds the mail on each call breaks the journal and may cause double sends; the
contract says so. Job settings come from the drone account's free settings or from flags.

## Update 2026-12-30: the order contract

Since 0.5.0 the SMTP executor also speaks the order contract (`--send-contract order`), which the
mail module offers from 0.16 on; the earlier contract stays the default (`--send-contract mail`).
Points 3 and 4 hold unchanged. Point 1 holds with one condition: the order contract needs the
kernel's failure path (`--fail-with kernel --fail-type …`), and a `retry` goes to the kernel's
`fail`. Point 2 is widened:

- The input operation (`sendJob`) also returns the attempt number, `sentCopy`, `resendIfUnclear`
  and `started`. `beginAttempt` is called before the drone talks to a server, and the done
  operation (`recordAttempt`) receives one of `sent`, `retry`, `failed`, `unclear`, `not_sent`.
- With `sentCopy.wanted` the drone appends the sent mail to the mailbox's sent folder over IMAP,
  once, before it reports `sent`; the outcome of the copy travels inside that report, and a failed
  copy does not hold the report back: the mail stays sent. It reads the IMAP server, account and
  credential reference from the mailbox object itself, not from the job; the password comes from
  the drone's secrets file. The earlier sentence "storing a copy … is not built"
  no longer holds.
- A refusal from `sendJob` with `params.final` and an attempt number is recorded as a final
  failure; an answer with `send: false` ends the lock without sending, after a send the journal
  knows as accepted has been reported `sent`.

The full contract is in [drone-modes.md](../developer/drone-modes.md), section
"Mail's order contract".
