# 0016 — Drones read `frozen` first and send no new parts to a frozen object

- Status: accepted
- Date: 2026-12-06

## Context

Kernel 0.12 freezes objects, for example a mail on import with its original, headers and
attachments. Derived texts (`md`, `mdplain`) may still be written to a frozen object, but only with
the right `derive`. New parts of a frozen object are refused (`object.frozen`); what arises later
becomes an object of its own that references the frozen one, created by the module. Today such a
refusal falls into the general branch: the lock is freed and the object comes back at once.

## Decision

1. Before a drone creates or uploads images or parts, it reads `frozen` from the object.
2. The text ladder sends only the texts to a frozen object, without images, and uploads no images.
3. The unpacker and the TNEF executor leave a frozen object alone: no extraction, no upload, no
   operation. The object goes on the skip list ([0017](0017-skip-list-and-exit-code-5.md)).
4. A switch per kind of drone, off by default (`--work-on-frozen`, or `workOnFrozen` in the drone's
   settings), turns rules 2 and 3 off once a module creates objects of their own for such results;
   the drone then sends as for any object.
5. If the object freezes between the read and the operation (`object.frozen`), the ladder sends
   once more without images; the unpacker and TNEF follow rule 3.
6. A refusal of texts on a frozen object for lack of rights is logged as a probable missing
   `derive` in the profile, and the object goes on the skip list.

Note (2026-12-24): these points were decided for kernel 0.12; they are not a rule for all time,
and not all of them describe today's state. Today dms takes images at a frozen document as at any
other, so rule 2 no longer applies (only rule 5's resend without images after `object.frozen` is
left), and the unpacker unpacks a frozen archive like any other (dms makes loose parts of its
files; see [../developer/drone-modes.md](../developer/drone-modes.md#unpack-mode)), so rule 3 holds for the TNEF executor only; `--work-on-frozen` has an effect on TNEF only.
What a drone may do with an object is given by the module's profile for the drone account.

## Alternatives considered

- **Only wait after `object.frozen`:** the object stays in the filter and every round uploads
  again.
- **Let the drone create the separate objects:** drones create no objects and set no references;
  that is the module's operation.

## Consequences

Attachments of frozen mails get no page images until the modules offer separate objects. The drone
relies on the filters for part-creating work to exclude frozen objects; the rules above are a net
below that. A lock by filter does not skip frozen objects by itself; a filter excludes them by
naming `_frozen`.
