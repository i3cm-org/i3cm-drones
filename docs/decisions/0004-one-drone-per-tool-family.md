# 0004 — One drone per tool family; the ladder comes from the dms filters

- Status: accepted
- Date: 2026-11-28

## Context

A document reaches text through a ladder of attempts: the text layer, OCR, docling, an office
conversion, plain text. Which rung comes next depends on the document type and on what earlier
rungs produced. That knowledge belongs to the document module, which already keeps the state of
every document.

## Decision

1. The module dms decides the ladder. It offers each rung as a named filter
   (`needsMdTextLayer`, `needsMdOcr`, `needsMdDocling`, `needsMdConvert`, `needsMdText`, …).
2. One drone serves one tool family on one filter. It knows its rung, not the ladder.
3. A drone reports each result with an outcome (`ok`, `poor`, `empty`, `skipped`, `failed`);
   dms moves the document to the next filter or ends.

Note (2026-12-09): dms 0.5 has no OCR rung and no `needsMdOcr`; images and scans go to docling.
A drone may now work through several filters of its family in their order of priority (docling:
`needsMdDocling`, `needsMdDoclingAfter`, `needsMdDoclingBacklog`); it still knows its rung, not
the ladder.

## Alternatives considered

- **One drone that walks the whole ladder:** it would need every tool at once, duplicate the
  module's logic and hold a document while waiting for slow rungs.
- **A central scheduler service:** a second place that knows the ladder and must stay in step
  with dms.

## Consequences

Drones are small and alike; scaling a rung means more runners or more drones on its filter. A
change to the ladder is a change to dms, not to the drones. The drone must report honestly: a
`poor` result passes the document on, so verdict thresholds matter
([0012](0012-weak-text-beats-no-text.md)).
