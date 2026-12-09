# 0012 — Weak text beats no text on the last rung

- Status: proposed
- Date: 2026-12-02

## Context

The verdict judges each rendition: enough visible characters per page, few replacement characters,
some text at all, and, for the first rungs, enough words per page compared with what this drone
usually sees. A `poor` result passes the document to the next rung. On the last rung for a type
there is no next rung: a `poor` result without text leaves the document unsearchable.

## Decision

1. A `poor` result carries its text where its rung is the last one for the content: docling,
   convert, text, and ocrmypdf for images. It does not for the text layer or for ocrmypdf on PDFs,
   which have a successor.
2. If dms refuses a poor result with text, the drone sends the same result again without text.
3. A relative floor applies only to the rungs with a successor (text layer, OCR): an `ok` result
   with fewer words per page than a share (default 0.333) of the median of the drone's last 200
   `ok` results becomes `poor`. The share 0.333 and the window of 200 are starting values.

Note (2026-12-09): with dms 0.5 there is no OCR rung, so "ocrmypdf for images" no longer
applies. A `poor` result carries its text where dms keeps it: the text layer, convert, text, and
docling on a record without text. On docling's pass after an earlier stage only `ok` carries text,
and `poor` never carries images.

## Alternatives considered

- **Drop poor text everywhere:** documents that no tool reads well would stay without any text.
- **Accept poor text everywhere:** a weak text layer would stop the ladder before OCR could do
  better.

## Consequences

Search finds documents that no rung read well, at the cost of noisier text for them. The outcome
`poor` stays visible, so dms and people can tell such texts apart. The thresholds are starting
values; changing them shifts work between rungs.
