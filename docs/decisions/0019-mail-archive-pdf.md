# 0019 — The archive PDF of a mail is made from the .eml as PDF/A-2 and stored as its own object

- Status: proposed
- Date: 2026-11-29

## Context

Records management needs a faithful, long-lived rendering of every mail: headers, body and the
list of attachments, as the reader saw it. Mails carry HTML with remote resources, which must
never be fetched, and inline images referenced by `cid:`.

## Decision

1. The worker component `archive-pdf` builds one HTML page from the .eml: headers, the HTML body
   (or the plain text) and the attachments listed.
2. Remote resources are never loaded; they are left out with a warning. `cid:` images are resolved
   from the mail; an unresolvable one becomes a placeholder with a warning, not a failure.
3. LibreOffice (`soffice`, from the unchanged official image) turns the page into PDF/A-2.
4. The PDF is a separate object that references the mail, not a part of the mail. Its type, filter
   and operations belong to the mail module; the drone runs it in the job mode.

## Alternatives considered

- **A headless browser printing to PDF:** a possible second rung if the layout from soffice is not
  good enough, as a worker of its own, not a fallback in the same run.
- **The PDF as a part of the mail:** the mail is frozen on import, and new parts of a frozen object
  are refused.

## Consequences

Archive PDFs never leak that a mail was opened, since nothing remote is fetched. Some layouts
render less faithfully than in a browser. The worker needs a runner with `soffice` next to the
drone.
