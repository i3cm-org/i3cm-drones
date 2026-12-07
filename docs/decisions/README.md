# Architecture decisions

Decisions that shape the drones, runner, workers and importers, in a format inspired by MADR
(Markdown Architectural Decision Records), with its headings. Each record states its context, the decision, the alternatives
considered and the consequences. A record is never rewritten in substance: a later decision
supersedes it and the old record points to its successor. A record with status `proposed` is
not yet confirmed; it may still change, and becomes `accepted` once confirmed.

New records start from [the template](0000-template.md).

| Record | Decision | Status |
|---|---|---|
| [0001](0001-tools-unmodified-with-implanted-runner.md) | Tools run unmodified in their official images, driven by an implanted runner | accepted |
| [0002](0002-runner-without-authentication.md) | The runner has no authentication and lives in an isolated network | accepted |
| [0003](0003-workers-as-webassembly-components.md) | Workers are WebAssembly components without file system or network | accepted |
| [0004](0004-one-drone-per-tool-family.md) | One drone per tool family; the ladder comes from the dms filters | accepted |
| [0005](0005-own-account-and-token-file.md) | Each drone has its own account and a token in a file | accepted |
| [0006](0006-idempotency-from-business-facts.md) | Idempotency keys come from business facts | accepted |
| [0007](0007-importers-read-only-towards-their-source.md) | Importers are read-only towards their source | accepted |
| [0008](0008-untrusted-containers-in-a-limited-child.md) | Untrusted containers are parsed in a limited child process | proposed |
| [0009](0009-egress-by-server-name.md) | Egress filters by server name against a fixed allow list; the relay goes to the core | proposed |
| [0010](0010-built-to-be-killed.md) | The drone is built to be killed at any point | accepted |
| [0011](0011-signed-images-and-worker-packages.md) | Images and worker packages are signed | proposed |
| [0012](0012-weak-text-beats-no-text.md) | Weak text beats no text on the last rung | proposed |
| [0013](0013-pickup-tickets-without-dual-mode.md) | On kernel 0.12, drones hand over files only by pickup tickets, with no dual mode | accepted |
| [0014](0014-token-bridge-handling.md) | Drones and importers take over a new token from their file while running | proposed |
| [0015](0015-idempotency-with-pickup-tickets.md) | Idempotency with pickup tickets: same body, factual key, bounded re-uploads | accepted |
| [0016](0016-frozen-objects.md) | Drones read `frozen` first and send no new parts to a frozen object | proposed |
| [0017](0017-skip-list-and-exit-code-5.md) | A skip list on disk, and exit code 5 when a filter offers only skipped objects | proposed |
| [0018](0018-module-neutral-job-mode-and-send-contract.md) | The job mode knows no module, and a send job is stable | proposed |
| [0019](0019-mail-archive-pdf.md) | The archive PDF of a mail is made from the .eml as PDF/A-2 and stored as its own object | proposed |
| [0020](0020-host-bound-passwords.md) | Passwords can be bound to hosts; unbound ones draw a warning | proposed |
