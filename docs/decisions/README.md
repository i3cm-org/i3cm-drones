# Architecture decisions

Decisions that shape the drones, runner, workers and importers, in a format inspired by MADR
(Markdown Architectural Decision Records), with its headings. Each record states its context, the decision, the alternatives
considered and the consequences. A record is never rewritten in substance: a later decision
supersedes it and the old record points to its successor.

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
| [0008](0008-untrusted-containers-in-a-limited-child.md) | Untrusted containers are parsed in a limited child process | accepted |
| [0009](0009-egress-by-server-name.md) | Egress filters by server name against a fixed allow list; the relay goes to the core | accepted |
| [0010](0010-built-to-be-killed.md) | The drone is built to be killed at any point | accepted |
| [0011](0011-signed-images-and-worker-packages.md) | Images and worker packages are signed | accepted |
| [0012](0012-weak-text-beats-no-text.md) | Weak text beats no text on the last rung | accepted |
