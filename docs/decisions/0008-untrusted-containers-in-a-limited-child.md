# 0008 — Untrusted containers are parsed in a limited child process

- Status: accepted
- Date: 2026-12-02

## Context

Archives (ZIP, tar, gzip) and TNEF attachments (`winmail.dat`) come from outside and are made to
be parsed. Crafted ones exhaust memory or CPU, claim false sizes, nest without end or carry paths
like `../../etc`. The drone that parses them holds a token and locks.

## Decision

1. The drone never parses such a container in its own process. It starts itself again with
   `--extract`, with an emptied environment (only `I3CM_DRONE_PID`), and the child sets hard limits first: CPU time, address
   space, file size, open files, no new processes, no core dumps, death with the parent.
2. A wall clock ends a child that sleeps. Entries are written under generated names, never under
   paths from the container.
3. The parent checks the child's report before use. Running out of a limit gives `skipped`; a
   crash gives `failed` or a retry; a child that did not start is infrastructure.
4. Sizes in a container's directory are not believed; bytes are counted as they are read.

## Alternatives considered

- **Parse in a thread with checks in the code:** one parser bug or allocation spike takes down the
  drone with its token.
- **A separate tool container for unpacking:** another image and runner for a job a small child
  process does.
- **A WebAssembly worker:** possible later; the native parsers and their limits were available now.

## Consequences

A hostile archive costs at most the child's limits. Each extraction pays a process start. The
limits are fixed in the code and documented; changing them is a code change.
