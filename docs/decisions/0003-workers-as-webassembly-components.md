# 0003 — Workers are WebAssembly components without file system or network

- Status: accepted
- Date: 2026-11-29

## Context

Some work is logic around a tool or a pure transformation: building a mail page, turning Markdown
into plain text, preparing an archive PDF. The same logic is wanted in two places: in a drone, on
real documents, and in the kernel, for a preview. Code fetched from the core at run time must not
be able to read the drone's files, its token or the network.

## Decision

1. A worker is a WebAssembly component of the WIT world `i3cm:worker`. It gets its inputs as
   bytes, returns blobs, texts and metrics, and may call named tools through the host.
2. A worker has no file system (no directory is opened to it), no network and no environment;
   of WASI it keeps only what an empty context gives, such as clocks and random numbers. The host
   enforces memory, time, input and output limits.
3. Worker packages are signed and checked against trusted keys before they run
   ([0011](0011-signed-images-and-worker-packages.md)).
4. The rungs of the text ladder stay native in the drone for now, because they mostly drive one
   tool and parse its output.

## Alternatives considered

- **Native plug-ins (shared libraries):** full access to the drone's process and token.
- **Scripts in the tool container:** no common interface, and the logic could not run in the
  kernel's preview.
- **One container per worker:** heavy for small transformations, and again no preview.

## Consequences

The same package runs in the drone and in the kernel's preview, with limits set by each host. A
worker that needs a tool declares it in its manifest, and the drone maps it to a runner. Workers
can be written in any language that builds components. Debugging is harder than for native code;
the test kit in `workers/testkit` exercises the host's limits.
