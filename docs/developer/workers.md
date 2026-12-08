# Writing a worker component

A worker component is a WebAssembly component that turns inputs into outputs: texts, files, a
verdict. It never sees a database, the network or a file system; everything goes through its host.
The same component runs in a drone, where the host offers tools through runners, and in the
kernel's worker preview, where it offers none. The kernel's side is described in
[i3cm-base: docs/developer/workers.md](https://github.com/i3cm-org/i3cm-base/blob/main/docs/developer/workers.md).

Examples in this repository:

| Directory | Name | Tools | Inputs | What |
|---|---|---|---|---|
| `workers/mdplain` | `mdplain` 0.2.1 | none | `md` | Markdown → `mdplain` (plain text for search), with `chars` and `tables` |
| `workers/archive-pdf` | `archive-pdf` 0.1.0 | `soffice` | `eml` | a mail as an archive PDF (PDF/A-2) through LibreOffice |
| `workers/testkit` | — | `ocr` | any | test component for the host (not shipped) |

## The world

`wit/worker.wit`, package `i3cm:worker@0.1.0`. It is a copy of the kernel's file; do not edit it
here.

| Item | Signature | Notes |
|---|---|---|
| export `run` | `run(task: string, inputs: list<input-ref>) -> result<output, error>` | `task` is JSON; each `input-ref` has `name`, `media-type`, `size` |
| import `read-input` | `(name, offset: u64, len: u32) -> result<list<u8>, error>` | at most 4 MiB per call; fewer bytes at the end, none past it |
| import `write-output` | `(name, media-type, bytes) -> result<_, error>` | a plain file name: not empty, no `/` or `\`, not starting with `.`; the same name again replaces the file |
| import `log` | `(line)` | one line of the run's log |
| import `run-tool` | `(tool, cmd, args, env, files: list<tool-file>, timeout-s) -> result<tool-result, error>` | `tool` is a logical name (`ocrmypdf`, `soffice`); each `tool-file` has a relative `path` and either `input` (an input's name) or `bytes` |
| import `fetch-tool-file` | `(tool, path) -> result<list<u8>, error>` | a path from `tool-result.files` of the last run of that tool |

`output` holds `verdict` (`ok`, `poor`, `empty`, `skipped`, `failed`), `texts` (text type → text),
`blobs` (names written with `write-output` that belong to the result), `metrics` (name → number),
`note` and `tool-version`. `error` holds `error-id`, `description` and `hint`: name the next step
in `hint`.

`tool-result` holds `exit-code`, `signal`, `timed-out`, `duration-ms`, the first part of `stdout`
and `stderr` (64 KiB each) and `files`: the paths of regular files below the tool's working
directory, relative to it.

## Limits in a drone

Each run gets a store of its own. A broken limit ends the run as the worker's error.

| Limit | Value | Error |
|---|---|---|
| memory | 512 MiB | `worker.too_large` |
| wall-clock budget, tool runs included | core and files mode: 120 s + 20 s per MB of input (at most 30 min), plus 120 s; job mode: 600 s | `worker.timeout` |
| output bytes, all files | 64 MiB | `worker.too_large` |
| output files | 32 | `worker.too_large` |
| log | 1 MiB (further lines are dropped) | — |
| one `read-input` call | 4 MiB | — |
| `stdout`, `stderr` of a tool | 64 KiB each | — |
| inputs of one job (job mode) | 64 MiB | `drone.inputs_too_large` |
| package | 64 MiB read per file of the package | `worker.bad_package` |

The kernel's preview has tighter limits (256 MiB of memory, 10 s); a worker that should also run
there must fit them.

Other errors the host reports: `worker.no_input` (no input of that name), `worker.bad_output`
(output name), `worker.bad_tool_file` (a tool file names both or neither of `input` and `bytes`,
or a path leaves the working directory), `worker.needs_tools` (no runner for that tool),
`worker.tool_error` (the runner could not start the command), `worker.no_tool_run` (nothing to
fetch from), `worker.instantiate`, `worker.trap`.

**Infrastructure does not count.** When a runner does not answer during `run-tool` or
`fetch-tool-file`, the component sees `worker.infra`, but the host aborts the run as an
infrastructure error whatever the component returns: the drone frees the lock and writes nothing.

## The package

```
<name>-<version>.tar.gz      worker.json, worker.wasm, SHA256SUMS
<name>-<version>.tar.gz.sig  ed25519 signature over the SHA-256 of the package (hex)
```

`worker.json`:

```json
{ "name": "mdplain", "version": "0.2.1", "world": "i3cm:worker@0.1.0",
  "description": "Markdown to mdplain", "tools": [], "inputs": ["md"] }
```

| Field | Required | Meaning |
|---|---|---|
| `name` | yes | the worker's name; a job names it, the core mode maps it to a rung |
| `version` | yes | shown as `name@version` in logs and as default `toolVersion` |
| `world` | yes | must name `i3cm:worker` with the host's major and minor version (`0.1`); a patch level may differ |
| `description` | no | |
| `tools` | no | logical tool names the worker calls; empty: it needs no runner |
| `inputs` | no | input names by role (`content`, or a text such as `md`); the first is the default input name |

Unknown fields are refused. The drone checks, in this order: the signature (see below), that
`SHA256SUMS` lists `worker.json` and `worker.wasm` and that every listed file has its checksum,
the manifest, the world, and that `worker.wasm` is a component that fits the world.

| Error | Cause |
|---|---|
| `worker.bad_signature` | the signature fits none of the trusted keys |
| `worker.unsigned` | no signature, and unsigned packages are not allowed |
| `worker.bad_package` | not a tar.gz, `SHA256SUMS` missing, a file missing or with another checksum |
| `worker.bad_manifest` | `worker.json` does not parse or has unknown fields |
| `worker.world_mismatch` | another world or minor version |

This repository has no packer of its own. Pack and sign with the kernel's tool
(`node tools/typecat/pack.mjs worker <dir> --wasm <component.wasm> --out dist --key signing.pem`,
see the kernel's worker guide) and install the package into the core, from where drones fetch it.

### Trusted keys

The drone verifies every package itself, also one the core hands out.

| Source | Flag | Rules |
|---|---|---|
| command line | `--trusted HEXKEY` (repeatable) | an ed25519 public key in hex; weak keys refused |
| key file | `--trusted-file PATH` | one hex key per line, `#` comments; a regular file owned by the drone's user or root and not writable by group or others; symlinks are judged by their target |
| default file | `/run/secrets/trusted-keys` | read when it exists; `--trusted-file none` switches it off |
| development | `--allow-unsigned` | accepts a package without signature; a signature that is present is still checked |

Keys are read only when a package is checked, and before the package is fetched. A bad key or key
file ends the drone with exit code 2; the error names the line, never its content.

## How the drone runs a worker

| Worker form | Flag | Where it comes from |
|---|---|---|
| package file | `--worker wasm:PATH.tar.gz` | the file; the signature from `PATH.tar.gz.sig` next to it |
| package from the core | `--worker worker:NAME` | `GET /v1/workers/NAME/package`, signature from the header `I3cm-Signature`; with `--core`, or with `--packages URL` in the files mode |

**Tools.** Each tool named in the manifest is mapped to the drone's runners. Each `run-tool` call
gets a working directory of its own on the runner (`/work/wt-<pid>-<n>`); its files are uploaded
through port B and placed there. `{cwd}` in arguments and environment values becomes that
directory (LibreOffice wants an absolute profile URL, for example). The directory of the last call
per tool stays until the next call of that tool or the end of the run, so `fetch-tool-file` can
read what the tool produced. Paths must be relative and stay inside the directory.

**Core and files mode.** The document goes in as one input, named by `--input`, else the first of
`inputs` in the manifest, else `content`. The core mode accepts a component only if its name is a
rung of the ladder (`textlayer`, `ocrmypdf`, `docling`, `convert`, `text`) and it reads `content`.
The task is `{"job": "<job directory>"}`. The drone reads from the output:

* the text `md` (links to `data:`, `javascript:` and `vbscript:` taken out), and `mdplain` if
  given (else the drone cuts it from `md`);
* the metric `pages` (default 1) for the verdict figures;
* the component's verdict as the outcome;
* on `ok`, the blobs as images referenced from `md`.

**Job mode.** The module names worker, task and inputs; the drone runs only the worker it was
started with (`drone.worker_mismatch` otherwise). The output goes to the module's done operation:
at most one blob (as a pickup ticket, `ticket`, with `mediaType` and `filename`), `texts`, `metrics`,
`toolVersion` (default `name@version`), and the `note`, also split at `; ` into `warnings`. A
verdict `failed` goes to the fail operation as `worker.failed`. See
[drone-modes.md](drone-modes.md#job-mode).

## Building and testing

A worker is a crate of its own outside the native workspace (`[workspace]` in its `Cargo.toml`),
`crate-type = ["cdylib"]`, built for `wasm32-wasip2` with `wit-bindgen`:

```toml
[lib]
crate-type = ["cdylib"]

[dependencies]
wit-bindgen = "0.63"
```

```rust
wit_bindgen::generate!({ path: "../../wit/worker.wit", world: "worker" });
use i3cm::worker::host::{log, read_input, write_output};
use i3cm::worker::types::Verdict;

struct W;
impl Guest for W {
    fn run(task: String, inputs: Vec<InputRef>) -> Result<Output, Error> { /* … */ }
}
export!(W);
```

```sh
rustup target add wasm32-wasip2
cargo build --release --target wasm32-wasip2 --manifest-path workers/mdplain/Cargo.toml
```

Read inputs in pieces until `read-input` gives none, and bound what you read yourself
(`mdplain` stops at 32 MiB, `archive-pdf` at 64 MiB).

Test a component the way `crates/worker-host/tests/components.rs` does: build it for
`wasm32-wasip2`, load it into a `WorkerHost`, and run it with inputs from temporary files and a
`Tools` implementation of your own. `NoTools` behaves like the kernel's preview. `workers/testkit`
exercises the host: its task names what to do (`loop`, `alloc`, `blobs:<n>`, `tool`, `fail`,
`echo`), so the tests check the budget, memory and output limits, error ids and hints, and that an
infrastructure error of a tool does not count. `crates/drone/src/wasm.rs` runs `mdplain` through
the whole frame. With `I3CM_PACK_DIR` set to a directory holding a package made by the kernel's
packer, its `.sig` and `keys/signing.pub`, a further test opens and runs it.
