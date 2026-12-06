# Runner protocol

`i3cm-runner` is a static, tool-agnostic task runner. It is mounted read-only into an unmodified
official tool image and set as its entrypoint. It knows nothing about the tool: the caller says
which command runs with which arguments. The drone is its only intended caller; this page is for
anyone who drives a runner directly or reviews it.

**There is no authentication of any kind.** Whoever reaches port A can run any command in the
container and read or delete any file the runner process may read or delete, including through
`GET /file`. Put the tool container in an internal network with the drone that drives it and
publish no port. See [decision 0002](../decisions/0002-runner-without-authentication.md).

## Port A (HTTP, default `0.0.0.0:8700`)

| Call | Body | Answer |
|---|---|---|
| `GET /health` | | `ok`, `version`, `uptime_s`, `busy`, `current` (`cmd`, `running_s`, or null), `tasks_done` |
| `POST /run` | a task (below) | the outcome (below); `409` while another task runs |
| `POST /place` | `{"id", "path"}` | moves an upload from port B to `path` (parent directories created); answers `path` and `size`; `404` for an unknown id. An id is used once |
| `GET /file?path=/abs/path` | | the file's bytes; `404` if it cannot be opened |
| `GET /list?path=/abs/dir` | | `files`: regular files below the directory, relative paths with `size`, sorted |
| `POST /remove` | `{"path"}` | deletes a file or a directory tree; `/` is refused; a missing path answers `removed: null` |

JSON bodies are at most 4 MiB. Errors answer `{"error": "<text>"}` with status 400 or 404;
`POST /run` answers 409 while another task runs (busy). Each
request runs on a thread of its own, but only one task runs at a time.

### Task

```json
{"cmd": "ocrmypdf", "args": ["--version"], "cwd": "/work/job-1-7",
 "env": {"OMP_THREAD_LIMIT": "1"}, "timeout_s": 60, "max_output": 65536, "list_files": true}
```

| Field | Default | Meaning |
|---|---|---|
| `cmd` | required | the program; looked up on the image's `PATH` unless absolute |
| `args` | `[]` | arguments, passed as they are (no shell) |
| `cwd` | none | working directory; created if missing |
| `env` | `{}` | added to the runner's environment |
| `timeout_s` | required | deadline for the whole process group, in seconds |
| `max_output` | 1 MiB | bytes kept per stream: the first and the last half |
| `list_files` | `true` | list the files below `cwd` after the run |

### Outcome

| Field | Meaning |
|---|---|
| `exit_code`, `signal` | how the process ended (one of them) |
| `timed_out` | the deadline passed |
| `duration_ms` | wall-clock time |
| `stdout`, `stderr` | head and tail of each stream, with `[... N bytes dropped ...]` between |
| `stdout_bytes`, `stderr_bytes`, `stdout_truncated`, `stderr_truncated` | counts |
| `files` | regular files below `cwd` (`path` relative, `size`), at most 10,000; links are not followed |
| `error` | the command could not be started, or `cwd` could not be created or isolated |

### Process handling

* Each task runs as a fresh process in its own process group, with stdin closed.
* When the deadline passes, the whole group gets SIGTERM, then SIGKILL after 3 s.
* After the leader exits, anything left in the group is killed as well.
* The runner reaps every child with `waitpid(-1)`, so it can run as PID 1. It ends at once on
  SIGTERM or SIGINT.

## Port B (raw TCP, default `0.0.0.0:8701`)

One file per connection. Send the bytes, half-close the sending side, read one line:

```
<id> <size> <sha256>
```

On failure the line starts with `ERR `. Ids are `f` followed by 24 hex digits.

```sh
nc -q 5 runner 8701 < document.pdf      # or: nc -N runner 8701 < document.pdf
```

A connection that sends nothing for 300 s ends. Uploads that were not placed expire after one
hour (checked every 5 minutes).

## Isolation per task

When the runner runs as root inside its container (no `--user`, or `--user 0:0` for images that
set a `USER` of their own) and `I3CM_RUNNER_ISOLATE` is not `0`:

* every task runs under a fresh UID and GID (from 40000, 20,000 of them before the range wraps;
  `I3CM_RUNNER_UID_BASE` moves the start), supplementary groups dropped, with `no_new_privs`;
* a `cwd` below the work root (`/work`, or `I3CM_RUNNER_WORK`) is given to that UID with mode 700,
  and `HOME` is set to it unless the task sets one; another `cwd` (such as `/tmp` for version
  probes) stays as it is;
* the spool is root's with mode 700; directories `/place` creates are root's with mode 700 and
  placed files mode 600, until their task gets them.

A tool that reads files it was not given then sees neither other tasks' directories nor uploads.
Files everybody may read (`/etc/passwd`, the tool itself) stay readable. Mount `/work` as a
`tmpfs` with `mode=711`.

Without root, or with `I3CM_RUNNER_ISOLATE=0`, all tasks run as the runner's user and can read
each other's files; the runner warns at start. Then use one runner per drone and tenant.

## Command line

```
i3cm-runner [--http ADDR] [--raw ADDR] [--spool DIR]
i3cm-runner install DIR
i3cm-runner --version
```

`install DIR` copies the runner into `DIR/i3cm-runner` (mode 0555), written under a temporary name
and renamed, so the file appears complete or not at all; it serves to fill a read-only volume from
an image without a shell. Flags, environment variables and exit codes are in
[../operator/configuration.md](../operator/configuration.md#i3cm-runner).
