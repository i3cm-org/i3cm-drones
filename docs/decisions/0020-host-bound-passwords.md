# 0020 — Passwords can be bound to hosts; unbound ones draw a warning

- Status: proposed
- Date: 2026-12-05

## Context

The IMAP importer and the SMTP executor take server and credential reference from a mailbox in the
core, and the password from a local secrets file. Whoever may edit a mailbox could point its server
at a host of their own with a valid certificate; the next login would send the password there.

## Decision

1. An entry of the secrets file may be bound to hosts (`{"password", "hosts"}`). A bound password
   goes only to those hosts: exact names, case ignored, no wildcards, no ports.
2. An unbound password still goes to the host the core names, with a warning once per reference
   and host. Refusing it would break existing secrets files.
3. `I3CM_BOUND_SECRETS_ONLY` (any value but empty or `0`) refuses unbound passwords where the core
   names the host. It is opt-in and recommended for new deployments.
4. A missing entry and a binding that does not fit give the same error text, so references cannot
   be probed.

## Alternatives considered

- **Refuse unbound passwords always:** breaks running deployments without warning.
- **Take the server from the local file only:** gives up the mailbox in the core as the single
  place of configuration.

## Consequences

Without a binding, whoever may edit a mailbox can capture an unbound password once; the warning
does not stop that. Open: whether the strict mode becomes the default, for example when a container
starter provides the secrets.
