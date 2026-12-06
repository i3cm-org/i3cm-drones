# 0002 — The runner has no authentication and lives in an isolated network

- Status: accepted
- Date: 2026-11-28

## Context

The runner ([0001](0001-tools-unmodified-with-implanted-runner.md)) executes any command it is
sent. It runs inside foreign images where no secret store, no certificate and no shell can be
assumed. Authentication would need a secret in every tool container and a way to rotate it.

## Decision

1. The runner has no authentication of any kind.
2. It must only be reachable from the drone that drives it: tool container and drone share an
   internal network of their own, and the runner's ports are never published.
3. Within the container, the runner gives every task a fresh UID and a private working directory
   when it runs as root, so one task cannot read another task's files.

## Alternatives considered

- **A shared secret per runner:** a secret to create, mount and rotate in every tool container,
  for little gain: whoever reaches the internal network already sits next to the drone.
- **Mutual TLS:** certificates in images without a CA bundle, and the same rotation problem.
- **A Unix socket in a shared volume:** ties drone and tool to one host and one volume layout;
  the network form is just as closed when the network is internal.

## Consequences

The deployment carries the security: a published port 8700 means remote command execution in the
tool container. The operator guide states this rule first. Without root inside the container the
per-task isolation is off and the runner warns; then one runner serves one drone and tenant.
