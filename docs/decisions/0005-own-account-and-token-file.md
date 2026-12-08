# 0005 — Each drone has its own account and a token in a file

- Status: accepted
- Date: 2026-11-28

## Context

Drones work for a tenant without a person present. Their rights must be small, their actions
traceable, and a lost machine must be shut out without stopping every other drone. Tokens given on
the command line show up in process lists, shell histories and container inspections.

## Decision

1. Each drone and each importer runs under a drone account of its own, with the profiles its kind
   needs.
2. Its token is read from a file that group and others cannot access (mode 600 or 400). No program
   takes a token in argv or the environment.
3. A drone account never grants rights or issues tokens, whatever its profiles.
4. Settings that are not secret may come from the account's `base:DroneConfig`; secrets stay in
   files next to the drone. The drone takes `filters` and `worker` from it, and the job settings
   from its free settings (`config.settings`); flags win.

## Alternatives considered

- **One shared service account for all drones:** one leak exposes all, and the control panel
  cannot tell drones apart.
- **Token in an environment variable:** visible in container inspection and inherited by children.
- **Token as a flag:** visible in the process list.

## Consequences

The control panel shows state, locks, queue and errors per drone. A token can be rotated or a drone
switched off on its own. Rotation today revokes the old token at once, so the drone must be
restarted with the new file; a bridge that avoids the gap is planned with the next kernel
([../operator/tokens.md](../operator/tokens.md)).
