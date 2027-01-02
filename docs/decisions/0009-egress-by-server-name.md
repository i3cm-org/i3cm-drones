# 0009 — Egress filters by server name against a fixed allow list; the relay goes to the core

- Status: accepted
- Date: 2026-12-05

## Context

Drone networks are internal, so tool containers reach nothing. Some drones must still reach named
servers outside (an SMTP drone, an IMAP importer), and every drone must reach the core. A general
proxy would let a compromised drone reach anything. Most such traffic is TLS, so the server name is
visible before any secret is exchanged.

## Decision

1. `i3cm-egress egress` reads the server name (SNI) from the TLS ClientHello and passes the
   connection only when name and port are on its allow list. It does not open TLS.
2. The allow list is fixed at start: at most 30 full host names, ports 443, 465 and 993 only, no
   wildcards, no IP literals. A new list means a new container.
3. A connection without a name, with several names, with an encrypted ClientHello, or whose name
   resolves only to non-public addresses is refused.
4. `i3cm-egress relay` passes TCP to exactly one target, the core.
5. Every connection writes one JSON line with name, decision and byte counts, never content.

## Alternatives considered

- **An HTTP proxy with CONNECT:** needs proxy support in every client; the drone has none.
- **IP allow lists:** cloud providers change addresses; names are what the operator knows.
- **Opening TLS to inspect content:** needs a trusted interception CA in every drone.

## Consequences

STARTTLS (port 587) cannot pass, since it begins in plain text: mail goes over implicit TLS (465,
993). Filtering by name trusts the name the client sends, so other names on an allowed server's
addresses pass too. Ports below 1024 need the right to bind them.
