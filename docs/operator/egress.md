# Egress and relay

A drone network is internal: tool containers must not reach anything, and a drone should reach
only the core and, for some kinds, a few named servers. `i3cm-egress` from the drone image
provides both ways out. It is static and has two modes. Flags and exit codes are in
[configuration.md](configuration.md#i3cm-egress); the reasons in
[decision 0009](../decisions/0009-egress-by-server-name.md).

```sh
i3cm-egress relay --listen 0.0.0.0:8480 --to core:8480
i3cm-egress egress --allow smtp.example.org:465 --allow imap.example.org:993 [--listen 0.0.0.0]
```

Run it from the drone image with `--entrypoint /i3cm/i3cm-egress`, in a container attached to the
drone network and to the network it leads to.

## Relay: the way to the core

`relay` passes TCP from its listening address to one target and nowhere else. The target is
resolved anew for each connection, so it may restart. An inner name (a container) is allowed.
The relay does not look into the stream: TLS between drone and core, if any, passes through.

The drone then names the relay as its core, for example `--core http://relay:8480` when the core
listens on plain HTTP inside the same host, or `--core https://i3cm.example` with that name
resolving to the relay inside the drone network and the relay leading to the core's port 443.

## Egress: the way to named servers

`egress` (also `out`) listens on each port of its allow list and reads the server name (SNI) from
the TLS ClientHello of every connection. TLS is not opened; nothing beyond the ClientHello is
read before the decision.

| Rule | Value |
|---|---|
| ports | 443, 465, 993 only |
| allow list | 1 to 30 entries of a full host name and a port; no wildcards, no IP literals |
| decision | name and port must be on the list |
| target | only public addresses of that name; private, loopback, link-local, shared, documentation, multicast and reserved addresses are left out |
| refused | no server name; several server names; an encrypted ClientHello (ECH); an IP literal; a name that resolves only to non-public addresses; a ClientHello over 20 KiB |
| list changes | none while running: a new list means a new container |

The drone has no proxy setting. Inside the drone network, the allowed names must resolve to the
egress container (for example through network aliases set by whoever starts the containers).
Drones retry when the way out is briefly gone, so replacing the egress container is safe.

**Mail.** STARTTLS (port 587) begins in plain text, so it never shows a ClientHello and cannot
pass. Through `i3cm-egress`, SMTP works with implicit TLS on port 465 and IMAP with IMAPS on 993.

## Limits

| Limit | Value |
|---|---|
| connections at once, both modes together | 256; further ones are closed and logged at most once a second (`mode: "limit"`) |
| reading the whole ClientHello | 10 s |
| connecting to the target | 10 s for all its addresses together |
| idle | a connection ends when neither direction has moved for 600 s (as long as the core client waits for an answer) |

A half-close is passed on; a direction that is silent does not end one that is busy.

## Log

Each connection writes one JSON line to stdout when it ends; never any content:

```json
{"time": "2026-12-05T10:00:00.000Z", "mode": "egress", "sni": "smtp.example.org", "port": 465,
 "decision": "allowed", "reason": null, "bytesOut": 5120, "bytesIn": 1830, "ms": 2410}
```

| Field | Meaning |
|---|---|
| `mode` | `egress`, `relay` or `limit` |
| `sni` | the server name (egress), else null |
| `port` | the listening port (egress) or the target port (relay) |
| `decision` | `allowed` or `refused` |
| `reason` | why refused, as written: `no TLS` (closed or silent before a TLS record header), `no TLS handshake`, `no ClientHello`, `ClientHello cut off`, `ClientHello too large`, `no server name`, `several server names`, `invalid server name`, `encrypted ClientHello`, `not allowed`, `name not resolved`, `no public address`, `target not reachable`, `target closed`; `too many connections` with mode `limit` |
| `bytesOut`, `bytesIn` | bytes towards the target and back |
| `ms` | duration |

## Caveats

* Filtering by server name trusts the name the client sends. Any name served from an allowed
  name's addresses passes too (domain fronting). The egress limits where connections go, not what
  is said in them.
* Ports below 1024 need the right to bind them: `CAP_NET_BIND_SERVICE`, or
  `net.ipv4.ip_unprivileged_port_start` set low enough in the container's network namespace. The
  image runs as user 10001.
* The SMTP drone's servers are data (`mail:Mailbox.smtpServer`): the manifest asks only for a
  frame of dynamic egress on port 465 (see [manifest.md](manifest.md)); the names are granted per
  deployment. The kind `smtp-order` asks for 993 as well, for the copy in the IMAP sent folder
  (`mail:Mailbox.server`). A mailbox on STARTTLS (587, 143) is not reachable through `i3cm-egress`.
