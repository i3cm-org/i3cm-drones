# 0011 — Images and worker packages are signed

- Status: proposed
- Date: 2026-12-05

## Context

A drone image runs with a tenant's token next to its documents. A worker package is fetched from
the core at run time and executed. Whoever can swap either one can read or alter documents.

## Decision

1. The drone image is built by the repository's workflow on a version tag and signed by digest
   with cosign and the organisation's key. The workflow verifies the signature against
   `deploy/cosign.pub` before it ends. The signature is not put in a public transparency log.
2. Worker packages carry an ed25519 signature over the SHA-256 of the package file. The drone checks it against keys
   it trusts (`--trusted`, `--trusted-file`) before it runs the worker. Weak keys are refused and
   the strict check is used. Unsigned packages run only with `--allow-unsigned`, for development.
3. The package's manifest must name the world `i3cm:worker` with a matching major and minor
   version; unknown fields are refused.

## Alternatives considered

- **Trust the registry and TLS only:** a moved tag or a compromised registry account would go
  unnoticed.
- **Keyless signing with a public transparency log:** ties every build to an outside service and
  publishes build metadata; a key held by the organisation was chosen.
- **Trust packages because the core serves them:** a compromised core account could then run code
  in every drone.

## Consequences

Operators verify the digest they run with `cosign verify --insecure-ignore-tlog=true`; the flag is
deliberate and documented. The public key must come from a trusted copy. Key rotation means a new
`cosign.pub` and new trusted worker keys in every drone. Tool images are third-party and not signed
by us; the manifest pins tested versions, and starters take digests from their own signed list.
