# ADR 0001: Remove legacy components without a deprecation period

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

Quilkin has been in development over the past six years. In that time the project has evolved a lot, and we've developed a lot better understanding of the project we want to build. Today there are still a lot of legacy components that make Quilkin less performanant, less approachable, and harder to maintain in terms of operations and code.

## Decision

We're going to critically review which components arre holding back the design of where we want Quilkin to be over the next years, and begin to remove them as much as possible to reduce the amount of work spent building compatibility between new features and old components. These include components such as xDS/mDS.

### Examples

| Pull request | Removed |
|--------------|---------|
| [#1569] | Filters `Concatenate`, `Debug`, `Decryptor`, `Firewall`, `GameProtocol`, `LoadBalancer`, `LocalRateLimit`, `Timestamp` |
| [#1570] | Multiple destinations for one client packet |

## Consequences

- Less code, tests, and documentation to maintain, and fewer restrictions on
  changes to the packet path while the C ABI work is done.
- Operators can lose certain features with no warning in a previous release. This will only apply to components marked as legacy as part of this ADR.

[#1569]: https://github.com/EmbarkStudios/quilkin/pull/1569
[#1570]: https://github.com/EmbarkStudios/quilkin/pull/1570
