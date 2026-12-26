# Architecture

The repository contains two Cargo workspaces with separate lockfiles/build
outputs. `BasisRustClient` uses path dependencies on the server workspace's
`basis-protocol` and `basis-transport`; keep the directory layout when building.

| Component | Responsibility |
|---|---|
| `BasisRustClient` | Headless UDP clients, synthetic movement/voice workloads and observer measurements |
| `basis-server-console` | CLI, config startup, console commands and runtime orchestration |
| `basis-server-core` | Admission/auth routing, peer state, avatar synchronization and optional GPU distance processing |
| `basis-protocol` | Shared wire structures, encoding and constants |
| `basis-server-config` | Server XML, startup validation, environment overrides and console edit policies |
| `basis-atomic-file` | Same-directory file replacement, permissions, access rules and durability |
| `basis-transport` | LiteNetLib-shaped UDP transport, reliability, ACKs, fragmentation and peer IDs |
| `basis-server-resources`, `basis-server-storage` | Resource/network-ID state and persistence |
| `basis-server-permissions`, `basis-server-admin` | Permissions, moderation and admin routing |
| `basis-server-health` | HTTP health/status reporting |
| `basis-source-sync` | Read-only upstream source drift tool |

## Working across crate boundaries

- Import `ServerConfig` from `basis_server_config` or its `basis_server_core`
  re-export. The [schema](../BasisRustServer/crates/basis-server-config/src/lib.rs)
  defines field names, defaults, types and live-edit policies together. Use
  `set_live_field` for runtime edits so startup-only values and invalid changes
  are rejected before mutation.
- For a server using the transport directly, pass `&TransportConfig::from(&config)`
  to `TransportHandle::bind_with_config`. Ordered consumers use
  `enable_ordered_admission` and drain both the regular and critical queues.
  Retain the `PeerSession` with queued work because a new connection can reuse a
  numeric peer ID.
- Share packet headers and ACK handling through `basis_transport::wire`.
  The [framing iterators](../BasisRustServer/crates/basis-transport/src/framing.rs)
  validate an entire wrapper before dispatch. The client uses the entry readers
  when it needs to acknowledge a valid prefix before encountering a malformed
  tail. Application message codecs live in `basis_protocol`.
- Library callers can construct `basis_client_core::ClientOptions` directly.
  The optional `clap` feature adds the CLI parser. Both entry points use
  `ClientOptions::validate()` before launching workers.

## Server state and tests

Clones of `ServerState` share one running server. Connection-specific avatar
baselines, subscriptions and rate limits live with
[the peer](../BasisRustServer/crates/basis-server-core/src/peer_runtime.rs).
The dispatcher schedules ordered work, `session_lifecycle` handles admission
and disconnects, and `protocol_dispatch` routes authenticated messages.

Public [wire tests](../BasisRustServer/crates/basis-server-core/tests/wire/main.rs)
share a [loopback client](../BasisRustServer/crates/basis-server-core/src/test_support/loopback.rs)
with tests that need private server state. Run the public suite from the
repository root with
`cargo test --locked --manifest-path BasisRustServer/Cargo.toml -p basis-server-core --test wire`.
The [week simulation](testing/week-simulation.md) exercises the same client over
an accelerated schedule.

## Compatibility and performance

The port follows the BasisVR wire layout and flat PascalCase server XML. See the
[ACK interop vectors](../scripts/interop/README.md),
[moderation comparison](basisvr-moderation-permission-comparison.md), and
[pinned audit record](reviews/findings-verification-2026-10-03.md) for reference
scope and remaining parity limits. Source drift alone does not establish runtime
compatibility.

Avatar synchronization uses Rayon workers; the receiver-cycle scheduling policy
is separate from that executor. GPU support requires an explicit build feature
and runtime setting. See the [server README](../BasisRustServer/README.md) for
current scope and [performance evidence](performance/results/README.md) for
workload/measurement limits. Workspace merging, a custom executor and nested XML
configuration are design proposals, not implemented prerequisites.
