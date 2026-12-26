# Live loopback regressions

Run from the repository root:

```sh
CARGO_BUILD_JOBS=2 cargo test --manifest-path BasisRustClient/Cargo.toml --test live_loopback
```

These conventional integration tests start the real `basis-rust-client` executable
against `ServerState::start`, which runs the real server transport, authentication,
dispatch, and avatar tick loops. They supplement the existing in-module UDP/admin
tests and C# reliable-channel vectors. The existing client CI `cargo test` step
discovers them automatically.

- Wrong-password rejection before transport/player admission.
- Corrupted Ed25519 identity response rejection after transport acceptance, without
  admitting a player or sending post-auth metadata.
- Correct v56 DID authentication after dropping the first client response; verify
  its signature against the captured nonce, server ID, ephemeral keys, and
  connection payload hash.
- Reliable server-to-client traffic through 160 sequence numbers. Withhold sequence
  zero until an actual gap ACK arrives, then check retransmission, absolute bitmap
  coverage, window refill, and server pending/queued drain.
- Two clients send moving high-quality avatar state and Opus silence. Compare all
  159 pose bytes and sequence to captured uplinks, require forwarding to the other
  peer, and inspect the real client's observer CSV for applied state and decode
  errors. Verify voice sender ID, sequence, silence count, and unchanged Opus bytes
  in both forwarding directions.
- Observer ID publication before the start marker with sender diagnostics
  disabled, plus per-client nominal intervals under mixed avatar cadence.
- Scene traffic over reliable and unreliable relays, shutdown during a long
  scene interval, and client disconnection after CSV reporting errors.
- Additional avatar data and 16 KiB persistence uploads, including verification
  with shared receive enabled and disabled.

The fixture owns a temporary directory, ephemeral loopback sockets, a supervised
client process, and a supervised forwarding task tree. Readiness is based on packet
events and bounded condition checks, not startup sleeps. The successful client
exits via its normal `quit` command. Each scenario runs in a child Tokio task while
its supervisor retains the fixture. Even on an assertion/deadline panic, the
supervisor awaits `ServerState::shutdown()`, kills/reaps the client, and joins the
proxy and its forwarders before propagating the original failure. Each cleanup
operation has a deadline and still runs if an earlier operation fails. An injected
assertion/deadline regression verifies this failure path. `Drop` remains a
best-effort fallback for cancellation. Voice input is a
locally generated mono Ogg Opus silence stream; no user audio, FFmpeg, GPU, audio
device, Unity installation, fixed ports, or external server is required.

## Core tests

The [core test modules](../crates/basis-client-core/src/tests/mod.rs) group
the cross-module regressions by domain. The three profiling tests remain
ignored by default. Run a focused suite from the repository root with
`cargo test --manifest-path BasisRustClient/Cargo.toml -p basis-client-core tests::observer::`.
The `tests::shared_receive::` suite runs on Linux. On Unix, the voice tests
also exercise cancellation and progress reporting with a temporary encoder
stand-in. Use `-p basis-client-core --no-default-features` to check the
library independently of the executable's `clap` feature.

## Pinned evidence and limits

Legacy payload assertions use BasisVR commit
`81f190b217c11c2b39231e0bc9db330fd4a2803c`, specifically:

- `Basis Server/BasisNetworkClient/BasisDIDAuthIdentityClient.cs`: length-prefixed
  challenge, 64-byte Ed25519 signature, and `N/A` fragment convention.
- `Basis Server/BasisNetworkServer/Auth/Password.cs`: configured nonempty password
  rejection. Tests retain the upstream `default_password` and flat PascalCase XML.
- `Basis Server/BasisNetworkCore/Io/NetDataWriter.cs`: encoded string byte count
  includes one, without an extra wire terminator.
- `Basis Server/LiteNetLib/ReliableChannel.cs`: a 4-byte ACK header plus 17 bytes
  for a 128-slot bitmap (last byte padding), absolute sequence bits, and window
  sliding only on arrivals beyond the current window. Existing
  [C# interop vectors](../../scripts/interop/README.md), especially S1/S6/S7,
  remain the independent channel reference and are unchanged.
- `Basis Server/BasisNetworkCore/Serializable/Identity/PlayerIdMessage.cs` and
  `Serializable/Audio/{ServerAudioSegmentMessage,AudioSegmentDataMessage}.cs`:
  small sender ID followed by sequence, silence count, and remaining Opus bytes.
- `Basis Server/BasisNetworkCore/Serializable/Avatar/RemoteAvatarDataMessage.cs`
  and `LocalAvatarSyncMessage.cs`: channel-derived pose quality and fixed payload.
  The live fixture checks the current small-ID high-quality fanout envelope and
  exact pose preservation; existing protocol vectors cover packing/repacking.

The v56 login transcript and sealed packet format are checked against the Rust
implementations; the legacy source pin above does not establish v56 parity. The
proxy uses the server transport's nondefault `test-support` feature to clone the
in-process session cipher. It authenticates and decrypts captured client packets
for payload assertions while forwarding the original encrypted datagrams. The
invalid-signature scenario deliberately mutates and reseals the DID response so
that it reaches identity verification. Production dependencies do not enable
this test API, and session ciphers are never written to disk or sent over IPC.

This is Rust executable-to-Rust server coverage, **not proof of live Unity
interoperability**. The client is a synthetic load client: it ACKs reliable CHAT
payloads without displaying chat, and does not decode/play received voice. Voice
assertions establish server forwarding to the receiving client's socket; avatar
CSV establishes actual client application. Extension bundle/delta codecs are
disabled for this fixture; large IDs, fragmentation, all pose quality levels,
sequence wrap, extension negotiation, and live C# sockets are outside these
scenarios. Merged captures are unpacked independently; CompactMerged handling is
an extension-aware capture helper, not an upstream Unity parity assertion.

Prop/scene script relay and AdditionalAvatarData workloads are covered by the
live suite as well. A long-interval scene regression verifies that `quit` exits
within two seconds and writes the CSV between 60-second send ticks.
A CSV failure regression forces scene and avatar observer write errors, verifies
both clients send disconnects and leave the server, and requires an error exit.
See [script-data-harness.md](../../docs/performance/script-data-harness.md)
for benchmark commands, metrics, and limitations.
