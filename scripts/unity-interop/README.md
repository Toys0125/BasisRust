# Basis Unity interoperability

BasisRust uses protocol **56**. The v59 image extensions below do not change
version negotiation. A stock v59 client still requires a matching server.

## Image replay and relay targets

Unity registers `BasisImagePickupManager` in its direct handler table. Live image
shares, cache status, offers, download requests and replay data use channel 57.
Ordinary scene handlers use channel 24. The Rust image workload observes only
the direct route, so a replay delivered to the wrong table fails the workload.

An empty scene or avatar recipient list broadcasts to everyone except the
sender. An explicit list delivers once to each named peer, including the sender
when listed. This applies to direct and ordinary messages.

For clients supporting the v59 image extensions, the server accepts a
self-addressed persistence preference (12) and announces ownership changes (11).
The latter names the departing peer and either the successor or `65535` for
removal. The server stamps the notice with each recipient's ID. Only complete
cached images can be replayed under the successor's ID. Successors receive a
fresh offer so they can recover a missed share or interrupted download. If a
recipient cannot queue the handover notice within the departure grace period,
the server closes that connection before releasing the old ID. A v56 client
does not implement these extra notices. See [server configuration](../../BasisRustServer/README.md#configuration)
for the opt-in setting and moderation rules.

## Server applications

Create a [ServerMessageRegistry](../../BasisRustServer/crates/basis-server-core/src/message_registry.rs)
before calling `ServerState::start_with_registries`. The type's documentation
contains a compile-checked example.

- `on_server_bound` receives channel 31 locally. The default server discards
  these messages. They never enter peer broadcast.
- `register_plugin` assigns IDs starting at 64 in registration order. Use stable
  names and registration order. The server advertises each plugin in its login
  manifest on channel 60. An empty registry preserves the core manifest.
- Plugin channels 61, 62 and 63 carry reliable, sequenced and unreliable messages
  respectively. Each frame starts with a little-endian 16-bit ID. The callback
  receives the authenticated session, delivery method and remaining bytes.
  Unknown IDs, short frames and mismatched routes do not invoke a callback.
- `ServerState::send_plugin` takes a session, registered name and body. It
  prepends the ID and honors the recipient's subscription. Peers that have
  yet to send a subscription receive all plugins. An empty subscription
  opts out of all plugins.

## Unity ownership release

`RemoveOwnershipAsync` in the referenced Unity clients waits for a transfer
event. The removal receiver raises `OnOwnershipReleased`. The
[companion patch](ownership-release.patch) listens for the matching release,
checks the connection and removes its listener on all exits. Ordered reliable
requests allow consecutive releases of different objects.

**The patch must be applied to the Unity source and the client rebuilt.**
Deploying the Rust server alone leaves the client method unchanged. In a clean
BasisVR/Basis checkout, use the absolute path to the patch in this repository.

```sh
git apply --check /path/to/BasisRust/scripts/unity-interop/ownership-release.patch
git apply /path/to/BasisRust/scripts/unity-interop/ownership-release.patch
```

## Reproduce the checks

Run these commands at the BasisRust root. The last command needs Python 3,
Git with `--no-lazy-fetch`, the .NET 8 SDK, and a BasisVR/Basis clone containing
both revisions below. Pass `--version v56` or `--version v59` to test one.
It reads committed sources, applies the patch in a temporary directory, and
compiles the ownership API, result type and actual removal handler with
transport and profiler stubs. It leaves the supplied clone untouched and
does not launch Unity.

```sh
cargo test --locked --manifest-path BasisRustServer/Cargo.toml -p basis-server-core --lib -- compatibility:: image_cache::tests message_registry::tests
cargo test --locked --manifest-path BasisRustClient/Cargo.toml -p basis-client-core --lib image_benchmark
python scripts/unity-interop/check-ownership.py /path/to/Basis
```

The [headless image workload](../../docs/performance/image-load-500-20261010.md)
also checks every chunk of three 5 MiB shares. The historical results predate
the channel correction. Use a fresh run to verify the current code.

## Pinned BasisVR references

- v56 at `79aac88f38fe2366ff8cbc239742a7f419ffa409` includes the
  [image manager](https://github.com/BasisVR/Basis/blob/79aac88f38fe2366ff8cbc239742a7f419ffa409/Basis/Packages/com.basis.imagepickup/BasisImagePickupManager.cs),
  [message registry](https://github.com/BasisVR/Basis/blob/79aac88f38fe2366ff8cbc239742a7f419ffa409/Basis/Packages/com.basis.server/BasisNetworkServer/Messaging/BasisServerMessageRegistry.cs),
  [ownership API](https://github.com/BasisVR/Basis/blob/79aac88f38fe2366ff8cbc239742a7f419ffa409/Basis/Packages/com.basis.framework/Networking/BasisNetworkOwnership.cs)
  and [removal handler](https://github.com/BasisVR/Basis/blob/79aac88f38fe2366ff8cbc239742a7f419ffa409/Basis/Packages/com.basis.framework/Networking/Handles/BasisNetworkGenericMessages.cs).
- v59 at `881ebff4e6ddb95edae52f385614495bc68060a5` defines
  [image handover](https://github.com/BasisVR/Basis/blob/881ebff4e6ddb95edae52f385614495bc68060a5/Basis/Packages/com.basis.server/BasisNetworkServer/Networking/BasisNetworkImageCache.cs)
  and [persistence policy](https://github.com/BasisVR/Basis/blob/881ebff4e6ddb95edae52f385614495bc68060a5/Basis/Packages/com.basis.server/BasisNetworkServer/Networking/BasisMediaPersistenceRegistry.cs).
