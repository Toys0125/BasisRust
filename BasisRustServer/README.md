# Basis Rust Server

Rust workspace for porting the Basis C# server console and server runtime.

The current implementation establishes the reusable workspace, protocol crate,
server config compatibility, LiteNetLib-shaped UDP transport, server core
accept/auth/spawn routing, health endpoint, persistent storage,
moderation and admin permissions, console commands, and source drift detection.

Voice uses dedicated batching and send threads, with bounded admission and fair
recipient turns. Avatar pose/delta input uses a separate thread; avatar downlinks
retain their tick and flush workers. See the
[voice processing and load-test report](../docs/performance/voice-isolation.md).

The avatar loop normally targets 4 ms between passes. When sustained work
exceeds the tick budget, it can batch updates for up to 12 ms between passes.
The base send interval and receiver slice count limit that delay. A late
visit carries at most half an interval forward to avoid accumulating delay.
With `HealthIncludeExtendedMetrics=true`, verbose status shows the target
`tick_period_ms`, extra poses buffered during bursts (`pending_buffered`) and
poses discarded on overflow (`pending_replacements`). The corresponding
`/health` fields are `avatarTiming.tickPeriodMs`, `avatarSync.pendingBuffered`
and `avatarSync.pendingReplacements` in extended metrics.

Linux servers batch avatar datagrams across receivers with `sendmmsg` by
default. Set `BASIS_AVATAR_SENDMMSG=false` to disable it. The default Linux
flush uses one lane to limit contention on the shared UDP socket. Set
`BASIS_AVATAR_FLUSH_LANES=0` to let the flush use all selected build workers.
See the [600- and 601-peer benchmarks](../docs/performance/avatar-tick-pacing.md#matched-benchmark-results-601-and-600-peers).

The transport defaults to one UDP receive worker on all platforms.
`BASIS_UDP_RECEIVE_WORKERS` accepts 1–64. Linux uses a dedicated receive
thread with one worker and asynchronous receive tasks with two or more.
Windows and macOS always use asynchronous receive tasks.

### Avatar send workers

Leave `BSRMaxDegreeOfParallelism` at `0` for automatic sizing. The server
detects available CPUs and the Rayon pool size, then spreads each receiver
slice across workers according to measured build and send times. A positive
value pins the worker limit, capped by available CPUs and the Rayon pool.
`BSRSendPhaseBudgetPercent` defaults to `0` for a 60% share of the paced
tick. Positive values are clamped to 20–85%. Both settings support runtime
configuration refresh.

With extended metrics enabled, the verbose `Avatar workers` line shows the
selected worker count and current ceiling, measured pairs per worker per
millisecond, budget usage and process CPU. A `send_duty` of 1.0 means the
pass used its entire budget. See the [worker policy and measurements](../docs/performance/avatar-tick-pacing.md#automatic-send-workers)
for the corresponding health fields and how to compare a pinned setting.

## Run

Requires Rust 1.95.0 or later. Both workspaces are checked on Rust 1.95.0 in PR
CI; automated PGO release builds use Rust 1.99.0. See
[prerequisites](../README.md#prerequisites).

Optional native Linux x64 [qualified PGO builds](../docs/performance/server-pgo.md)
train with the Rust client and require passing matched ordinary/PGO gates.
Ordinary builds retain their current defaults.

```powershell
cargo run -p basis-server-console -- --base-dir . --config config/config.xml
```

By default, data paths are relative to the executable directory, matching BasisVR.
`--base-dir .` selects the current directory. `--config` chooses the configuration
file; permission and moderation files remain under `<base-dir>/config/`.

Useful flags:

```text
--base-dir <path>
--config <path>
--no-console
--port <u16>
--health-host <host>
--health-port <u16>
--log-level <filter>
```

## Configuration

### World database durability

The file-backed world database is atomically snapshotted to `config/database.json`
when changed, with periodic coalesced saves every 30 seconds. A sudden process or
machine failure can therefore lose up to roughly 30 seconds of recent world
database changes. Normal shutdown saves again after accepted work and cleanup
finish; in-memory mode does not write a snapshot.

### Player storage compatibility and administration

The storage network protocol is BasisVR compatible. C# file saves use checksummed
binary `.bsr` records; Rust file storage uses JSON. When persistent **SQLite** is
selected, startup automatically imports valid C# saves from
`storage/players/<first-two-hash-characters>/<owner-hash>.bsr` next to the SQLite
database. Existing accounts are preserved, source files are unchanged, and
migration markers prevent restart from resurrecting subsequently wiped accounts.
An invalid new save rolls back the import and disables storage with an error.
File/JSON, memory, in-memory SQLite and PostgreSQL do not import `.bsr` files.

For backups, conversion checks, and the explicit SQLite-to-remote-PostgreSQL
migration script, follow the [player storage migration guide](../docs/operations/player-storage-migration.md).
Rust backend changes still do not synchronize or migrate existing JSON/SQL data.

Local console commands work with memory, file, SQLite and PostgreSQL backends:

- `/storage`: active backend, account count and serialized record bytes.
- `/storage show <uuid>`: a player's scopes, keys and value sizes, never values.
- `/storage wipe <uuid>`: permanently remove **all scopes** for that identity and
  reclaim its quota. This also removes corrupt records without decoding them.

Commands use the verified player UUID/DID as the identity, as stored in the
permissions data. They are local operator commands, not remote player requests.
Wipes are serialized with normal writes; a subsequent client write can recreate
an account. A console timeout does not cancel an operation already in progress.

Set requests consume both operation and byte tokens for every backend: ten writes
burst, two writes per second, plus a byte burst of twice the per-player quota and
refill of half that quota per second. At the default 16 KiB quota, this means a
32 KiB byte burst and 8 KiB/s refill. Delete and Clear consume write-operation
tokens but no byte tokens, so byte throttling does not prevent cleanup. After a
quota reduction, a shrinking payload larger than the new byte burst can spend
from a full bucket once; its complete byte cost remains as debt until refilled.

### Cilbox SQL player storage (optional)

For a common interface across file, memory, SQL, and application-defined
backends, including registration and implementation examples, see
[Custom player-storage backends](docs/storage-backends.md).

`StorageEnabled`, `StorageBackend`, `StorageConnectionString`, and `StorageSqlTable`
are startup settings. Edit them in the server XML configuration and restart the
server; `/config set` rejects live changes to these fields without changing the
running configuration. `BASIS_STORAGE_URL` is also read only at startup.
Storage quota limits can be changed live.

Persistent storage reconciles aggregate usage at startup, then updates accounting
with each mutation instead of rescanning every account. File storage uses an OS
directory lock and a recovery ledger; SQL storage maintains totals with database
triggers. Deleting the last key or clearing the last scope removes the account's
file or SQL row. Legacy empty accounts are removed during startup reconciliation.
Stop the server before manually editing player files.

SQL table names are ASCII identifiers of at most 63 bytes. The PostgreSQL user
must own the storage table and its accounting objects, and have permission to
create tables, functions, and triggers in the configured schema.

Build or run with the `sql-storage` feature to add PostgreSQL and embedded
SQLite support. The feature is **off by default**; the existing `file` and
`memory` storage backends continue working without it.

```sh
cargo run -p basis-server-console --features sql-storage -- --base-dir .
# Or: cargo build --release -p basis-server-console --features sql-storage
```

Set these fields in `config/config.xml` (inside the `<Configuration>` element):

```xml
<StorageEnabled>true</StorageEnabled>
<StorageBackend>sql</StorageBackend>
<StorageSqlTable>basis_storage</StorageSqlTable>
<StorageMaxBytesPerPlayer>16384</StorageMaxBytesPerPlayer>
<StorageMaxTotalMegabytes>256</StorageMaxTotalMegabytes>
```

For **remote PostgreSQL**, supply its connection URL as
`BASIS_STORAGE_URL` (recommended, to keep credentials out of XML),
for example `postgresql://user:password@db.example.net:5432/basis?sslmode=require`.
Alternatively, set `<StorageConnectionString>postgresql://...</StorageConnectionString>`
in the server XML. `BASIS_STORAGE_URL` overrides the XML value. TLS is
available via SQLx/rustls; use `sslmode=require` for remote connections.

**SQLite fallback:** With no remote URL, or if PostgreSQL cannot be connected
to at startup, the server automatically opens
`<base-dir>/storage/players.sqlite3` (creates it if missing). SQLite is
embedded; there is no local database service to install. If
`HasFileSupport=false`, the fallback SQLite database is in-memory instead.

The chosen backend is logged on startup without printing connection
credentials. Remote and fallback SQLite databases are **separate datasets**:
falling back does not migrate existing PostgreSQL data, and when PostgreSQL
becomes reachable on the next server restart, it is used again. A live
PostgreSQL outage returns a storage-unavailable response rather than silently
switching stores in the middle of a session (avoids split-brain writes).
If PostgreSQL connects but its schema/accounting initialization fails, storage
is disabled with an explicit error instead of selecting a different database.
Back up the SQLite file and remote database independently. Changes to
`StorageBackend` likewise do not migrate old `file` storage records.

The server checks verified DID identity and the `basis.storage.use`
permission before allowing Get/Set/Delete/Keys/Usage/Clear. SQL writes use
transactions; PostgreSQL updates are serialized for cross-instance quota
correctness. Storage byte limits and per-player operation throttles apply to
both SQL variants. Non-SQL builds do not link SQLite or PostgreSQL libraries.
The SQL table name must be a safe SQL identifier (letters, digits,
underscores; cannot start with a digit). Only PostgreSQL remote URLs are
supported; a MySQL URL is not a PostgreSQL connection.

Image sharing uses the C# server's bandwidth governor and bounded image cache.
`ImageShareEgressMegabitsPerSecond` (default 200) sets each sharer's relayed
payload budget, counting recipient fan-out. Enforcement applies
`ImageShareEgressEnforcementPercent` (default 150, minimum 100) and permits two
seconds of burst credit. A chunk can spend beyond that credit; subsequent
messages are dropped until the debt refills. This can end an over-budget image
transfer. Setting the egress rate to 0 disables enforcement.

With `ImageCacheEnabled=true` (default), completed images are offered to arriving
players and peers who missed the original targeted share. Unity registers the
image manager on direct scene channel 57. Cache state, offers and replays all
use that channel. Clients request nearby images. The server sends the cached
spawn, latest transform, chunks and eligible animation data in order. Each
recipient's replay
is paced at `ImageShareDownloadMegabitsPerSecond` (default 200), with the same
two-second burst allowance and a 25 ms pump. A download rate of 0 sends new
replays inline; switching to 0 discards already queued replay work, matching C#.
Credit and debt persist between requests even when the replay queue drains.
GIF locks and their moderation bypass apply to animation uploads and cache requests.

`ImageCacheMaxMegabytes` (default 512) caps retained payload and chunk-slot bytes;
`ImageCacheMinimumPerOwnerMegabytes` (default 32) sets the floor for each owner's
fair share. Rust charges its actual chunk-slot size. Cached chunks are shared
with replay queues. Despawn, eviction and owner departure invalidate old replay
handles, including payloads already taken by the pump. Cancellation is ordered
against transport admission so a queued replay cannot resurrect a removed card.

On departure, the server clears the peer's budget and queued downloads. By
default it removes their images. Set `KeepSharedMediaOnLeave` to `true` in XML
or the environment to keep complete cached images on a normal departure.
Clients can also opt in for their own shares with a self-addressed preference
(opcode 12) even when the server-wide setting is false.

The server tries the longest-connected remaining player first. If their queue
stays full through the departure grace period, the server disconnects them and
tries the next player in join order. Other peers learn the new owner's ID only
after that player's queue accepts the handover notice. Peers receive the
handover or removal notice (opcode 11) even with caching disabled. Kicks, bans
and departures without a successor always remove the images. Incomplete uploads
never transfer.
Server shutdown resets all image state. `ServerState::image_egress_dropped()`
exposes refused message and fan-out byte counts, and `image_cache_stats()`
exposes cache occupancy. See the [Unity interoperability notes](../scripts/unity-interop/README.md)
for version limits, the plugin API and reference revisions.

The original bandwidth governor and cache follow BasisVR revision
`978a4b7202f299d20e79f4893bed11c879419f0a`, specifically
`Basis Server/BasisNetworkServer/Networking/BasisImageBandwidthGovernor.cs` and
`BasisNetworkImageCache.cs`. Image scene payloads remain wire-compatible and
ordinary scene traffic retains its separate governor.
Integration corrections are intentional: data rejected by upload enforcement
is excluded from the cache, so rejected transfers cannot bypass the limit through
cached downloads. Cache requests and despawns still update cache state when their
live relay is refused.
Download credit survives idle queues, and replay buffers cannot outlive their
cached image. Cached poses follow the latest relayed pickup transform: any player
can control a card in the C# protocol, so the original sharer is not a movement
authority. Server arbitration of pickup claims is outside this port.

Server startup precedence (highest wins): explicit `--port`, `--health-host`,
`--health-port` and `--no-console`; environment overrides; XML supplied fields;
`ServerConfig` defaults. `--log-level` controls tracing separately. Environment
names use exact PascalCase config field names (for example `SetPort`); invalid
non-secret scalar environment values are ignored. `BASIS_SERVER_PASSWORD` takes
precedence over legacy `Password`. A supplied empty or non-Unicode password
environment override stops startup without printing its value; it never becomes
an empty-password bypass. No secret is generated automatically.

Authentication starts enabled, but a new configuration has an empty password
and startup fails until `Password` or `BASIS_SERVER_PASSWORD` supplies a
non-empty value. Existing XML with an omitted or empty password also fails
closed. To intentionally allow passwordless/public access, set
`<UseAuth>false</UseAuth>` in XML (and leave the password environment variables
unset). The known compatibility value `default_password` is accepted only when
an operator explicitly supplies it in XML or an environment override.

The default config path is `<executable-directory>/config/config.xml`, not the
tracked top-level `Config.xml`. A relative `--config` is resolved under
`--base-dir`; an absolute path is used directly. A missing file is created from
defaults before environment/CLI overrides. Malformed XML or invalid supplied
server scalar fields fail startup. Old config versions or missing extended
metrics fields are upgraded/saved before runtime overrides are applied.

`BasisRustServer/Config.xml` is a tracked minimal server sample with valid flat
PascalCase fields. Its former `Ip`, `Port`, `ClientCount`, `AvatarPassword`,
`AvatarUrl` and `AvatarLoadMode` tags belonged to the client template and were
ignored by the server. Client Avatar fields remain supported in the client's
tracked sample; the two schemas are distinct. Copy the server sample to an
ignored local config if desired:

```sh
mkdir -p config
cp Config.xml config/config.xml
cargo run --locked -p basis-server-console -- --base-dir . --config config/config.xml
```

From this workspace, these commands use `./config/config.xml`. Keep the
compatibility default password for local parity tests only; configure matching
non-empty deployment passwords on clients. `ApiEnabled=false` and
`MaxSceneRelayMegabitsPerSecondPerPlayer=0` remain upstream defaults. Operators
can set relay limits.

The optional REST management API uses `ApiEnabled`, `ApiHost`, `ApiPort`, and
`ApiKey`. It starts only when enabled with a nonempty key, matching BasisVR.
The Docker image health endpoint defaults to TCP port 10666. When changing it in Docker Compose, set
`BASIS_HEALTH_PORT` so the service, health check, and published port stay aligned.

### REST management API

Configure these XML fields and restart the server:

```xml
<ApiEnabled>true</ApiEnabled>
<ApiHost>localhost</ApiHost>
<ApiPort>10667</ApiPort>
<ApiKey>replace-with-a-long-random-secret</ApiKey>
```

Every request requires `Authorization: Bearer <ApiKey>`. The API defaults to
loopback HTTP; use an HTTPS reverse proxy for remote access. An invalid host
or an occupied API port fails server startup. These four fields require a restart
when changed. The health listener remains separate.

| Method | Path | Operation |
| --- | --- | --- |
| POST | `/api/announce` | Broadcast `{"message":"Hello"}` |
| POST | `/api/announce/{uuid}` | Send a message to one player |
| GET | `/api/players` | List netId, UUID, display name, platform and position |
| GET | `/api/worlds` | List scene worlds, flags and load strategy |
| POST | `/api/worlds` | Load or predownload a world |
| DELETE | `/api/worlds/{netId}` | Unload a world |
| DELETE | `/api/worlds` | Clear all scenes and their preload sessions |
| POST | `/api/worlds/switch` | Announce and start a synchronized world switch |

World loads accept `url` (HTTPS), `password`, optional `persistent` (default
false), and `strategy`: `"immediate"`/`0`, `"synchronized"`/`2`, or
`"predownload"`/`3`. A password may instead be embedded in a URL fragment
(`https://host/world#password`, including Base64 fragments); an explicit
`password` takes precedence. Predownload broadcasts to current players without
adding a loaded world or replaying it to later joiners. Worlds belong to
`server` and are admin locked. Synchronized loads replace previous scenes when
clients finish preloading, or immediately if no players are connected.

Switch requests accept the same URL, password and persistence fields, plus
optional `announceMessage` and `delay` (integer seconds, 0–300). The strategy is
always synchronized. Delayed switches are cancelled on shutdown. Messages are
limited to 512 UTF-16 code units and request bodies to 1 MiB. The API admits
32 concurrent requests; excess requests receive 503. Requests time out after
30 seconds. At most 32 delayed world switches may be pending; extra switches
receive 503 before being announced or scheduled. URLs and decoded passwords
must each fit the protocol limit of 65,534 UTF-8 bytes, or receive 400.
Responses use the BasisVR JSON envelopes (`players`, `worlds`,
`ok`, `netId`, `unloaded`, or `error`) and status codes 400/401/404/405/413
for invalid input, authentication, missing resources, methods, and body limits.

```sh
curl -H "Authorization: Bearer $BASIS_API_KEY" http://localhost:10667/api/players
curl -H "Authorization: Bearer $BASIS_API_KEY" -H 'Content-Type: application/json' \
  -d '{"url":"https://host/world","password":"world-password","announceMessage":"Switching worlds","delay":10}' \
  http://localhost:10667/api/worlds/switch
```

### Upload budget

`MaxUploadBytesPerSecondPerPlayer` defaults to `131072` (128 KiB/s) for each
authenticated connection before fanout. Set the same XML/environment field to
`0` to disable admission. The budget counts application payload bytes, including
avatar additions and Scene envelopes, once before coalescing or relay; transport
headers, retries and protocol/control traffic are excluded. It allows a two-second
burst. Excess unreliable/sequenced data is dropped and counted; excess reliable
data disconnects that connection with an explicit reason. A reliable frame larger
than the burst can spend from a full bucket and must repay its complete byte cost
before another such frame is admitted. Other data resumes only after that debt is fully repaid and new credit has accrued.

`BasisImagePickupManager` Scene traffic remains exempt and uses the separately
advertised image allowance. Rust enforces the separate image fanout governor and cached replay limits
ported from C#, described above. Image chunks bypass the generic upload cap
and are charged by that separate governor.
`extended.uploadBudget` reports accepted/rejected bytes/messages, reliable
rejections, oversized reliable admissions and image exemptions. This is separate
from the optional after-fanout Scene Mbps limit and pending-message queue quota.
`extended.images` reports image egress refusals/bytes and cache counts/bytes;
older binaries without that optional field have unavailable image telemetry.

Runtime overrides are not automatically saved. The explicit `/config save`
command writes all current in-memory values, including environment secrets, to
the selected config file. Config inspection redacts secret fields, but the saved
XML is private operator data. Ignore rules do not protect tracked sample edits.

## Docker deployment

From `BasisRustServer/`, Docker builds use the pinned official
[Rust 1.95.0 release](https://blog.rust-lang.org/2026/04/16/Rust-1.95.0/) and
[Alpine image](https://hub.docker.com/_/rust) (`rust:1.95.0-alpine`). The
runtime uses the official Alpine 3.22 image. Its multi-platform index digest is
`sha256:bfe7ceb9f09ec0566c48fb93356e45a47a00be5a1dd14fa5b909e7709c66b034`;
the Rust builder index digest is
`sha256:606fd313a0f49743ee2a7bd49a0914bab7deedb12791f3a846a34a4711db7ed2`.
`--locked` preserves the dependency lockfile. CPU-only builds are the default.
Docker daemon access and Compose are prerequisites for these commands.

Inject the password at runtime, rather than baking it into an image layer.
For Bash, read it without putting the value in command history:

```sh
read -rsp 'Server password: ' BASIS_SERVER_PASSWORD; printf '\n'
export BASIS_SERVER_PASSWORD
# On Linux, match the account that owns the bind-mounted files (use a non-root account).
export BASIS_UID="$(id -u)" BASIS_GID="$(id -g)"
mkdir -p config logs data/initialresources data/defaultlibrary data/CrashReports
docker compose -f docker-compose-server.yml up --build -d
unset BASIS_SERVER_PASSWORD BASIS_UID BASIS_GID
```

Compose requires a non-empty value. The image alone also accepts a mounted XML
password or either supported password environment name; without one, startup
fails closed. Never pass an empty `Password` value.

The container uses `--base-dir /app`, so the Compose mounts `./config:/app/config`
and `./logs:/app/logs` match the runtime paths. Bind mounts under `./data/` provide
writable storage for `initialresources`, `defaultlibrary`, and `CrashReports`;
config/log mounts retain their existing host paths. The server defaults to UID/GID 10001; set
`BASIS_UID` and `BASIS_GID` to the non-root owner of existing bind-mounted files.
A one-shot permissions service initializes only empty root-owned mount directories.
By default it never recursively changes ownership or alters existing files; operators must
provide mounts writable by the configured account. Docker
stops the server with SIGINT so its bounded shutdown saves persistent state.
Without the base-directory flag the executable
in `/usr/local/bin` would look under `/usr/local/bin/config`. The build context
excludes local config, logs, captures and target outputs. Container health still
binds to loopback by default; publishing port 10666 does not itself expose that
listener. To expose it intentionally, set `HealthCheckHost=0.0.0.0` and restrict
host/network access. UDP port 4296 is published. See [security guidance](../SECURITY.md).

When upgrading an older root-running Compose deployment, stop it and back up
`config/` and `logs/` before starting the new server. Export `BASIS_UID` and
`BASIS_GID` for the non-root account that should own the deployment files, as
above. If existing mounts or files are not writable by that account, use this
explicit, one-time migration:

```sh
BASIS_MIGRATE_ROOT_OWNERSHIP=true docker compose -f docker-compose-server.yml up --build -d
```

This opt-in transfers only root-owned entries in the five persistent mounts to
the configured account. It preserves other owners and file modes, does not follow
symlinks, and does not traverse nested filesystems. Subsequent starts should omit
the migration flag. Writable root-owned mounts (including group/ACL access) can
run without migration. Setup leaves populated mounts unchanged and lets the
server's actual file access determine whether permission changes are needed.

## Test

```powershell
cargo test
```

## GPU distance processing

GPU offload is excluded from default builds, including its backend dependencies.
CPU processing is used even if a saved config sets `EnableComputeOffload=true`.
To compile GPU support, build from this workspace with the explicit feature flag:

```powershell
cargo build --release -p basis-server-console --features gpu
```

Then set `EnableComputeOffload=true` in the server config to use GPU computation
of avatar distances, quality tiers, and encoded send intervals. The runtime
setting defaults to false even in GPU-capable builds. `ComputeDevice` accepts an
adapter name substring or index; an empty value selects an available hardware
adapter. Software adapters are rejected. An unavailable or failed GPU falls
back to CPU distance processing.

In the [matched 2,000-client tests](../docs/performance/cpu-vs-gpu-decisions-2000.md),
GPU offload was slightly slower on average: p95 update gaps were 862 ms versus
861 ms on CPU. That difference was within run variation, and throughput was
effectively tied. GPU also used 1.4% more server CPU and 50% more peak resident
memory. CPU is the recommended option for this tested workload; other hardware
and workloads may differ.

Two buckets hold captured peer positions and packed tier/interval decisions. The server reads
one immutable bucket while a dedicated worker uploads, computes, and reads back
the other. Completed buckets are published every
`ComputeDistanceUpdateIntervalTicks` ticks (32 by default). The server tick never
waits for GPU completion. A late result keeps the previous bucket active; data
older than two publication periods falls back to CPU processing. New peers and
reused peer IDs also use CPU processing until their incarnation appears in a
completed bucket. The GPU flags decisions near floating-point boundaries, and
the worker corrects them using CPU arithmetic on the captured positions before
publication. Receiver builds read ready decisions without floating-point checks.
Each pair uses two result bytes. Reduction-policy changes invalidate old buckets
and cached decisions; unsupported GPU policies use CPU processing.

This deliberately delays distance decisions until bucket publication; packet
building and transport remain on the CPU. With `HealthIncludeExtendedMetrics`
enabled, `extended.avatarSync.gpuDistance` reports the adapter, active epoch,
submissions, swaps, missed swaps, stale fallbacks, and errors. `computedPairs`
and `correctedPairs` count worker-produced decisions and boundary corrections;
`lastWorkerMicros` and `maxWorkerMicros` measure complete worker jobs, including
GPU waits, readback, and correction. A non-null active
epoch confirms that GPU results are in use. Set `EnableComputeOffload=false`
to use CPU distance processing exclusively.

## Drift Check

Checks C# source from the Basis git repo against local Rust source:

```powershell
cargo run -p basis-source-sync
```

Options:
- `--repo <url>` - Git repo URL (default: `https://github.com/BasisVR/Basis/`)
- `--branch <branch>` - Branch to check (auto-detected as 'developer')
- `--rust-repo <url>` - Alternative Rust repo URL
- `--rust-source <path>` - Path to local Rust source

```powershell
# Check a specific branch
cargo run -p basis-source-sync -- --branch main

# Use a different C# repo
cargo run -p basis-source-sync -- --repo https://github.com/example/CsharpSource
```

## Current Scope

Implemented now:

- workspace and crate layout
- `basis-protocol` constants, readers/writers, message structs, DID payloads, server-info, avatar bundle helpers
- `basis-server-config` owns XML defaults, environment overrides and live edits. Server embedders can import `basis_server_core::ServerConfig`. Standalone transports use `basis_transport::TransportConfig`.
- `basis-transport` UDP server event loop and LiteNetLib-shaped packet handling
- `basis-server-core` startup, auth parsing, accept/finalize, metadata/spawn fanout, basic movement/chat/database routing
- `/health`
  - Legacy transport fields follow `EnableStatistics`, retaining their numeric types and names. BasisRust has no separate C#-style unreliable/voice queue, so `queuePerPeer`, `voiceQueuePerPeer`, and `droppedVoice` remain compatibility placeholders (`0`). In pinned BasisVR `81f190b`, the queue fields are per-peer **capacities**, and the drop fields count items shed on queue overflow. Rust's existing `droppedUnreliable` mapping remains the count of nonblocking UDP `WouldBlock` attempts, including reliable retries; it is not a C# queue-overflow count or an actual datagram-loss count.
  - The always-present `statisticsCapabilities` object reports `enabled` and availability for `sent`, `recv`, `packetsSent`, `packetsRecv`, `droppedUnreliable`, `droppedVoice`, `queuePerPeer`, `voiceQueuePerPeer`, and `transport`. `measured` means an actual Rust measurement, `partial` means one or both transport queue depths could not be sampled due to contention, `mapped` identifies the legacy `droppedUnreliable` mapping, `unsupported` identifies the three queue/voice placeholders, and `disabled` means a supported/mapped metric is omitted by `EnableStatistics=false`. An unsupported zero must not be interpreted as a measured empty queue or loss-free voice stream.
  - With `EnableStatistics=true`, the additive `transport` object exposes actual Rust transport metrics without requiring extended metrics. `peers` counts transport connections, including those awaiting application authentication. `reliablePending` counts in-flight reliable payloads/fragments awaiting ACKs; `reliableQueued` counts reliable payloads/fragments awaiting dispatch; `pendingDatagrams` counts reliable/ACK datagrams retained for socket retry. These are server-wide instantaneous totals, not per-peer capacities; sampling copies peer references before inspecting queues, never waits for queue locks, and is not atomic across queues. If any peer queue is contended, its entire aggregate (`reliableQueued` or `pendingDatagrams`) is `null` and `statisticsCapabilities.transport` is `partial`; other measurements remain available. Retained datagrams may overlap in-flight payloads, so do not sum the depths. `udpSendWouldBlock` counts refused nonblocking UDP send attempts (including retries/control traffic). `nonReliableDroppedDatagrams` counts only datagrams discarded on `WouldBlock` in nonblocking unreliable/sequenced sends; merged datagrams count once regardless of contained messages. It excludes reliable retries, control traffic, other send errors, and sends to disconnected peers. UDP/drop counters reset when transport statistics collection is re-enabled; depths reflect current connections. The entire `transport` block and legacy statistics are omitted, and their health callbacks are not sampled, when `EnableStatistics=false` (even if extended metrics are enabled).
  - `HealthIncludeExtendedMetrics=false` by default; enabling it collects and exposes the detailed `/status live` / `/status verbose` counters under `extended`. With it disabled, the app/avatar extended counters are not incremented.
  - `HealthIncludeBSRProfiling` controls the optional `bsr` block and enables BSR profiling collection. Rust has no managed GC, so the C#-parity `gc` object reports zeroed counters with `supported=false`.
- interactive console commands: `/players`, `/status`, `/shutdown`, `/help`, `/clear`, `/config`, core `/perm`
  - Tab completion is context-aware for commands, subcommands, config fields/values, permission users/groups/nodes, and permission file paths.
  - `/config set <field> <value>` applies supported settings live without writing disk; `/config save` persists the current in-memory config. Legacy `/config <field> [value]` syntax remains available.
  - Change `ServerUuid`, `NatPunchEnabled`, `EnableComputeOffload` and `ComputeDevice` before startup. The live editor rejects these settings to keep existing sessions and workers consistent. The `ServerUuid` environment variable overrides the XML value at startup.
  - Listener/bootstrap settings such as server/health bind addresses and `EnableConsole` are accepted into the in-memory config but are reported as requiring restart to fully take effect.
- signed Ed25519 `did:key` challenge verification before UUID admission gates; rejoin-only mode requires `UseAuthIdentity=true`
- moderation/admin permission parity with the pinned BasisVR reference: persistent bans and independent voice/text mutes, protected targets, announce/shout, rename, restriction modes, locomotion policy, GIF lock, permission queries and live metadata refresh
- BasisVR XML/text file compatibility, case-insensitive permission resolution, seeded default upgrades, and default-library mutation/broadcast; `HasFileSupport=false` keeps these stores in memory
- [Moderation and permission parity report](../docs/basisvr-moderation-permission-comparison.md)
- read-only source drift checker

Remaining work is the deeper subsystem parity: full LiteNetLib fragmentation/merge behavior, resource
preload semantics, PIP/camera/content-share state, full voice optimization, and
high-scale avatar reduction tuning.
