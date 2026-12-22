# freeseek — plan

Soulseek-style file sharing: search the network, browse a user's shares, queue and download
files or whole folders, chat. Rust + Slint. Freenet finds people; libp2p-rtc moves the data.
Targets: Linux, macOS, Windows, Android.

## Split of responsibilities

| Concern | Where | Why |
|---|---|---|
| Who is on the network (nick, PeerId, libp2p-rtc hint, share stats) | Freenet **directory contract** | small, signed, mergeable; replaces the Soulseek server's user list |
| Chat rooms | Freenet **room contract** (one per room name) | public, append-only, capped |
| File index | **local only**, SQLite + FTS5 | 1M+ files never leave the machine unless asked |
| Browse / search / transfer / private messages | libp2p-rtc **channels**, direct (hole-punched) or relayed | |

A file list is never published to Freenet. Its 50 MiB state limit and replication cost rule that out,
and it would leak every share.

## Workspace

```
freeseek/
  Cargo.toml                 workspace (no libp2p-rtc crate dependency: the node is a sidecar, §0)
  crates/types/              no_std-friendly shared types: DirectoryEntry, RoomMessage, wire msgs (serde + postcard)
  crates/contract-directory/ wasm contract (freenet-stdlib "contract"), parameters = network name
  crates/contract-room/      wasm contract, parameters = room name
  crates/core/               index, scanner, peer protocols, transfer queue, freenet client (freenet-stdlib WebApi),
                             rtc-node supervisor + WebSocket client (§0)
  crates/app/                Slint UI binary (main thread) + tokio runtime (background thread)
  android/                   Gradle wrapper: Slint's android-activity app + a Kotlin `:node` service (§0)
  tests/                     end-to-end tests
```

## 0. The rtc-node sidecar (downloaded at runtime)

freeseek never links libp2p-rtc. It runs `rtc-node` from the
[nightly release](https://github.com/free-network/libp2p-rtc/releases/tag/nightly) and drives it
over its WebSocket API, **protocol v3** (PROTOCOL.md, *Version 3*): `ws://127.0.0.1:<port>/v3`, subprotocol `libp2p-rtc.v3`.

- `hello`: `version: 3`, `app: "freeseek"`, `regular: {tor: false}`, `onionOnly: false`,
  `scopes: {protocols: ["/freeseek/"], status: true}` (+ `topics: ["/freeseek/"]` once pub/sub lands, see 3a).
- Auth: the **`fs` challenge**. freeseek sends `auth.fsNonce`, checks the node's `proof` with HMAC-SHA256 over
  `<state-dir>/auth-cookie` (`hmac` + `sha2`), then answers with its own proof. The cookie never crosses the socket,
  and no secret goes on the command line, where the process list would show it. This works the same for the node
  freeseek spawns (it knows the state dir) and on Android (same uid, app data dir).
- A user who points freeseek at a node it didn't spawn (settings: node URL) gets the **`ui` challenge**: freeseek
  opens the approve URL in the browser, waits for the `auth` event, and stores the returned grant token for later sessions.
- If the reply carries `rejected`, or a request fails with `forbidden` or `unauthorized`, the UI shows it.

**Desktop (Linux x86_64/aarch64, macOS aarch64, Windows x86_64):**
1. Pick the asset from `std::env::consts::{OS, ARCH}`: `rtc-node-{linux,macos,windows}-<arch>[.exe]`.
   If the platform has no asset (Intel Mac, Windows ARM), show an error naming the platform instead of guessing.
2. Download with `reqwest` (rustls) into `<data_dir>/rtc-node/`, check it against `SHA256SUMS` (`sha2`),
   set the executable bit on unix, and rename it into place atomically.
3. Spawn it with `--state-dir <data_dir>/rtc-node/state --ws-listen 127.0.0.1:<free port>` (no `--token`; auth is v3 `fs`),
   `--report`/`--crash-reports` off by default (a settings toggle), log to a file.
4. The supervisor holds the child, reconnects the WS when it drops, and respawns if the process exits.
   rtc-node updates itself hourly (it `exec`s the new binary in place and keeps its own trial and rollback),
   so freeseek only has to survive reconnects. Channels resume across reconnects on the libp2p side, and
   freeseek re-registers its protocols on every new session.
5. On quit, a graceful stop: close the WS and terminate the child, with a kill after a timeout.

**Android (aarch64, x86_64):** an app may not exec a file it downloaded, but it may load one as a library
(DESIGN.md, "The Android app"). Two ways, see the open questions:
- **A. Own node.** freeseek's APK carries a tiny Kotlin foreground service in a `:node` process that downloads
  `rtc-node-android-<abi>.so.gz`, checks SHA256SUMS, makes it read-only and `System.load`s it, as `android/` in
  libp2p-rtc does: same `RTC_NODE_ARGS` / `RTC_NODE_LOG`, the DNS `dns-server` file, an hourly update check, and a restart when idle.
  The Rust UI process (Slint `android-activity` backend) connects to it over loopback WS.
- **B. Shared node.** Use the libp2p-rtc Android app (it already downloads the nightly) through its `CONTROL_NODE`
  permission and a `/v3` `ui` grant. If it is missing, prompt to install it. Less code, one more app to install.

Updates: the node and freeseek ship separately, so freeseek checks that `hello` returns the protocol version it needs.

## 1. Share index (the "large number of files" part)

- Config: a list of share roots, each exposed under a virtual name (`Music/`), so absolute paths are never sent.
- Scanner: `jwalk` (parallel walk) over each root **recursively**, writing in batched transactions
  (10k rows each) into SQLite (`rusqlite`, bundled, WAL):
  - `dirs(id, parent_id, root_id, name)`: tree, so browsing is `WHERE parent_id = ?`
  - `files(id, dir_id, name, size, mtime)`
  - `files_fts` (FTS5, external content over the path tokens) for search
- Incremental rescans compare `(size, mtime)` and skip unchanged files. Watching uses the `notify`
  crate (debounced), which works on Linux, macOS and Windows. Each root can be set to
  "rescan on start" instead, because recursive inotify watches run out on very large trees.
- Symlinks: not followed by default. A path that resolves outside its root is dropped.
- Stats (file count, total bytes) go into the directory entry.

Target: scan 1M files in under a minute on SSD, browse any folder in under 50 ms, search in under 100 ms.
A benchmark test generates the tree and checks these.

## 2. Peer protocols (libp2p-rtc message channels, postcard frames)

| Protocol | Request → response |
|---|---|
| `/freeseek/browse/1` | `Roots` → `[Dir]`; `ListDir{dir, cursor, limit}` → `DirPage{dirs, files, next}`. Paginated and lazy: a 1M-file share loads one folder at a time. `Walk{dir}` streams every file under a folder, for recursive folder downloads. |
| `/freeseek/search/1` | `Query{id, text, limit}` → result batches (FTS5 `MATCH`, capped at 500, responder rate-limits each peer) |
| `/freeseek/xfer/1` | `Get{file_id, offset}` → `Queued{pos}` … `Header{size}` + 256 KiB chunks. Resume from the length of `.part`. Upload slots are capped, and the rest queue like in Soulseek. |
| `/freeseek/pm/1` | private chat messages |

Trust boundary: the uploader resolves `file_id → path` from its own database only. A peer never
sends a path. Before sending, the uploader re-checks the file's `(size, mtime)`, and if it changed,
sends `Error::Changed`.
ponytail: no content hashing. Files are identified by name and size as in Soulseek; add BLAKE3 when cross-peer dedup or multi-source downloads are wanted.

## 3. Search distribution (decided: A)

libp2p-rtc has no app-level pub/sub, neither in the library nor in rtc-node's WS protocol. Options:

- **A. Add topic pub/sub to libp2p-rtc**: `Node::subscribe/publish` plus `topic_subscribe` / `topic_publish` ops and a
  `topic` event in PROTOCOL.md, released through nightly before freeseek can rely on it (freeseek checks for it in `hello`'s limits/version). The query floods on `/freeseek/search/1` (a few hundred bytes, signed by the
  requester). Peers with hits open a channel back and send results. This is Soulseek's distributed
  search and scales with the mesh. *Recommended.*
- **B. Fan out over the directory.** The searcher opens search channels to the N most recently seen peers
  (concurrency capped). No change to libp2p-rtc, but each search costs O(peers) connections, so
  this stops working past about 100–200 users.
- C. Keyword buckets in Freenet contracts: heavy writes, and it publishes the file lists. Rejected.

## 4. Freenet contracts

**Directory**, parameters = network name (`"freeseek"`):
- State: `BTreeMap<PeerId, SignedEntry>`, where an entry is `{nick, ed25519 pubkey, hint, files, bytes, seen: u64, sig}`.
- `validate_state`/`update_state`: verify the ed25519 signature (`ed25519-dalek`, builds for wasm) and check that the PeerId is derived from that key.
  On merge, the higher `seen` wins per peer. The contract has no clock, so it keeps the 10k entries with the highest `seen` (deterministic),
  and clients hide entries older than 24 h. A node re-publishes its entry every 15 min.
- `summarize`/`delta`: `{peer → seen}` summary, and the delta is the entries that are newer.
- ponytail: one shard caps the network at about 10k visible users. Shard by PeerId prefix (parameter = shard byte) past that.

**Room**, parameters = room name: signed messages, sorted by `(ts, author)`, keeps the last 500.

The app embeds both wasm files (`include_bytes!`) and PUTs the contract if a GET misses. The contract key
is deterministic from the wasm and parameters, so every client finds the same one.

Freenet node:
- **Desktop:** use a running node on `127.0.0.1:7509` if there is one. Otherwise download `freenet` from the
  freenet-core GitHub release for the platform and run it as a second sidecar, supervised like rtc-node
  (its SHA256SUMS.txt is also signed: check the signature too).
- **Android:** use the node of the [Freenet Android app](https://github.com/blue-terminal/freenet-android)
  (runs the official `freenet` aarch64 binary and serves other apps on `127.0.0.1:7509`), the same code path
  as "a running node" on desktop. If none answers, show a prompt linking its latest release.
  Fallback if relying on that app proves flaky: ship the official `freenet-aarch64-unknown-linux-musl` binary in
  the APK as `jniLibs/<abi>/libfreenet.so` and exec it from `nativeLibraryDir` (Android forbids exec of downloaded
  files, so this one would be bundled, not downloaded). Known limit: on the x86_64 emulator the node doesn't
  start (Android blocks `poll`), so Android E2E runs on a real arm64 device.
- No reachable Freenet: show it in the UI, and browsing/searching peers already known still works.

## 5. UI (Slint)

Tabs: **Search** (results table grouped by user, with download file / download folder) · **Browse** (lazy tree +
file table, opened from a search hit or the user list) · **Transfers** (downloads and uploads: queue position,
speed, progress, pause / resume / retry) · **Users** (from the directory) · **Rooms** · **Shares** (add/remove roots,
scan progress, stats) · **Settings** (nick, download directory, upload slots, Freenet URL).

- Large tables use `ListView` over a custom `slint::Model`, backed by pages fetched on demand, never a full `VecModel`.
- Threading: tokio runtime on its own thread. UI updates go through `slint::invoke_from_event_loop` with `Weak` handles.

## 6. Phases (each ends compiled, tested, committed)

1. Workspace skeleton, `types`, directory contract + unit tests (merge, signature, cap).
2. Scanner + SQLite index + FTS search, plus the 1M-file benchmark test.
3a. libp2p-rtc: `Node::subscribe/publish` + `topic_subscribe`/`topic_publish` ops + `topic` event + a v3 `scopes.topics` prefix scope, tests, PROTOCOL.md, nightly.
3. rtc-node sidecar: download + verify + spawn + supervise + WS client (desktop); browse + search protocols (option A or B).
4. Transfer protocol: queue, slots, resume, recursive folder download.
5. Freenet client: publish/subscribe to the directory, user list.
6. Slint UI over all of the above.
7. Rooms + private messages.
7b. Android: APK (cargo-ndk + Gradle), rtc-node service or shared-node path, Freenet via the Freenet Android app.
8. E2E test: two freeseek cores, each with an rtc-node sidecar (the downloaded nightly, cached in CI), on loopback, nested share tree with 100k files → search,
   browse paginated, download a folder recursively, compare bytes. Separate `--ignored` test against a
   local Freenet node for the directory round trip.

Cross-platform: `std::path` everywhere, `/`-joined virtual paths on the wire, `directories` crate for
config, data and download dirs. CI builds Linux, macOS, Windows and the Android APK.

## Decisions (2026-12-22)

1. **Search:** option A. Add topic pub/sub to the libp2p-rtc library and rtc-node's WS protocol, released via nightly.
   This lands in `~/libp2p-rtc` first (phase 3a), and freeseek needs a node that has it.
2. **Android rtc-node:** option A. freeseek's own APK has a Kotlin `:node` service that downloads and loads `rtc-node-android-<abi>.so.gz`.
3. **Share visibility:** per share root. Each root is `public` or `buddies`. Buddies are a local list of PeerIds (settings, Users tab).
   Browse/search/xfer filter by the requesting PeerId, which libp2p authenticates. Search results and directory stats
   count public roots only.
4. **Intel Mac / Windows ARM:** unsupported. freeseek shows an error naming the platform.
5. **Tor:** not decided; default direct/relayed. An onion-only toggle can come later.
