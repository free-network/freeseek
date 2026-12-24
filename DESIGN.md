# freeseek design

Soulseek-style file sharing: search the network, browse a user's shares folder by folder,
download files or whole folders (queued, resumable), chat in rooms. Rust; Slint UI on Linux,
macOS, Windows and Android. Freenet finds people; libp2p-rtc moves the data.

## Pieces

| Concern | Where | Code |
|---|---|---|
| Who is online: nick, PeerId, libp2p-rtc hint, share totals | Freenet contract, one per week | `crates/types/src/directory.rs`, `crates/core/src/freenet.rs` |
| Chat rooms | Freenet contract, one per room and day | `crates/types/src/room.rs` |
| File index | local SQLite + FTS5, never published | `crates/core/src/index.rs` |
| Content ids | IPFS UnixFS ids with BLAKE3, hashed in the background | `crates/core/src/dag.rs`, `hash.rs` |
| Search | signed query flooded on a libp2p-rtc app topic, results on a channel back | `crates/core/src/peer.rs` |
| Browse, transfers | libp2p-rtc message channels | `crates/core/src/peer.rs`, `transfer.rs` |
| Links | `freeseek:<cid>?name=…&size=…[&type=folder]` | `crates/core/src/link.rs` |
| Swarms | blocks of a file from everyone who has it, checked by content id, and passed on | `crates/core/src/swarm.rs` |
| The node | rtc-node from libp2p-rtc's nightly release, driven over its v3 WebSocket API | `crates/core/src/rtc/` |
| View logic | rows ready to show, filters and every action, as `Command`s in and `Update`s out (`freeseek_types::ui`, serde); settings and shares stored by a `Host` (the app: settings.json and the index) | `crates/core/src/view.rs` |
| UI | Slint, drawing what the view logic says (`crates/app/src/glue.rs`: callbacks → commands, updates → properties); tokio runtime beside the UI thread. Sidebar + pages of typed rows (`ui/app.slint`), own widgets (`ui/widgets.slint`), SVG icons and Space Grotesk (OFL) bundled. Logo: the mesh lens, a magnifier holding three linked peers (`ui/icons/logo.svg`, window icon `app.svg`, Android `ic_launcher`/`ic_mark`). Theme (`ui/theme.slint`): blue/white/grey, dark or light from the style's palette, which follows the system (live) unless Settings forces one (`theme` in settings.json). Below 820 px wide the sidebar shows icons only and rows drop columns | `crates/app/` |

```
crates/types     shared types: signed items, contract params, wire messages (wasm-safe)
crates/contract  the Freenet contract (wasm; built artifact in crates/core/contract/)
crates/core      index, rtc-node supervisor + client, peer protocols, transfers, Freenet client,
                 the running service (service.rs), view logic (view.rs), the daemon (daemon.rs)
crates/app       Slint app (desktop binary; cdylib with android_main for Android)
crates/daemon    freeseekd: headless, no GUI libraries (freeseek_core::daemon)
android/         APK: NativeActivity for the Rust UI + NodeService running rtc-node
```

## rtc-node

freeseek doesn't link libp2p-rtc. Desktops download `rtc-node-<os>-<arch>` from the
[nightly release](https://github.com/free-network/libp2p-rtc/releases/tag/nightly), check it against
`SHA256SUMS`, and run it as a child with `--auto-update false` (on Windows rtc-node's self-update
restarts as a new process, which a supervisor can't follow): freeseek checks hourly and swaps the
binary while no transfer runs. Intel Macs and Windows on ARM have no nightly build: unsupported.
`FREESEEK_RTC_NODE` runs a given binary instead (tests, local libp2p-rtc builds).

Android can't exec a downloaded file but can load one as a library: `NodeService` (adapted from
libp2p-rtc's Android app) downloads `rtc-node-android-<abi>.so.gz`, checks it, and loads it in its own
`:node` process, with the same hourly update, trial and rollback. It listens on `127.0.0.1:7711`
(libp2p-rtc's own app uses 7700).

Sessions use protocol v3 with the `fs` challenge: freeseek proves it can read the node's
`auth-cookie` (HMAC over both nonces; the cookie never crosses the socket, nothing secret goes on a
command line). Scopes: `protocols`, `topics` and `sign` under `/freeseek/`, and `status`. A node
restart ends the session; freeseek reconnects and starts its protocols again.

libp2p-rtc gained three things for freeseek (all in the nightly):
- **App topics** (`topic_subscribe`, `topic_publish`, `topic` events): gossipsub under the node's
  own namespace.
- **Topic relaying**: peers behind NAT ask their relays to carry their topics; relays find each
  other as DHT providers of a topic and connect, and charge the publisher (size × fan-out) in the
  circuit ledger when they don't use the topic themselves.
- **App signatures** (`sign`, `verify`): the node's key signs app data behind a fixed prefix and an
  app domain, so peers can tie data to a PeerId and no app can forge the node's own records.

## Share index

Shares are folders under a name peers see (no absolute paths leave the machine), each `public` or
`buddies` (a local list of PeerIds). A scan walks a share recursively in parallel (jwalk, symlinks
not followed, non-UTF-8 names skipped) into SQLite in one transaction on its own connection, so
browsing goes on during it (WAL). Rescans touch only changed files (size, mtime) and drop what's
gone. Tables: `roots`, `dirs` (tree, with each folder's virtual path), `files`, and `files_fts`
(FTS5 over "folder path/name", diacritics folded). Schema changes go through
`rusqlite_migration`.

Peers browse a folder a page (500 entries) at a time and walk a folder's subtree for whole-folder
downloads. A download names a file by id; the uploader resolves it from its own index, checks the
file is still a regular file inside its share (not swapped for a symlink) and unchanged, and only
then sends it. Downloaded paths a peer names are checked component by component
(`wire::safe_components`: no `..`, roots, drives, separators, reserved Windows names).

## Content ids

Every shared file gets an IPFS UnixFS CID in one fixed profile (`dag.rs`): raw 1 MiB leaves under a
balanced dag-pb tree of up to 1024 links per node, every block hashed with BLAKE3, so the same bytes
have the same id everywhere. It's what `ipfs add --cid-version=1 --raw-leaves --hash=blake3
--chunker=size-1048576 --max-file-links=1024` prints; tests compare with ids Kubo made. Only the
format is IPFS's: freeseek doesn't talk to IPFS nodes. Folders are plain UnixFS directory nodes
(no HAMT sharding: past Kubo's 256 KiB threshold ids differ from its, past 4 MiB we refuse).
Changing the profile changes every id.

Hashing reads every byte, so it isn't part of the scan: after each scan a background pass
(`hash.rs`) hashes what has no id yet, idle half the time, and stores ids in batches. Until then a
file downloads from one peer. The index keeps the id (`files.cid`) and, for files of more than one
block, the leaf hashes (`dags`, 32 MB per TB); inner nodes follow from those. A file whose size or
mtime changed loses its id at the next scan and isn't served by content before that.

Ids travel behind browse and result messages (`wire::encode_listing`): postcard ignores trailing
bytes, so older peers read those messages as before.

Measured (`crates/core/tests/index_scale.rs`): 100 000 files scan in ~6 s, a million in ~60 s on
a loaded machine; browsing stays in milliseconds, search in tens to hundreds of milliseconds.

## Peer protocols (postcard over message channels)

| Protocol | |
|---|---|
| `/freeseek/browse/1` | `List{dir, offset}` → `DirPage`; `Walk{dir, offset}` → files under it |
| topic `/freeseek/search/1` | `SignedQuery{query, sig}`: text, searcher's PeerId and hint, time |
| `/freeseek/results/1` | the answering peer opens it to the searcher: `Results` batches |
| `/freeseek/transfer/1` | `Get{file, offset}` → `Queued{position}`… `Start{size}`, chunks, close: a file without a content id (yet), from one peer |
| `/freeseek/blocks/1` | `Have{cid}` → size, buddies-only or not, which blocks; `Leaves{from}` → leaf hashes; `Turn` → `Queued{position}`… `Ready`, then `Want{blocks}` (up to 16) → the blocks; `Nodes{cids}` → nodes of linked folders |
| topic `/freeseek/who-has/1` | `SignedWho{who, sig}`: up to 500 content ids, asker's PeerId and hint, time |
| `/freeseek/providers/1` | a peer that has some of them opens it to the asker: which |

Answering peers check a query's signature (searcher's node, domain `/freeseek/search/1`, or
`/freeseek/who-has/1`), age (5 min) and per-peer rate (20/min on each topic) before searching, so nobody can make peers send results (and
open connections) to someone who didn't ask. Uploads take one of N slots in arrival order; the
rest hear their place in the queue. Downloads write `<name>.part` and resume from its length; one
that breaks off on the network tries again (after 2, 5 and 15 s), one the uploader refuses doesn't.
A channel dropped without closing it is reset, so a cancelled download gives its slot back.

## Swarms

A download whose content id is known (`swarm.rs`) takes blocks from up to 8 peers at once: those
whose listings named the file, then whoever answers "who has". It needs one of them to send the leaf
hashes; rebuilding the tree from those and the size must give the content id, and from then on each
block is checked as it arrives. A peer that sends a wrong block is dropped and the block asked of
another. Blocks go to `<name>.parts` in any order; there's no block map on disk: a resumed download
hashes what the file holds (a `.part` from before the file had an id is taken over).

- **Turns.** An uploader's slot serves one turn of up to 16 blocks, then the peer queues again, so
  nobody holds a slot for a whole large file. The downloader says which blocks only when its turn
  comes; a block asked of one peer more than 10 s ago may be asked of another.
- **Who has.** Asked once a source said the file is for everyone, or none could be reached; again
  every minute while the download runs. Queries go out at most every 5 s with many ids each (a
  folder is one or a few). They are signed and flooded: online peers can see which hashes we want.
- **Passing on.** On by default (`reprovide`). A running download serves the blocks it has; a
  finished one is kept in the index (`provided`) and served while it's there unchanged. Passed-on
  files answer to their exact content id only: they aren't in search, browsing or our totals. What
  came without an id is hashed when done and passed on then.
- **Buddies.** Files found only in shares for buddies are served to buddies marked restricted:
  a client that gets one never asks the network for it nor passes it on. Honest clients only; a
  modified one can leak it. An uploader too old to say counts as restricted.
- **Finding each other.** A peer that asks us for a file we're downloading becomes a source for us
  too. One that asks before we know the file's leaf hashes waits up to 10 s for us to learn them.
- An uploader checks each block as it reads it: a file that rotted loses its id and is hashed again.

## Links

A link names content, no peer: opening one (pasted into the search field) asks who has it. A file's
link is its id. A folder's leads to its UnixFS node; making the link walks the folder (every file
must be hashed), builds the nodes and keeps them in the index (`nodes`), where whoever made or opened
the link serves them (openers only with `reprovide` on). It's the folder as it was then. Files
under it download as swarms of their own; names are checked like any a peer sends, and depth (64)
and entries (200 000) are limited.

Nodes of our own shares go with the share: a buddies-only share's links open for buddies only, who
don't pass the nodes on. Folders in others' buddies-only shares can't be linked. Search and Browse
rows have a link button, and Shares opens our own shares in Browse (`Browser` over our index) to
link from there. Search shows the same content from several people as one row; downloading it starts
with all of them.

## Freenet

One wasm contract; its parameters say which instance: `Directory{network, week}` or
`Room{network, name, day}`. State is a list of signed items, merged newest-wins per id under a cap
(10 000 entries, 500 messages): commutative and idempotent. "Newer" is strictly later `seen`, in seconds, so
the client never signs its entry at or before its last one (two changes in a second keep both). Entries and messages are signed by the
author's rtc-node (app signatures), so they're bound to its PeerId and can't be forged; the
contract checks every signature. Weekly and daily contracts bound how long stale or flooded items
last, since a contract has no clock.

The client keeps one connection per app and reconnects; it fetches what it watches, creates the
contract if nobody has (local nodes report that as an error), subscribes explicitly, and fetches
again every 30 s because notifications don't always arrive. Updates wait until the node holds the
contract. Our entry is re-signed when our nick, hint or totals change, and every 15 min.

The contract's key is the hash of its wasm, committed as `crates/core/contract/freeseek_contract.wasm`:
rebuilding it (`scripts/build-contract.sh`) moves every client to new contracts.

On Android, Freenet comes from the [Freenet Android app](https://github.com/blue-terminal/freenet-android)'s
node on `127.0.0.1:7509` (the default URL), as on desktops with a local node.

## Daemon

`freeseekd [--config <file>]` and `freeseek --daemon [--config <file>]` run
`freeseek_core::daemon`: the same `Service` as the window (`freeseek_core::service`: index,
rtc-node, peer protocols, Freenet directory) without one, sharing what a TOML file names
(`crates/daemon/freeseekd.example.toml`; default `<config dir>/freeseekd.toml`). The file is the
truth: on start and on SIGHUP the index's shares become exactly its `[[share]]`s (a moved path is
indexed anew), nick and buddies follow it, nothing is written back; slots, freenet_url,
data_dir and reports need a restart. A config that doesn't load on reload changes nothing.
Shares are rescanned every `rescan_minutes` (60). With a `web_password` it also serves the window to browsers
on `web_listen` (`127.0.0.1:7720`; plain HTTP, so anything else belongs behind a TLS proxy):
`freeseek_core::web` serves the wasm build of the window from the binary (`rust-embed`, from
`crates/app/web/dist`) and a WebSocket at `/ws`. The first message must be the password
(compared as SHA-256 digests in constant time; a wrong one costs a second and closes); then the
view logic's latest updates, live ones and commands go over it as JSON (`ToWindow`/`ToDaemon`).
Every browser drives the same view (one search, one browse at a time). Downloads go to
`download_dir`. Shares and Settings edit the TOML with `toml_edit` (comments and layout kept), check
the result before it replaces the file, and apply it as a reload does. A binary built without
the bundle logs an error and its page says how to build it; sharing and the socket still work.

The browser build is the same window (`crates/app`, `ui/app.slint`, `glue.rs`) compiled to wasm
(`crates/app/src/web.rs`, `scripts/web.sh`: cargo for wasm32, then `wasm-bindgen` at the version
the crate pins, into the gitignored `crates/app/web/dist` with `index.html`). It asks for the
password first (a login screen in `app.slint`, shown while `locked`), talks to `/ws` on its own
host (`wss` under https), fills the browser window and follows its size, and reconnects with the
same password when the connection drops. The theme stays the browser's own. Build the bundle
before `cargo build --release -p freeseekd`: the release build embeds what's there then. Data defaults to `<data dir>/daemon`, apart from
the window's, since the file would otherwise overrule the window's shares. It only shares
(searches, browses, uploads) and logs what happens; Windows has no SIGHUP (restart to reload).

## Releases

CI (`.github/workflows/ci.yml`) builds and tests on Linux, macOS and Windows, then the web UI
(`scripts/web.sh`) and release builds of `freeseek` and `freeseekd` (which embeds it) per OS. Each push to `trunk` that passes everything moves the
`nightly` tag and replaces the [nightly release](https://github.com/free-network/freeseek/releases/tag/nightly)'s
files: `freeseek[d]-{linux-x86_64,macos-aarch64,windows-x86_64[.exe]}`, the debug APK
(`freeseek-android-debug.apk`; a release APK needs a signing key) and `SHA256SUMS`.

## Limits (deliberate, for now)

- The directory can be flooded with Sybil entries for a week; proof-of-work per entry or
  sharding by PeerId prefix when that happens.
- Uploads are first come, first served: no credit for those who share, no per-peer limit.
- Swarms pick blocks at random, not rarest first.
- The 30 s refetch moves whole states: fine for thousands of directory entries, not for the 10 000
  cap on a slow link. Sync by summary and delta (the contract has both) when that matters.
- Upload slots and the Freenet URL apply on restart.
- Android: sharing folders outside the app needs "All files access" granted in Settings by hand.
- A node freeseek didn't start (the `ui` challenge) is supported by the client, not yet by the UI.

## Testing

`cargo test --workspace` runs unit tests, the index at 100 000 files, the rtc-node client against
real nodes, and the core end-to-end test: two peers with their own rtc-nodes and indexes search,
browse, download a file (resuming) and folders recursively through one upload slot, and see
buddies-only shares once allowed (`crates/core/tests/e2e.rs`).

- `tests/swarm.rs`: a file from two peers at once; then, with both gone, from one who only
  downloaded it; two downloads swapping halves while the only full copy is stuck; a rotten copy left
  out; buddies-only files not passed on; folder links made, opened and refused.
- `tests/daemon.rs`: a daemon shares from its TOML to a second peer (public only), then a reload
  swaps shares, makes the peer a buddy and renames it; a broken config changes nothing.
  Its web UI turns a wrong password away, then sends the view, saves settings and adds and
  removes shares into the file with its comments kept, and refuses a share it couldn't hold.

With the `freenet` binary (CI's `freenet` job installs Freenet's release):
- `cargo test -p freeseek-core --test freenet -- --ignored`: directory and rooms through a private
  `freenet local` node.
- `cargo test -p freeseek --test ui -- --ignored`: **the window end to end**. The real app
  (`freeseek::start`: services, rtc-node, Freenet client) runs on Slint's headless testing backend
  against a second peer built from freeseek-core and a private Freenet node. A script thread drives
  it like a user: it types into fields (by element id) and clicks tabs and buttons (by
  accessible role and label) through `i-slint-backend-testing`, and reads the pages' row models. It
  covers Users (the peer from the directory), Browse (shares, folders, paging 1 200 files with
  More, Up, the path crumbs), Search (and its type filter), downloading a file and a whole folder (bytes checked on disk), Transfers
  (done, Clear finished), a folder link copied, pasted and downloaded, Shares (public and buddies-only, typed in), a link to our own folder that the peer opens, an upload to the peer,
  making it a buddy (it then sees the buddies-only share; saved to settings.json), Rooms both ways,
  a nick change reaching the peer's directory, and the Dark theme chosen in the combobox and saved.

  Debug builds compile the UI with Slint's debug info (`build.rs`), which the element search
  needs. Every row action is a button of its own, labelled with what it acts on ("Download
  05 Song 205.flac", "Browse bob"), which is how the test (and screen readers) pick it. Filters
  are applied in Rust, which maps a shown row back to its item. `NodeSource::Spawn` takes extra rtc-node
  flags, which the test uses to keep the nodes on loopback.

Screenshots: `scripts/screenshots.sh [out] [width]` renders every page, dark and light, with the
demo data in `crates/app/examples/screens.rs` (Linux, `xvfb-run`, software renderer). How to check
a UI change with them: `.agents/skills/screenshot-verify/SKILL.md`.
