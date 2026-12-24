# freeseek

Share folders and find files peer to peer, Soulseek-style: search everyone, browse a user's shares
folder by folder, download files or whole folders from everyone who has them, link to them, chat in rooms. No server: [Freenet](https://freenet.org)
holds the user directory and chat rooms, and [libp2p-rtc](https://github.com/free-network/libp2p-rtc)
connects peers directly (hole-punched, or through metered relays) for searching, browsing and
transfers. Runs on Linux, macOS (Apple silicon), Windows and Android.

freeseek downloads rtc-node from libp2p-rtc's nightly release on first start and keeps it up to
date. For the directory and rooms it needs a Freenet node: a local one on `127.0.0.1:7509`
(`freenet` on desktops, the [Freenet Android app](https://github.com/blue-terminal/freenet-android)
on phones), or another one set in Settings.

```sh
cargo run --release -p freeseek     # the app
cargo run --release -p freeseekd -- --config my.toml   # headless: shares what my.toml names
cargo test --workspace              # tests (fetch rtc-node from the nightly release)
cargo test -p freeseek --test ui -- --ignored   # the window end to end (needs `freenet`)
nix develop                         # NixOS: Slint's libraries and the toolchain
nix develop .#android -c ./android/build.sh   # the APK
```

Builds of the latest commit: the [nightly release](https://github.com/free-network/freeseek/releases/tag/nightly).

On a server, `freeseekd` (or `freeseek --daemon`) shares the folders a TOML file lists
([example](crates/daemon/freeseekd.example.toml)); SIGHUP reloads it. With a `web_password` it serves
the whole app to a browser on `127.0.0.1:7720` (`scripts/web.sh` builds that part before a release
build of `freeseekd`).

How it works, and what it doesn't do yet: [DESIGN.md](DESIGN.md), kept current with the code
(see [AGENTS.md](AGENTS.md)).
