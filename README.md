# freeseek

Share folders and find files peer to peer, Soulseek-style: search everyone, browse a user's shares
folder by folder, download files or whole folders, chat in rooms. No server: [Freenet](https://freenet.org)
holds the user directory and chat rooms, and [libp2p-rtc](https://github.com/free-network/libp2p-rtc)
connects peers directly (hole-punched, or through metered relays) for searching, browsing and
transfers. Runs on Linux, macOS (Apple silicon), Windows and Android.

freeseek downloads rtc-node from libp2p-rtc's nightly release on first start and keeps it up to
date. For the directory and rooms it needs a Freenet node: a local one on `127.0.0.1:7509`
(`freenet` on desktops, the [Freenet Android app](https://github.com/blue-terminal/freenet-android)
on phones), or another one set in Settings.

```sh
cargo run --release -p freeseek     # the app
cargo test --workspace              # tests (fetch rtc-node from the nightly release)
nix develop                         # NixOS: Slint's libraries and the toolchain
nix develop .#android -c ./android/build.sh   # the APK
```

How it works, and what it doesn't do yet: [DESIGN.md](DESIGN.md).
