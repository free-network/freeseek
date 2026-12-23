//! freeseekd: shares from its TOML, and follows the file when told to reload.

mod common;

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, RwLock};

use freeseek_core::daemon::Daemon;
use freeseek_core::index::Index;
use freeseek_core::peer::{Peer, Settings};
use freeseek_core::service::NodeSource;
use freeseek_core::transfer::Transfers;
use tokio::time::timeout;

const LOOPBACK: [&str; 12] = ["--listen", "/ip4/127.0.0.1/tcp/0", "--dns", "false", "--auto-relay", "false", "--upnp", "false", "--mdns", "false", "--mesh-peers", "0"];

fn write(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

async fn shares_seen(bob: &Peer, daemon: &(String, String)) -> Vec<String> {
    let mut browser = bob.browse(&daemon.0, Some(&daemon.1)).await.unwrap();
    browser.list(0, 0).await.unwrap().unwrap().dirs.into_iter().map(|d| d.name).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_daemon_shares_what_its_config_says() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    write(&dir.join("music/a.flac"), "aaaa");
    write(&dir.join("books/b.epub"), "bb");
    write(&dir.join("secret/s.txt"), "s");
    let config = dir.join("freeseekd.toml");
    // Relative paths are from the config's folder; the freenet_url leads nowhere: the daemon
    // shares without the directory.
    write(&config, "nick = \"box\"\nfreenet_url = \"ws://127.0.0.1:9/v1/contract/command?encodingProtocol=native\"\ndata_dir = \"data\"\n\n[[share]]\nname = \"Music\"\npath = \"music\"\n\n[[share]]\nname = \"Secret\"\npath = \"secret\"\npublic = false\n");

    let daemon = Daemon::open(&config, &dir.join("unused")).unwrap();
    assert!(dir.join("data/index.db").exists(), "data_dir is used");
    tokio::spawn(daemon.clone().run(NodeSource::Spawn(LOOPBACK.map(String::from).to_vec())));
    let mut peer = daemon.service.peer.subscribe();
    let online = timeout(common::T, peer.wait_for(Option::is_some)).await.expect("the daemon never came online").unwrap().clone().unwrap();
    // No directory here: Bob gets the daemon's id and address hint directly.
    let mut hint = online.rtc.hint();
    let hint = timeout(common::T, hint.wait_for(|h| !h.is_empty())).await.expect("no hint").unwrap().clone();
    let daemon_id = (online.rtc.peer_id(), hint);
    timeout(common::T, async {
        while daemon.service.me.borrow().files < 1 {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the first scan never finished");

    // Bob sees the public share only, and can search it.
    let (_bob_node, rtc) = common::node(&dir.join("bob")).await;
    let bob_id = rtc.peer_id();
    let index = Arc::new(Index::open(&dir.join("bob.db")).unwrap());
    let settings = Arc::new(Settings { nick: RwLock::new("bob".into()), buddies: RwLock::new(HashSet::new()) });
    let bob = Peer::start(rtc, index, settings, Arc::new(Transfers::default()), 1).await.unwrap();
    assert_eq!(shares_seen(&bob, &daemon_id).await, ["Music"]);

    // The config changes: Music goes, Books comes, Bob becomes a buddy, a new nick. A reload
    // (what SIGHUP does) applies it all.
    write(&config, &format!("nick = \"box2\"\nfreenet_url = \"ws://127.0.0.1:9/v1/contract/command?encodingProtocol=native\"\ndata_dir = \"data\"\nbuddies = [\"{bob_id}\"]\n\n[[share]]\nname = \"Books\"\npath = \"books\"\n\n[[share]]\nname = \"Secret\"\npath = \"secret\"\npublic = false\n"));
    daemon.reload().await.unwrap();
    assert_eq!(shares_seen(&bob, &daemon_id).await, ["Books", "Secret"]);
    assert_eq!(daemon.service.me.borrow().nick, "box2");
    let books = daemon.service.index.roots().unwrap().into_iter().find(|r| r.name == "Books").unwrap();
    assert_eq!(daemon.service.index.totals(freeseek_core::index::Access::ALL).unwrap().0, 2, "Books was scanned at once: {books:?}");

    // A broken config changes nothing.
    write(&config, "nick = \"\"");
    assert!(daemon.reload().await.is_err());
    assert_eq!(shares_seen(&bob, &daemon_id).await, ["Books", "Secret"]);
}
