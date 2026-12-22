//! The directory and rooms through a real Freenet node in local mode, on its own port and
//! directories: two peers publish themselves, see each other, and chat. Needs the `freenet`
//! binary (`FREENET_BIN`, default on PATH): `cargo test --test freenet -- --ignored`.

mod common;

use std::time::Duration;

use common::node;
use freeseek_core::freenet::{run_directory, Freenet, Me, Rooms};
use tokio::sync::watch;
use tokio::time::timeout;

const SLOW: Duration = Duration::from_secs(90);

struct FreenetNode(std::process::Child);

impl Drop for FreenetNode {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn freenet_local(dir: &std::path::Path) -> (FreenetNode, String) {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let bin = std::env::var("FREENET_BIN").unwrap_or_else(|_| "freenet".into());
    for sub in ["config", "data", "log"] {
        std::fs::create_dir_all(dir.join(sub)).unwrap(); // freenet won't create them
    }
    let child = std::process::Command::new(bin)
        .arg("local")
        .args(["--ws-api-address", "127.0.0.1", "--ws-api-port", &port.to_string()])
        .arg("--config-dir")
        .arg(dir.join("config"))
        .arg("--data-dir")
        .arg(dir.join("data"))
        .arg("--log-dir")
        .arg(dir.join("log"))
        .stdout(std::fs::File::create(dir.join("freenet.log")).unwrap())
        .stderr(std::fs::File::create(dir.join("freenet.err")).unwrap())
        .spawn()
        .expect("running freenet (set FREENET_BIN)");
    (FreenetNode(child), format!("ws://127.0.0.1:{port}/v1/contract/command?encodingProtocol=native"))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the freenet binary"]
async fn peers_find_each_other_in_the_directory_and_chat() {
    let dir = tempfile::tempdir().unwrap();
    eprintln!("test dir: {}", dir.path().display());
    let (_freenet, url) = freenet_local(dir.path());
    let (_sa, a) = node(&dir.path().join("a")).await;
    let (_sb, b) = node(&dir.path().join("b")).await;
    // Each peer has its own connection to the node, as each app does.
    let (freenet_a, freenet_b) = (Freenet::start(url.clone()), Freenet::start(url));
    for f in [&freenet_a, &freenet_b] {
        timeout(SLOW, f.connected().wait_for(|c| *c)).await.expect("never reached the Freenet node").unwrap();
    }

    let (users_a, mut seen_by_a) = watch::channel(Vec::new());
    let (users_b, _) = watch::channel(Vec::new());
    let (_me_a, me_a) = watch::channel(Me { nick: "alice".into(), files: 3, bytes: 300 });
    let (me_b_tx, me_b) = watch::channel(Me { nick: "bob".into(), files: 1, bytes: 10 });
    let (fa, fb) = (freenet_a.clone(), freenet_b.clone());
    let (ra, rb) = (a.clone(), b.clone());
    let dir_a = tokio::spawn(async move { run_directory(fa, ra, me_a, users_a).await.expect("A's directory") });
    let dir_b = tokio::spawn(async move { run_directory(fb, rb, me_b, users_b).await.expect("B's directory") });

    let wait_for = |nicks: &'static [&'static str]| {
        let mut rx = seen_by_a.clone();
        async move {
            let found = timeout(SLOW, rx.wait_for(|users| nicks.iter().all(|n| users.iter().any(|u| u.profile.nick == *n)))).await.map(|r| r.expect("A's directory ended").clone());
            found.unwrap_or_else(|_| {
                let shown: Vec<String> = rx.borrow().iter().map(|u| u.profile.nick.clone()).collect();
                panic!("A's directory never showed {nicks:?}, only {shown:?}")
            })
        }
    };
    let users = wait_for(&["alice", "bob"]).await;
    let bob = users.iter().find(|u| u.profile.nick == "bob").unwrap();
    assert_eq!(freeseek_core::rtc::client::key_of_peer(&b.peer_id()), Some(bob.key), "bound to B's node");
    assert!(bob.profile.hint.starts_with("rtc1."));

    // Changing our profile republishes at once.
    me_b_tx.send_replace(Me { nick: "robert".into(), files: 2, bytes: 20 });
    wait_for(&["robert"]).await;
    seen_by_a.borrow_and_update();

    let rooms_a = Rooms::new(freenet_a, a.clone());
    let rooms_b = Rooms::new(freenet_b, b.clone());
    let mut lobby = rooms_a.join("lobby");
    let _b_lobby = rooms_b.join("lobby");
    tokio::time::sleep(Duration::from_secs(2)).await;
    rooms_b.say("lobby", "robert", "hello from B").await.unwrap();
    // Both created the room at once; a missed notification is made up by the 30 s refetch, on
    // either side.
    let messages = timeout(2 * SLOW, lobby.wait_for(|m| m.iter().any(|m| m.said.text == "hello from B"))).await.expect("A never saw B's message").unwrap().clone();
    assert_eq!(messages.last().unwrap().said.nick, "robert");
    dir_a.abort();
    dir_b.abort();
}
