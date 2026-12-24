//! freeseek's window end to end: the real app (services, rtc-node, Freenet client) runs on Slint's
//! headless testing backend and is driven as a user would: typing into fields, clicking tabs and
//! buttons through the accessibility API, and reading the tables. Its peer is another freeseek
//! (built from freeseek-core) with its own rtc-node, and both use a private `freenet local` node.
//!
//! Needs the `freenet` binary (`FREENET_BIN`, default on PATH):
//! `cargo test -p freeseek --test ui -- --ignored`. `FREESEEK_RTC_NODE` runs a given rtc-node.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use freeseek::{AppWindow, NodeSource};
use freeseek_core::freenet::{run_directory, Freenet, Me, Rooms};
use freeseek_core::index::Index;
use freeseek_core::peer::{Peer, Settings};
use freeseek_core::rtc::client::Auth;
use freeseek_core::rtc::supervisor::{Options, Supervisor};
use freeseek_core::rtc::Rtc;
use freeseek_core::transfer::{State, Transfers};
use i_slint_backend_testing::{AccessibleRole, ElementHandle, ElementRoot};
use slint::{ComponentHandle, Model, ModelRc, Weak};
use tokio::sync::watch;

/// Freenet and topic gossip settle in seconds; missed Freenet notifications wait for the 30 s refetch.
const SLOW: Duration = Duration::from_secs(150);

const LOOPBACK: [&str; 12] = ["--listen", "/ip4/127.0.0.1/tcp/0", "--dns", "false", "--auto-relay", "false", "--upnp", "false", "--mdns", "false", "--mesh-peers", "0"];

fn write(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

fn files_under(root: &Path) -> Vec<(String, Vec<u8>)> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() { walk(&path, out) } else { out.push(path) }
        }
    }
    let mut paths = Vec::new();
    walk(root, &mut paths);
    let mut all: Vec<_> = paths.into_iter().map(|p| (p.strip_prefix(root).unwrap().to_string_lossy().replace('\\', "/"), std::fs::read(&p).unwrap())).collect();
    all.sort();
    all
}

struct Child(std::process::Child);

impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn freenet_local(dir: &Path) -> (Child, String) {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    for sub in ["config", "data", "log"] {
        std::fs::create_dir_all(dir.join(sub)).unwrap(); // freenet won't create them
    }
    let child = std::process::Command::new(std::env::var("FREENET_BIN").unwrap_or_else(|_| "freenet".into()))
        .arg("local")
        .args(["--ws-api-address", "127.0.0.1", "--ws-api-port", &port.to_string()])
        .arg("--config-dir")
        .arg(dir.join("config"))
        .arg("--data-dir")
        .arg(dir.join("data"))
        .arg("--log-dir")
        .arg(dir.join("log"))
        .stdout(std::fs::File::create(dir.join("freenet.out")).unwrap())
        .stderr(std::fs::File::create(dir.join("freenet.err")).unwrap())
        .spawn()
        .expect("running freenet (set FREENET_BIN)");
    (Child(child), format!("ws://127.0.0.1:{port}/v1/contract/command?encodingProtocol=native"))
}

/// The other user: freeseek without a window.
struct Bob {
    _supervisor: Supervisor,
    rtc: Rtc,
    peer: Arc<Peer>,
    users: watch::Receiver<Vec<freeseek_types::directory::Entry>>,
    rooms: Rooms,
    _me: watch::Sender<Me>,
}

async fn bob(dir: &Path, freenet_url: &str, music: &Path) -> Bob {
    let supervisor = Supervisor::start(Options {
        bin_dir: std::env::temp_dir().join("freeseek-test-bin"),
        state_dir: dir.join("node"),
        reports: false,
        idle: Arc::new(|| true),
        binary: std::env::var_os("FREESEEK_RTC_NODE").map(Into::into),
        extra_args: LOOPBACK.map(String::from).to_vec(),
    })
    .await
    .unwrap();
    let rtc = tokio::time::timeout(SLOW, async {
        loop {
            match Rtc::connect(&supervisor.url(), "bob", Auth::Cookie, |_| {}).await {
                Ok((rtc, _)) => return rtc,
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
    })
    .await
    .expect("bob's rtc-node never came up");
    let index = Arc::new(Index::open(&dir.join("index.db")).unwrap());
    let root = index.add_root("Music", music, true).unwrap();
    index.scan(root.id, |_| {}).unwrap();
    freeseek_core::hash::pass(&index, |_| true);
    let (files, bytes) = index.totals(freeseek_core::index::Access::PUBLIC).unwrap();
    let settings = Arc::new(Settings::new("bob", []));
    let peer = Peer::start(rtc.clone(), index, settings, Arc::new(Transfers::default()), 2).await.unwrap();
    let freenet = Freenet::start(freenet_url.into());
    let (me_tx, me) = watch::channel(Me { nick: "bob".into(), files, bytes });
    let (users_tx, users) = watch::channel(Vec::new());
    tokio::spawn(run_directory(freenet.clone(), rtc.clone(), me, users_tx));
    let rooms = Rooms::new(freenet, rtc.clone());
    Bob { _supervisor: supervisor, rtc, peer, users, rooms, _me: me_tx }
}

/// Runs `f` on the UI thread and returns what it returns.
fn on_ui<T: Send + 'static>(ui: &Weak<AppWindow>, f: impl FnOnce(&AppWindow) -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    let ui = ui.clone();
    slint::invoke_from_event_loop(move || {
        let _ = tx.send(f(&ui.upgrade().expect("the window is gone")));
    })
    .unwrap();
    rx.recv().expect("the UI thread didn't answer")
}

fn rows<T: Clone + 'static>(model: ModelRc<T>) -> Vec<T> {
    model.iter().collect()
}

/// Waits until `check` (run on the UI thread) returns something, failing with what the window
/// showed if it never does.
fn wait<T: Send + 'static>(ui: &Weak<AppWindow>, what: &str, check: impl Fn(&AppWindow) -> Option<T> + Send + Clone + 'static) -> T {
    let deadline = Instant::now() + SLOW;
    loop {
        let check = check.clone();
        if let Some(found) = on_ui(ui, move |ui| check(ui)) {
            return found;
        }
        if Instant::now() > deadline {
            let status = on_ui(ui, |ui| ui.get_status().to_string());
            panic!("timed out waiting for {what}; status: {status}");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn element(ui: &AppWindow, role: AccessibleRole, label: &str) -> ElementHandle {
    ui.root_element()
        .query_descendants()
        .match_accessible_role(role)
        .match_accessible_label(label)
        .find_first()
        .unwrap_or_else(|| panic!("no {role:?} labelled {label:?}"))
}

/// Clicks the button labelled `label`.
fn click(ui: &Weak<AppWindow>, label: impl Into<String>) {
    let label: String = label.into();
    on_ui(ui, move |ui| {
        let button = element(ui, AccessibleRole::Button, &label);
        assert_eq!(button.accessible_enabled(), Some(true), "{label} is disabled");
        button.invoke_accessible_default_action();
    });
}

/// Opens the combobox `id` and clicks the entry `label`.
fn choose(ui: &Weak<AppWindow>, id: &'static str, label: &'static str) {
    on_ui(ui, move |ui| {
        let element = |id: &str| ElementHandle::find_by_element_id(ui, &format!("AppWindow::{id}")).next().unwrap_or_else(|| panic!("no {id}"));
        element(id).invoke_accessible_expand_action();
    });
    on_ui(ui, move |ui| {
        let entry = ui.root_element().query_descendants().match_accessible_label(label).find_first().unwrap_or_else(|| panic!("no entry {label:?}"));
        slint::spawn_local(async move { entry.single_click(slint::platform::PointerEventButton::Left).await }).unwrap();
    });
}

fn open_tab(ui: &Weak<AppWindow>, label: &'static str) {
    on_ui(ui, move |ui| element(ui, AccessibleRole::Tab, label).invoke_accessible_default_action());
}

/// Types `text` into the field with element id `id` (the .slint file's `id := LineEdit`).
fn type_into(ui: &Weak<AppWindow>, id: &'static str, text: String) {
    on_ui(ui, move |ui| {
        let field = ElementHandle::find_by_element_id(ui, &format!("AppWindow::{id}")).next().unwrap_or_else(|| panic!("no field {id}"));
        field.set_accessible_value(text);
    });
}

fn position<T>(rows: &[T], pick: impl Fn(&T) -> bool) -> Option<usize> {
    rows.iter().position(pick)
}

#[test]
#[ignore = "needs the freenet binary"]
fn the_window_searches_browses_downloads_shares_and_chats() {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    i_slint_backend_testing::init_integration_test_with_system_time();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_owned();
    let (_freenet, url) = freenet_local(&dir.join("freenet"));

    // Bob's music: albums of tracks, and one folder of 1 200 files to page through.
    let music = dir.join("bob/music");
    for album in 0..4 {
        for track in 0..12 {
            write(&music.join(format!("Artist/Album {album}/{track:02} Song {album}{track:02}.flac")), format!("song {album} {track}").repeat(500).as_bytes());
        }
    }
    for i in 0..1200 {
        write(&music.join(format!("Big/file {i:04}.txt")), i.to_string().as_bytes());
    }
    let rt = tokio::runtime::Runtime::new().unwrap();
    let bob = rt.block_on(bob(&dir.join("bob"), &url, &music));

    // Alice: the app, with its settings where a user's would be.
    let alice_dir = dir.join("alice");
    let downloads = dir.join("alice/downloads");
    std::fs::create_dir_all(&alice_dir).unwrap();
    std::fs::write(
        alice_dir.join("settings.json"),
        serde_json::json!({ "nick": "alice", "download_dir": downloads, "slots": 2, "freenet_url": url }).to_string(),
    )
    .unwrap();
    let mine = dir.join("alice/mine");
    write(&mine.join("Notes/recipe.txt"), b"bread");
    let secret = dir.join("alice/secret");
    write(&secret.join("diary.txt"), b"buddies only");
    let running = freeseek::start(NodeSource::Spawn(LOOPBACK.map(String::from).to_vec()), Some(alice_dir.clone())).unwrap();
    running.ui.show().unwrap();
    let ui = running.ui.as_weak();

    let bob = Arc::new(bob);
    let handle = rt.handle().clone();
    let script = std::thread::spawn({
        let (bob, downloads, music, mine, secret, alice_dir) = (bob.clone(), downloads.clone(), music.clone(), mine.clone(), secret.clone(), alice_dir.clone());
        move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                script(&ui, &handle, &bob, &downloads, &music, &mine, &secret, &alice_dir);
            }));
            let _ = slint::invoke_from_event_loop(|| slint::quit_event_loop().unwrap());
            result
        }
    });
    slint::run_event_loop_until_quit().unwrap();
    if let Err(panic) = script.join().unwrap() {
        std::panic::resume_unwind(panic);
    }
    drop(running);
}

#[allow(clippy::too_many_arguments)]
fn script(ui: &Weak<AppWindow>, rt: &tokio::runtime::Handle, bob: &Bob, downloads: &Path, music: &Path, mine: &Path, secret: &Path, alice_dir: &Path) {
    let bob_id = bob.rtc.peer_id();

    // Online, and Bob is in the directory (from Freenet).
    wait(ui, "being online", |ui| ui.get_status().contains("Online as").then_some(()));
    open_tab(ui, "Users");
    let bob_user = wait(ui, "bob in Users", |ui| rows(ui.get_user_rows()).into_iter().find(|u| u.nick == "bob"));
    assert_eq!(bob_user.files, 1248, "bob shares 1 248 files");
    assert_eq!(bob_user.initials, "BO");

    // Browse Bob: his shares, then folders; 1 200 files come a page at a time.
    click(ui, "Browse bob");
    wait(ui, "bob's shares", |ui| (ui.get_tab() == 1 && rows(ui.get_browse_rows()).iter().any(|r| r.name == "Music" && r.dir)).then_some(()));
    assert!(on_ui(ui, |ui| ui.get_browse_user().contains("bob") && ui.get_browse_stats().contains("1248 files")));
    click(ui, "Open Music");
    let top = wait(ui, "Music's folders", |ui| {
        let r = rows(ui.get_browse_rows());
        (ui.get_browse_path() == "Music" && r.len() == 2).then_some(r)
    });
    assert!(position(&top, |r| r.name == "Big").is_some());
    click(ui, "Open Big");
    wait(ui, "a first page", |ui| (rows(ui.get_browse_rows()).len() == 500 && ui.get_browse_has_more()).then_some(()));
    click(ui, "More");
    wait(ui, "a second page", |ui| (rows(ui.get_browse_rows()).len() == 1000).then_some(()));
    click(ui, "More");
    let all = wait(ui, "the last page", |ui| {
        let r = rows(ui.get_browse_rows());
        (r.len() == 1200 && !ui.get_browse_has_more()).then_some(r)
    });
    assert_eq!((all[1199].name.as_str(), all[1199].kind.as_str()), ("file 1199.txt", "doc"));
    assert_eq!(on_ui(ui, |ui| rows(ui.get_browse_crumbs())), ["Shares", "Music", "Big"]);
    click(ui, "Up");
    wait(ui, "back in Music", |ui| (ui.get_browse_path() == "Music").then_some(()));
    click(ui, "Shares");
    wait(ui, "back at the shares", |ui| (ui.get_browse_path() == "" && rows(ui.get_browse_rows()).iter().any(|r| r.name == "Music")).then_some(()));

    // Search: Bob answers over the search topic.
    open_tab(ui, "Search");
    type_into(ui, "query", "song 205".into());
    click(ui, "Search");
    let hits = wait(ui, "a search hit", |ui| {
        let r = rows(ui.get_search_rows());
        (!r.is_empty()).then_some(r)
    });
    let hit = &hits[0];
    assert_eq!(hits.len(), 1);
    assert_eq!(
        (hit.nick.as_str(), hit.folder.as_str(), hit.name.as_str(), hit.size.as_str(), hit.slots, hit.kind.as_str()),
        ("bob", "Music/Artist/Album 2", "05 Song 205.flac", "3.9 KiB", 2, "audio")
    );
    // The filters: no video among the results, then all of them again.
    click(ui, "Video 0");
    wait(ui, "no video", |ui| ui.get_search_rows().row_count().eq(&0).then_some(()));
    click(ui, "All 1");
    wait(ui, "the hit again", |ui| ui.get_search_rows().row_count().eq(&1).then_some(()));

    // Download that file, then its whole folder.
    click(ui, "Download 05 Song 205.flac");
    open_tab(ui, "Transfers");
    wait(ui, "the download to finish", |ui| {
        let r = rows(ui.get_transfer_rows());
        r.iter().any(|t| !t.upload && t.name == "05 Song 205.flac" && t.state == "done").then_some(())
    });
    let expected = std::fs::read(music.join("Artist/Album 2/05 Song 205.flac")).unwrap();
    assert_eq!(std::fs::read(downloads.join("05 Song 205.flac")).unwrap(), expected);

    open_tab(ui, "Search");
    click(ui, "Download folder Music/Artist/Album 2");
    open_tab(ui, "Transfers");
    wait(ui, "the folder to finish", |ui| {
        let r = rows(ui.get_transfer_rows());
        (r.iter().filter(|t| !t.upload && t.state == "done").count() == 13).then_some(())
    });
    assert_eq!(files_under(&downloads.join("Album 2")), files_under(&music.join("Artist/Album 2")));
    click(ui, "Clear finished");
    wait(ui, "a cleared list", |ui| rows(ui.get_transfer_rows()).is_empty().then_some(()));

    // A link to one of Bob's folders, pasted into the search field, downloads it.
    open_tab(ui, "Browse");
    click(ui, "Open Music");
    wait(ui, "Music's folders again", |ui| rows(ui.get_browse_rows()).iter().any(|r| r.name == "Artist").then_some(()));
    click(ui, "Link to Artist");
    let link = wait(ui, "a link", |ui| Some(ui.get_link().to_string()).filter(|l| l.starts_with("freeseek:")));
    click(ui, "Copy link");
    click(ui, "Close link");
    wait(ui, "the link closed", |ui| ui.get_link().is_empty().then_some(()));
    open_tab(ui, "Search");
    type_into(ui, "query", link);
    click(ui, "Search");
    wait(ui, "the linked folder to finish", |ui| {
        (ui.get_tab() == 2 && rows(ui.get_transfer_rows()).iter().filter(|t| !t.upload && t.state == "done").count() == 48).then_some(())
    });
    assert_eq!(files_under(&downloads.join("Artist")), files_under(&music.join("Artist")));
    click(ui, "Clear finished");

    // Share folders from the window: one public, one for buddies.
    open_tab(ui, "Shares");
    type_into(ui, "share-name", "Mine".into());
    type_into(ui, "share-path", mine.display().to_string());
    click(ui, "Share");
    wait(ui, "Mine shared", |ui| {
        let r = rows(ui.get_share_rows());
        (position(&r, |s| s.name == "Mine").is_some() && ui.get_share_status().contains("1 files")).then_some(())
    });
    type_into(ui, "share-name", "Secret".into());
    type_into(ui, "share-path", secret.display().to_string());
    on_ui(ui, |ui| ElementHandle::find_by_element_id(ui, "AppWindow::share-public").next().unwrap().invoke_accessible_default_action());
    click(ui, "Share");
    let shares = wait(ui, "Secret shared", |ui| {
        let r = rows(ui.get_share_rows());
        r.into_iter().find(|s| s.name == "Secret")
    });
    assert!(!shares.public, "Secret is for buddies");

    // Alice looks into her own share: links, but nothing to download.
    wait(ui, "her shares hashed", |ui| (!ui.get_share_status().contains("to hash")).then_some(()));
    click(ui, "Look into Mine");
    wait(ui, "her own share", |ui| (ui.get_tab() == 1 && ui.get_browse_own() && rows(ui.get_browse_rows()).iter().any(|r| r.name == "Notes")).then_some(()));
    click(ui, "Link to Notes");
    let link = wait(ui, "a link to her folder", |ui| Some(ui.get_link().to_string()).filter(|l| l.contains("name=Notes")));
    rt.block_on(async {
        let opened = bob.peer.open_link(&link.parse().unwrap(), &bob_downloads(alice_dir)).await.unwrap();
        let mut changes = bob.peer.transfers.watch();
        while !bob.peer.transfers.snapshot().iter().any(|t| t.id == opened.ids[0] && t.state == State::Done) {
            changes.changed().await.unwrap();
        }
    });
    assert_eq!(std::fs::read(bob_downloads(alice_dir).join("Notes/recipe.txt")).unwrap(), b"bread");

    // Bob browses Alice and downloads from her: an upload in her Transfers.
    // Alice's id, from the directory as Bob sees it.
    let mut users = bob.users.clone();
    let alice_id = rt.block_on(async {
        let users = tokio::time::timeout(SLOW, users.wait_for(|u| u.iter().any(|e| e.profile.nick == "alice"))).await.expect("bob never saw alice").unwrap();
        freeseek_core::rtc::client::peer_of_key(&users.iter().find(|e| e.profile.nick == "alice").unwrap().key)
    });
    let (names, ids) = rt.block_on(async {
        let mut browser = bob.peer.browse(&alice_id, None).await.unwrap();
        let top = browser.list(0, 0).await.unwrap().unwrap();
        let names: Vec<String> = top.dirs.iter().map(|d| d.name.clone()).collect();
        let notes = browser.walk(top.dirs.iter().find(|d| d.name == "Mine").unwrap().id).await.unwrap();
        let id = bob.peer.download_file(&alice_id, None, Vec::new(), notes[0].file.clone(), &bob_downloads(alice_dir)).unwrap();
        (names, id)
    });
    assert_eq!(names, ["Mine"], "Secret is for buddies");
    open_tab(ui, "Transfers");
    wait(ui, "an upload to bob", |ui| {
        rows(ui.get_transfer_rows()).iter().any(|t| t.upload && t.nick == "bob" && t.name == "recipe.txt" && t.state == "done").then_some(())
    });
    rt.block_on(async {
        let mut changes = bob.peer.transfers.watch();
        while !bob.peer.transfers.snapshot().iter().any(|t| t.id == ids && t.state == State::Done) {
            changes.changed().await.unwrap();
        }
    });
    assert_eq!(std::fs::read(bob_downloads(alice_dir).join("recipe.txt")).unwrap(), b"bread");

    // Making Bob a buddy shows him Secret, and is saved.
    open_tab(ui, "Users");
    click(ui, "Buddy bob");
    wait(ui, "bob a buddy", |ui| rows(ui.get_user_rows()).iter().any(|u| u.nick == "bob" && u.buddy).then_some(()));
    let saved = std::fs::read_to_string(alice_dir.join("settings.json")).unwrap();
    assert!(saved.contains(&bob_id), "buddies are saved: {saved}");
    let names = rt.block_on(async {
        let mut browser = bob.peer.browse(&alice_id, None).await.unwrap();
        browser.list(0, 0).await.unwrap().unwrap().dirs.into_iter().map(|d| d.name).collect::<Vec<_>>()
    });
    assert_eq!(names, ["Mine", "Secret"]);

    // Rooms: Alice joins and talks, Bob answers.
    let bob_lobby = {
        let _runtime = rt.enter(); // join watches the room from a task
        bob.rooms.join("lobby")
    };
    open_tab(ui, "Rooms");
    click(ui, "Join");
    wait(ui, "being in the lobby", |ui| (ui.get_room() == "lobby").then_some(()));
    type_into(ui, "say", "hi bob".into());
    click(ui, "Send");
    wait(ui, "our own message", |ui| ui.get_room_lines().iter().any(|l| l.mine && l.nick == "alice" && l.text == "hi bob").then_some(()));
    let mut lobby = bob_lobby.clone();
    rt.block_on(async { tokio::time::timeout(SLOW, lobby.wait_for(|m| m.iter().any(|m| m.said.text == "hi bob"))).await.expect("bob never heard alice").unwrap().len() });
    rt.block_on(bob.rooms.say("lobby", "bob", "hello alice")).unwrap();
    wait(ui, "bob's answer", |ui| ui.get_room_lines().iter().any(|l| !l.mine && l.nick == "bob" && l.text == "hello alice").then_some(()));

    // A new nick reaches the directory.
    open_tab(ui, "Settings");
    type_into(ui, "nick-edit", "alicia".into());
    on_ui(ui, |ui| ElementHandle::find_by_element_id(ui, "AppWindow::reprovide-box").next().unwrap().invoke_accessible_default_action());
    choose(ui, "theme-box", "Dark");
    wait(ui, "the dark theme", |ui| (ui.get_theme() == 2).then_some(()));
    click(ui, "Save");
    wait(ui, "the settings saved", |ui| ui.get_status().contains("Saved").then_some(()));
    let mut users = bob.users.clone();
    rt.block_on(async { tokio::time::timeout(SLOW, users.wait_for(|u| u.iter().any(|e| e.profile.nick == "alicia"))).await.expect("bob never saw the new nick").unwrap().len() });
    assert!(std::fs::read_to_string(alice_dir.join("settings.json")).unwrap().contains("\"alicia\""));
    assert!(std::fs::read_to_string(alice_dir.join("settings.json")).unwrap().contains("\"theme\": \"dark\""));
    assert!(std::fs::read_to_string(alice_dir.join("settings.json")).unwrap().contains("\"reprovide\": false"));
}

fn bob_downloads(alice_dir: &Path) -> PathBuf {
    alice_dir.parent().unwrap().join("bob/downloads")
}
