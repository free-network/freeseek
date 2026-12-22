//! freeseek end to end on loopback: two peers, each with its own rtc-node and share index. B
//! shares a nested tree of a few thousand files; A searches it, browses it page by page,
//! downloads one file (resuming a partial one), then a whole folder recursively, and finds a
//! buddies-only share only once B makes it a buddy. One upload slot makes a second download wait.

mod common;

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use common::{node, T};
use freeseek_core::index::Index;
use freeseek_core::peer::{Peer, Settings};
use freeseek_core::transfer::{part_path, State, Transfers};
use tokio::time::timeout;

fn write(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

fn tree_files(root: &Path) -> Vec<(String, Vec<u8>)> {
    let mut all: Vec<(String, Vec<u8>)> = walk(root).into_iter().map(|p| (p.strip_prefix(root).unwrap().to_string_lossy().replace('\\', "/"), std::fs::read(&p).unwrap())).collect();
    all.sort();
    all
}

fn walk(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() { out.extend(walk(&path)) } else { out.push(path) }
    }
    out
}

async fn peer(dir: &Path, nick: &str, slots: usize) -> (freeseek_core::rtc::supervisor::Supervisor, Arc<Peer>) {
    let (sup, rtc) = node(&dir.join("node")).await;
    let index = Arc::new(Index::open(&dir.join("index.db")).unwrap());
    let settings = Arc::new(Settings { nick: RwLock::new(nick.into()), buddies: RwLock::new(HashSet::new()) });
    let peer = Peer::start(rtc, index, settings, Arc::new(Transfers::default()), slots).await.unwrap();
    (sup, peer)
}

async fn finished(transfers: &Transfers, id: u64) -> State {
    let mut changes = transfers.watch();
    timeout(Duration::from_secs(60), async {
        loop {
            let state = transfers.snapshot().into_iter().find(|t| t.id == id).unwrap().state;
            if matches!(state, State::Done | State::Failed(_) | State::Cancelled) {
                return state;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("transfer never finished")
}

#[tokio::test(flavor = "multi_thread")]
async fn search_browse_and_download_between_two_peers() {
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (sa, a) = peer(da.path(), "alice", 4).await;
    let (sb, b) = peer(db.path(), "bob", 1).await;

    // B's shares: a public music tree (3 000 files, 3 levels, one big file) and a private one.
    let music = db.path().join("music");
    for artist in 0..10 {
        for album in 0..10 {
            for track in 0..30 {
                write(&music.join(format!("Artist {artist}/Album {album}/{track:02} Song {artist}{album}{track}.flac")), format!("{artist}{album}{track}").as_bytes());
            }
        }
    }
    let big: Vec<u8> = (0..3 * 1024 * 1024 + 123).map(|i| (i % 251) as u8).collect();
    write(&music.join("Mixes/Long Mix.flac"), &big);
    write(&music.join("Mixes/Nested/Deep/Short.flac"), b"short");
    write(&db.path().join("private/Diary/secret notes.txt"), b"buddies only");
    let root = b.index.add_root("Music", &music, true).unwrap();
    b.index.scan(root.id, |_| {}).unwrap();
    let private = b.index.add_root("Private", &db.path().join("private"), false).unwrap();
    b.index.scan(private.id, |_| {}).unwrap();
    let hint = b.rtc.hint().borrow().clone();

    // Browse: the shares, then folders a page at a time.
    let mut browser = a.browse(&b.rtc.peer_id(), Some(&hint)).await.unwrap();
    let top = browser.list(0, 0).await.unwrap().unwrap();
    assert_eq!(top.dirs.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), ["Music"], "Private is for buddies");
    let music_dir = browser.list(top.dirs[0].id, 0).await.unwrap().unwrap();
    assert_eq!(music_dir.dirs.len(), 11);
    let artist = &music_dir.dirs.iter().find(|d| d.name == "Artist 7").unwrap();
    let artist = browser.list(artist.id, 0).await.unwrap().unwrap();
    let album = browser.list(artist.dirs[3].id, 0).await.unwrap().unwrap();
    assert_eq!((album.path.as_str(), album.files.len()), ("Music/Artist 7/Album 3", 30));

    // Search, over the topic: B answers on a results channel.
    let mut search = a.search("song 737").await.unwrap();
    let (from, results) = timeout(T, search.results.recv()).await.expect("no results").unwrap();
    assert_eq!((from.as_str(), results.nick.as_str()), (b.rtc.peer_id().as_str(), "bob"));
    assert_eq!(results.hits.len(), 1);
    assert_eq!(results.hits[0].file.name, "07 Song 737.flac");
    assert!(timeout(Duration::from_secs(2), search.results.recv()).await.is_err(), "one peer, one batch");

    // One file, resuming a partial download.
    let mut search = a.search("long mix").await.unwrap();
    let (_, results) = timeout(T, search.results.recv()).await.expect("no results").unwrap();
    let file = results.hits[0].file.clone();
    let downloads = da.path().join("downloads");
    write(&part_path(&downloads.join("Long Mix.flac")), &big[..1_000_000]);
    let id = a.download_file(&from, Some(&hint), file, &downloads).unwrap();
    assert_eq!(finished(&a.transfers, id).await, State::Done);
    assert_eq!(std::fs::read(downloads.join("Long Mix.flac")).unwrap(), big);
    assert!(!part_path(&downloads.join("Long Mix.flac")).exists());

    // A whole folder, recursively: its layout and bytes arrive intact. B has one upload slot, so
    // most of these wait in its queue first.
    let mixes = music_dir.dirs.iter().find(|d| d.name == "Mixes").unwrap().id;
    let artist0 = music_dir.dirs.iter().find(|d| d.name == "Artist 0").unwrap().id;
    let (ids, skipped) = a.download_folder(&from, Some(&hint), artist0, "Artist 0", &downloads).await.unwrap();
    assert_eq!((ids.len(), skipped), (300, 0));
    let (mix_ids, _) = a.download_folder(&from, Some(&hint), mixes, "Mixes", &downloads).await.unwrap();
    let mut queued_seen = false;
    for id in ids.iter().chain(&mix_ids) {
        queued_seen |= a.transfers.snapshot().iter().any(|t| matches!(t.state, State::Queued(_)));
        assert_eq!(finished(&a.transfers, *id).await, State::Done);
    }
    assert!(queued_seen, "with one slot, downloads wait in B's queue");
    assert_eq!(tree_files(&downloads.join("Artist 0")), tree_files(&music.join("Artist 0")));
    assert_eq!(tree_files(&downloads.join("Mixes")), tree_files(&music.join("Mixes")));
    assert!(b.transfers.snapshot().iter().filter(|t| t.state == State::Done).count() >= 302);

    // Buddies see buddies-only shares, in browsing and searching.
    assert!(timeout(Duration::from_secs(3), a.search("secret").await.unwrap().results.recv()).await.is_err());
    b.settings.buddies.write().unwrap().insert(a.rtc.peer_id());
    let mut search = a.search("secret").await.unwrap();
    let (_, results) = timeout(T, search.results.recv()).await.expect("buddies get results").unwrap();
    assert_eq!(results.hits[0].path, "Private/Diary");
    let mut browser = a.browse(&b.rtc.peer_id(), Some(&hint)).await.unwrap();
    assert_eq!(browser.list(0, 0).await.unwrap().unwrap().dirs.len(), 2);

    sa.stop().await;
    sb.stop().await;
}
