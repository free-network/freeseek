//! Downloads by content between real nodes on loopback: from several peers at once, from peers
//! that only downloaded the file themselves (whole, or half so far), past one whose copy went
//! bad; and what's for buddies stays with them.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{T, finished, peer, write};
use freeseek_core::dag::BLOCK;
use freeseek_core::index::Access;
use freeseek_core::link::{self, Link};
use freeseek_core::peer::Peer;
use freeseek_core::transfer::{Direction, State, part_path};
use freeseek_types::wire::{self, FileInfo, Get, TransferReply};
use tokio::time::timeout;

/// Bytes in which every block differs.
fn data(len: usize, seed: u32) -> Vec<u8> {
    (0..len as u32).map(|i| (i.wrapping_mul(2_654_435_761).wrapping_add(seed) >> 13) as u8).collect()
}

/// Shares `dir` from `peer` and hashes it.
fn share(peer: &Peer, name: &str, dir: &Path, public: bool) {
    let root = peer.index.add_root(name, dir, public).unwrap();
    peer.index.scan(root.id, |_| {}).unwrap();
    freeseek_core::hash::pass(&peer.index, |_| true);
}

fn file(peer: &Peer, query: &str) -> FileInfo {
    peer.index.search(query, Access::ALL, 1).unwrap().remove(0).file
}

fn hint(peer: &Peer) -> String {
    peer.rtc.hint().borrow().clone()
}

/// Has `a` know `b`, as after a search or browse.
async fn meet(a: &Arc<Peer>, b: &Peer) {
    a.browse(&b.rtc.peer_id(), Some(&hint(b))).await.unwrap().list(0, 0).await.unwrap();
}

fn uploaded(peer: &Peer) -> u64 {
    peer.transfers.snapshot().iter().filter(|t| t.direction == Direction::Upload).map(|t| t.done).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_comes_from_everyone_who_has_it_and_is_passed_on() {
    let dirs = [(); 4].map(|_| tempfile::tempdir().unwrap());
    let ((sa, a), (sb, b), (sc, c), (sd, d)) =
        tokio::join!(peer(dirs[0].path(), "alice", 2), peer(dirs[1].path(), "bob", 1), peer(dirs[2].path(), "carol", 1), peer(dirs[3].path(), "dave", 1));
    let big = data(64 * BLOCK + 123, 1);
    write(&dirs[1].path().join("share/big.bin"), &big);
    write(&dirs[2].path().join("share/another name.bin"), &big);
    share(&b, "Bob", &dirs[1].path().join("share"), true);
    share(&c, "Carol", &dirs[2].path().join("share"), true);
    let wanted = file(&b, "big");
    assert_eq!(wanted.cid, file(&c, "another").cid, "the same bytes have the same id");
    meet(&a, &c).await;

    let downloads = dirs[0].path().join("downloads");
    let id = a.download_file(&b.rtc.peer_id(), Some(&hint(&b)), vec![c.rtc.peer_id()], wanted.clone(), &downloads).unwrap();
    assert_eq!(finished(&a.transfers, id).await, State::Done);
    assert!(std::fs::read(downloads.join("big.bin")).unwrap() == big);
    assert!(uploaded(&b) > 0 && uploaded(&c) > 0, "both sent some: {} and {}", uploaded(&b), uploaded(&c));

    // Bob and Carol leave. Dave, going by Bob's listing, finds Alice, who only downloaded it.
    meet(&d, &a).await;
    let bob = b.rtc.peer_id();
    sb.stop().await;
    sc.stop().await;
    let downloads = dirs[3].path().join("downloads");
    let id = d.download_file(&bob, None, Vec::new(), wanted.clone(), &downloads).unwrap();
    assert_eq!(finished(&d.transfers, id).await, State::Done);
    assert!(std::fs::read(downloads.join("big.bin")).unwrap() == big);
    assert!(uploaded(&a) >= big.len() as u64);

    // Not with the switch off.
    a.settings.reprovide.store(false, Ordering::Relaxed);
    let id = d.download_file(&a.rtc.peer_id(), Some(&hint(&a)), Vec::new(), wanted, &dirs[3].path().join("again")).unwrap();
    assert!(matches!(finished(&d.transfers, id).await, State::Failed(_)));
    sa.stop().await;
    sd.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_downloads_swap_what_the_other_lacks() {
    let dirs = [(); 3].map(|_| tempfile::tempdir().unwrap());
    let ((sa, a), (sb, b), (sd, d)) = tokio::join!(peer(dirs[0].path(), "alice", 2), peer(dirs[1].path(), "bob", 1), peer(dirs[2].path(), "dave", 2));
    let big = data(20 * BLOCK, 2);
    write(&dirs[1].path().join("share/big.bin"), &big);
    share(&b, "Bob", &dirs[1].path().join("share"), true);
    let wanted = file(&b, "big");
    meet(&a, &b).await;
    meet(&d, &b).await;
    meet(&d, &a).await;

    // Bob's only slot is taken by someone who doesn't read: he can say what the file is made of,
    // but sends nothing.
    let mut stuck = a.rtc.open(&b.rtc.peer_id(), wire::TRANSFER, None).await.unwrap();
    stuck.send(&wire::encode(&Get { file: wanted.id, offset: 0 })).await.unwrap();
    assert!(matches!(wire::decode(&stuck.recv().await.unwrap().unwrap()).unwrap(), TransferReply::Start { .. }));

    // Alice has the first half from before, Dave the second.
    let (at_a, at_d) = (dirs[0].path().join("dl"), dirs[2].path().join("dl"));
    write(&part_path(&at_a.join("big.bin")), &big[..10 * BLOCK]);
    let mut second = vec![0; 10 * BLOCK];
    second.extend_from_slice(&big[10 * BLOCK..]);
    write(&part_path(&at_d.join("big.bin")), &second);
    let bob = b.rtc.peer_id();
    let one = a.download_file(&bob, None, Vec::new(), wanted.clone(), &at_a).unwrap();
    let two = d.download_file(&bob, None, Vec::new(), wanted, &at_d).unwrap();
    let states = tokio::join!(finished(&a.transfers, one), finished(&d.transfers, two));
    assert_eq!(states, (State::Done, State::Done));
    assert!(std::fs::read(at_a.join("big.bin")).unwrap() == big && std::fs::read(at_d.join("big.bin")).unwrap() == big);
    assert!(uploaded(&a) >= 10 * BLOCK as u64 && uploaded(&d) >= 10 * BLOCK as u64);
    drop(stuck);
    tokio::join!(sa.stop(), sb.stop(), sd.stop());
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_copies_are_left_out_and_buddies_files_stay_with_buddies() {
    let dirs = [(); 3].map(|_| tempfile::tempdir().unwrap());
    let ((sa, a), (sb, b), (sc, c)) = tokio::join!(peer(dirs[0].path(), "alice", 2), peer(dirs[1].path(), "bob", 2), peer(dirs[2].path(), "carol", 2));
    let big = data(20 * BLOCK, 3);
    for (dir, p, name) in [(&dirs[1], &b, "Bob"), (&dirs[2], &c, "Carol")] {
        write(&dir.path().join("share/big.bin"), &big);
        share(p, name, &dir.path().join("share"), true);
    }
    write(&dirs[1].path().join("private/diary.txt"), b"for buddies");
    share(&b, "Private", &dirs[1].path().join("private"), false);
    let downloads = dirs[0].path().join("downloads");

    // Carol's copy rots without its size or time changing: she notices as she reads it, sends
    // nothing of it and forgets its id; the rest comes from Bob.
    let wanted = file(&c, "big");
    let path = dirs[2].path().join("share/big.bin");
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::write(&path, data(20 * BLOCK, 4)).unwrap();
    std::fs::File::options().write(true).open(&path).unwrap().set_modified(modified).unwrap();
    meet(&a, &b).await;
    let id = a.download_file(&c.rtc.peer_id(), Some(&hint(&c)), vec![b.rtc.peer_id()], wanted, &downloads).unwrap();
    assert_eq!(finished(&a.transfers, id).await, State::Done);
    assert!(std::fs::read(downloads.join("big.bin")).unwrap() == big);
    assert_eq!((uploaded(&c), file(&c, "big").cid), (0, None));

    // Alice, a buddy of Bob's, gets his diary, and doesn't pass it on.
    let diary = file(&b, "diary");
    let id = a.download_file(&b.rtc.peer_id(), None, Vec::new(), diary.clone(), &downloads).unwrap();
    assert!(matches!(finished(&a.transfers, id).await, State::Failed(_)), "not a buddy yet");
    b.settings.buddies.write().unwrap().insert(a.rtc.peer_id());
    let id = a.download_file(&b.rtc.peer_id(), None, Vec::new(), diary.clone(), &downloads).unwrap();
    assert_eq!(finished(&a.transfers, id).await, State::Done);
    assert_eq!(std::fs::read(downloads.join("diary.txt")).unwrap(), b"for buddies");
    assert!(a.index.provided(&diary.cid.unwrap()).unwrap().is_none());

    // Files that came without an id (not hashed yet) are hashed here and passed on, unless they
    // are for buddies.
    write(&dirs[1].path().join("share/fresh.txt"), b"fresh");
    write(&dirs[1].path().join("private/new.txt"), b"new secret");
    for root in b.index.roots().unwrap() {
        b.index.scan(root.id, |_| {}).unwrap();
    }
    for name in ["new", "fresh"] {
        let info = file(&b, name);
        assert_eq!(info.cid, None);
        let id = a.download_file(&b.rtc.peer_id(), None, Vec::new(), info, &downloads).unwrap();
        assert_eq!(finished(&a.transfers, id).await, State::Done);
    }
    freeseek_core::hash::pass(&b.index, |_| true);
    let fresh = file(&b, "fresh").cid.unwrap();
    timeout(T, async {
        while a.index.provided(&fresh).unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("fresh.txt is passed on");
    assert!(a.index.provided(&file(&b, "new").cid.unwrap()).unwrap().is_none());
    tokio::join!(sa.stop(), sb.stop(), sc.stop());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_link_leads_to_the_folder_from_whoever_has_it() {
    let dirs = [(); 3].map(|_| tempfile::tempdir().unwrap());
    let ((sa, a), (sb, b), (sd, d)) = tokio::join!(peer(dirs[0].path(), "alice", 2), peer(dirs[1].path(), "bob", 2), peer(dirs[2].path(), "dave", 2));
    let album = dirs[1].path().join("music/Album");
    write(&album.join("01.flac"), b"one");
    write(&album.join("CD 2/01.flac"), &data(2 * BLOCK + 5, 5));
    write(&album.join("CD 2/art/cover.jpg"), b"");
    write(&dirs[1].path().join("private/Diary/today.txt"), b"for buddies");
    share(&b, "Music", &dirs[1].path().join("music"), true);
    share(&b, "Private", &dirs[1].path().join("private"), false);

    // Alice links Bob's album; Dave, who knows only Alice, opens the link.
    let mut browser = a.browse(&b.rtc.peer_id(), Some(&hint(&b))).await.unwrap();
    let music = browser.list(0, 0).await.unwrap().unwrap().dirs[0].id;
    let dir = browser.list(music, 0).await.unwrap().unwrap().dirs.remove(0);
    let (link, nodes) = link::folder("Album", browser.walk(dir.id).await.unwrap()).unwrap();
    assert!(!browser.restricted);
    a.index.store_nodes(&nodes, None, true).unwrap();
    meet(&d, &a).await;
    let link: Link = link.to_string().parse().unwrap();
    let downloads = dirs[2].path().join("downloads");
    let opened = d.open_link(&link, &downloads).await.unwrap();
    assert_eq!((opened.ids.len(), opened.skipped), (3, 0));
    for id in opened.ids {
        assert_eq!(finished(&d.transfers, id).await, State::Done);
    }
    for path in ["01.flac", "CD 2/01.flac", "CD 2/art/cover.jpg"] {
        assert!(std::fs::read(downloads.join("Album").join(path)).unwrap() == std::fs::read(album.join(path)).unwrap(), "{path}");
    }
    // Having opened it, Dave can show the folder to others too, unless he turned that off.
    assert!(d.index.node(&link.cid, Access::PUBLIC, true).unwrap().is_some());
    assert!(d.index.node(&link.cid, Access::PUBLIC, false).unwrap().is_none());

    // Alice can open the link she made, too.
    let opened = a.open_link(&link, &dirs[0].path().join("downloads")).await.unwrap();
    for id in opened.ids {
        assert_eq!(finished(&a.transfers, id).await, State::Done);
    }

    // A link to one file, by its id alone.
    let one = link::file(&file(&b, "\"01\"")).unwrap();
    let opened = d.open_link(&one, &downloads).await.unwrap();
    assert_eq!(finished(&d.transfers, opened.ids[0]).await, State::Done);

    // Bob links a folder from his share for buddies: only they can open it, and keep it to
    // themselves.
    let mut own = b.browse(&b.rtc.peer_id(), None).await.unwrap();
    let private = own.list(0, 0).await.unwrap().unwrap().dirs.into_iter().find(|d| d.name == "Private").unwrap().id;
    let diary = own.list(private, 0).await.unwrap().unwrap().dirs[0].id;
    let (link, nodes) = link::folder("Diary", own.walk(diary).await.unwrap()).unwrap();
    assert!(own.restricted);
    b.index.store_nodes(&nodes, b.index.root_of(diary).unwrap(), true).unwrap();
    b.settings.buddies.write().unwrap().insert(d.rtc.peer_id());
    let elsewhere = dirs[0].path().join("downloads");
    let (stranger, buddy) = tokio::join!(a.open_link(&link, &elsewhere), d.open_link(&link, &downloads));
    assert!(stranger.unwrap_err().to_string().contains("nobody"));
    assert_eq!(finished(&d.transfers, buddy.unwrap().ids[0]).await, State::Done);
    assert_eq!(std::fs::read(downloads.join("Diary/today.txt")).unwrap(), b"for buddies");
    assert!(d.index.node(&link.cid, Access::ALL, true).unwrap().is_none());
    // The share gone, so is its link.
    b.index.remove_root(b.index.root_of(diary).unwrap().unwrap()).unwrap();
    assert!(b.index.node(&link.cid, Access::ALL, true).unwrap().is_none());
    tokio::join!(sa.stop(), sb.stop(), sd.stop());
}
