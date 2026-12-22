//! The index at scale: a share of many files in nested folders scans, browses and searches
//! fast. 100 000 files by default; `FREESEEK_SCALE=1000000 cargo test --release -- --ignored`
//! for a million.

use std::time::{Duration, Instant};

use freeseek_core::index::{Access, Index};

fn tree(root: &std::path::Path, files: usize) {
    // 10 artists × 10 albums × N tracks: deep enough to matter, wide enough to page.
    let per_album = files.div_ceil(100);
    let mut n = 0;
    'out: for artist in 0..10 {
        for album in 0..10 {
            let dir = root.join(format!("Artist {artist}/Album {album}"));
            std::fs::create_dir_all(&dir).unwrap();
            for track in 0..per_album {
                std::fs::write(dir.join(format!("{track:05} Track {artist}-{album}-{track}.flac")), b"").unwrap();
                n += 1;
                if n == files {
                    break 'out;
                }
            }
        }
    }
}

fn run(files: usize, scan_budget: Duration) {
    let tmp = tempfile::tempdir().unwrap();
    let share = tmp.path().join("share");
    tree(&share, files);
    let index = Index::open(&tmp.path().join("index.db")).unwrap();
    let root = index.add_root("Music", &share, true).unwrap();

    let started = Instant::now();
    let stats = index.scan(root.id, |_| {}).unwrap();
    let first = started.elapsed();
    assert_eq!(stats.files, files as u64);
    let started = Instant::now();
    index.scan(root.id, |_| {}).unwrap();
    let again = started.elapsed();
    eprintln!("{files} files: first scan {first:?}, rescan {again:?}");
    assert!(first < scan_budget, "first scan took {first:?}");

    let started = Instant::now();
    let top = index.list_dir(0, Access::PUBLIC, 0, 500).unwrap().unwrap();
    let music = index.list_dir(top.dirs[0].id, Access::PUBLIC, 0, 500).unwrap().unwrap();
    let artist = index.list_dir(music.dirs[3].id, Access::PUBLIC, 0, 500).unwrap().unwrap();
    let album = index.list_dir(artist.dirs[5].id, Access::PUBLIC, 0, 500).unwrap().unwrap();
    let browse = started.elapsed();
    assert_eq!(album.files.len().min(500), album.files.len());
    let started = Instant::now();
    let hits = index.search("track 3-5", Access::PUBLIC, 500).unwrap();
    let search = started.elapsed();
    assert!(!hits.is_empty());
    eprintln!("browse 4 levels {browse:?}, search {search:?} ({} hits)", hits.len());
    assert!(browse < Duration::from_millis(200), "browsing took {browse:?}");
    assert!(search < Duration::from_millis(500), "search took {search:?}");
    assert_eq!(index.totals(Access::PUBLIC).unwrap().0, files as u64);
}

#[test]
fn a_hundred_thousand_files() {
    run(100_000, Duration::from_secs(120));
}

#[test]
#[ignore = "a million files: run with --release -- --ignored"]
fn a_million_files() {
    let files = std::env::var("FREESEEK_SCALE").ok().and_then(|s| s.parse().ok()).unwrap_or(1_000_000);
    run(files, Duration::from_secs(600));
}
