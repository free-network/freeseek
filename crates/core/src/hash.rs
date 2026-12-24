//! Hashes shared files in the background, so peers can find and check them by content
//! ([`crate::dag`]). Shares work before that: a file without an id yet downloads from one peer.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::dag::Dag;
use crate::index::{Index, Unhashed, unchanged};

/// Results are stored this often, or this many at a time.
const FLUSH: Duration = Duration::from_secs(2);
const BATCH: u32 = 500;

/// Hashes the file at `path`; `None` if `each` stopped it or it isn't (or didn't stay) as given.
pub fn file(path: &Path, size: u64, mtime: u64, each: impl FnMut() -> bool) -> Option<Dag> {
    if !unchanged(path, size, mtime) {
        return None; // the next scan sees to it
    }
    let read = File::open(path).and_then(|f| Dag::read(f, each));
    match read {
        Ok(Some((dag, n))) if n == size && unchanged(path, size, mtime) => Some(dag),
        Ok(_) => None,
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "can't hash a file");
            None
        }
    }
}

/// Goes once through the files without an id. `pace` hears how long each step's work took (a
/// block, or a small file) and ends the pass by returning false. Blocks.
pub fn pass(index: &Index, mut pace: impl FnMut(Duration) -> bool) {
    let (mut after, mut done, mut flushed) = (0, Vec::new(), Instant::now());
    let mut going = true;
    while going {
        let files = match index.to_hash(after, BATCH) {
            Ok(files) if files.is_empty() => break,
            Ok(files) => files,
            Err(e) => {
                tracing::warn!(error = %e, "can't list the files to hash");
                break;
            }
        };
        for f in files {
            after = f.id;
            let mut since = Instant::now();
            let mut step = || {
                let go = pace(since.elapsed());
                since = Instant::now();
                go
            };
            let dag = file(&f.path, f.size, f.mtime, &mut step);
            going = step();
            done.extend(dag.map(|d| (f, d)));
            if done.len() >= BATCH as usize || flushed.elapsed() >= FLUSH {
                store(index, &mut done);
                flushed = Instant::now();
            }
            if !going {
                break;
            }
        }
    }
    store(index, &mut done);
}

/// Keeps `done` for the next time if the index is busy (a long scan).
fn store(index: &Index, done: &mut Vec<(Unhashed, Dag)>) {
    if done.is_empty() {
        return;
    }
    match index.store_hashes(done) {
        Ok(()) => done.clear(),
        Err(e) => tracing::info!(error = %e, files = done.len(), "storing content ids has to wait"),
    }
}

/// Hashes what each scan leaves to hash, for as long as the index is in use elsewhere, with at
/// most half of one core and of the disk's time.
pub async fn run(index: Arc<Index>) {
    let mut scanned = index.scanned.subscribe();
    let index = Arc::downgrade(&index);
    loop {
        scanned.borrow_and_update();
        let Some(this) = index.upgrade() else { return };
        // Stops within a block of this future being dropped.
        let (alive, gone) = tokio::sync::oneshot::channel::<()>();
        let mut gone = gone;
        let pass = tokio::task::spawn_blocking(move || {
            pass(&this, |worked| {
                std::thread::sleep(worked.min(Duration::from_secs(1)));
                !matches!(gone.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Closed))
            })
        });
        if let Err(e) = pass.await {
            tracing::error!(error = %e, "hashing panicked");
        }
        drop(alive);
        if scanned.changed().await.is_err() {
            return;
        }
    }
}
