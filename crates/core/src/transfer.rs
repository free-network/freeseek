//! Transfers: uploads wait for one of a few slots in a queue (peers learn their place), then
//! stream the file; downloads resume from their `.part` file and are renamed into place once
//! complete. Both report to [`Transfers`], which the UI watches.

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use freeseek_types::wire::{self, FileInfo, Get, TransferError, TransferReply, CHUNK};
use tokio::sync::{watch, Notify};

use crate::index::{unchanged, Access, Index};
use crate::peer::Peer;
use crate::rtc::{Channel, Rtc};
use crate::swarm;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Download,
    Upload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    Connecting,
    /// Waiting for the uploader's slot: our place in its queue.
    Queued(u32),
    Active,
    Done,
    Failed(String),
    Cancelled,
}

#[derive(Debug, Clone)]
pub struct Transfer {
    pub id: u64,
    pub direction: Direction,
    pub peer: String,
    pub name: String,
    pub size: u64,
    pub done: u64,
    pub state: State,
    /// Bytes per second, recently.
    pub speed: u64,
    /// Downloads: how many peers are sending at the moment.
    pub sources: u32,
    /// Downloads: where the file goes, and how to ask for it again.
    pub request: Option<DownloadRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadRequest {
    /// Whose listing named the file; empty if it's known by content alone.
    pub peer: String,
    pub hint: Option<String>,
    /// Others known to have the same content.
    pub also: Vec<String>,
    /// The size is only an upper bound (a link's).
    pub about: bool,
    pub file: FileInfo,
    pub dest: PathBuf,
}

/// Every transfer, for the UI: `changed` ticks whenever one moves.
#[derive(Default)]
pub struct Transfers {
    list: Mutex<Vec<Transfer>>,
    tasks: Mutex<HashMap<u64, tokio::task::AbortHandle>>,
    next: AtomicU64,
    changed: watch::Sender<u64>,
}

impl Transfers {
    pub fn snapshot(&self) -> Vec<Transfer> {
        self.list.lock().expect("lock").clone()
    }

    pub fn watch(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Whether nothing is moving (the rtc-node supervisor updates only then).
    pub fn idle(&self) -> bool {
        self.list.lock().expect("lock").iter().all(|t| !matches!(t.state, State::Active | State::Connecting | State::Queued(_)))
    }

    pub(crate) fn add(&self, t: Transfer) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        self.list.lock().expect("lock").push(Transfer { id, ..t });
        self.changed.send_modify(|n| *n += 1);
        id
    }

    pub(crate) fn update(&self, id: u64, f: impl FnOnce(&mut Transfer)) {
        if let Some(t) = self.list.lock().expect("lock").iter_mut().find(|t| t.id == id) {
            f(t);
        }
        self.changed.send_modify(|n| *n += 1);
    }

    pub(crate) fn remove(&self, id: u64) {
        self.list.lock().expect("lock").retain(|t| t.id != id);
        self.changed.send_modify(|n| *n += 1);
    }

    /// Stops a transfer; a download keeps its `.part` file for a later retry.
    pub fn cancel(&self, id: u64) {
        if let Some(task) = self.tasks.lock().expect("lock").remove(&id) {
            task.abort();
        }
        self.update(id, |t| {
            if !matches!(t.state, State::Done) {
                t.state = State::Cancelled;
                t.speed = 0;
            }
        });
    }

    /// Forgets finished, failed and cancelled transfers.
    pub fn clear_finished(&self) {
        self.list.lock().expect("lock").retain(|t| matches!(t.state, State::Active | State::Connecting | State::Queued(_)));
        self.changed.send_modify(|n| *n += 1);
    }
}

/// Measures speed over the last second or so.
pub(crate) struct Meter {
    since: Instant,
    bytes: u64,
}

impl Meter {
    pub(crate) fn new() -> Self {
        Meter { since: Instant::now(), bytes: 0 }
    }

    /// Adds `n` bytes; returns the speed once a second has passed.
    pub(crate) fn add(&mut self, n: u64) -> Option<u64> {
        self.bytes += n;
        let elapsed = self.since.elapsed();
        (elapsed >= Duration::from_secs(1)).then(|| {
            let speed = (self.bytes as f64 / elapsed.as_secs_f64()) as u64;
            *self = Meter::new();
            speed
        })
    }
}

/// The upload queue: `slots` at a time, the rest wait their turn in order.
pub struct Uploads {
    slots: usize,
    state: Mutex<(usize, VecDeque<u64>)>,
    moved: Notify,
    next: AtomicU64,
}

impl Uploads {
    pub fn new(slots: usize) -> Self {
        Uploads { slots: slots.max(1), state: Mutex::new((0, VecDeque::new())), moved: Notify::new(), next: AtomicU64::new(0) }
    }

    /// Free slots and waiting uploads, for search results.
    pub fn load(&self) -> (u32, u32) {
        let state = self.state.lock().expect("lock");
        ((self.slots - state.0.min(self.slots)) as u32, state.1.len() as u32)
    }

    /// Waits for a slot, telling `position` our place whenever it changes. The slot frees when
    /// the returned guard drops; leaving early (the future dropped) leaves the queue.
    pub(crate) async fn slot<'a>(self: &Arc<Self>, mut position: impl FnMut(u32) -> futures_util::future::BoxFuture<'a, ()>) -> SlotGuard {
        let ticket = self.next.fetch_add(1, Ordering::Relaxed);
        self.state.lock().expect("lock").1.push_back(ticket);
        let mut leave = Leave { uploads: self.clone(), ticket, taken: false };
        let mut told = None;
        loop {
            let notified = self.moved.notified();
            let place = {
                let mut state = self.state.lock().expect("lock");
                let place = state.1.iter().position(|t| *t == ticket).expect("we're queued") as u32;
                if place == 0 && state.0 < self.slots {
                    state.0 += 1;
                    state.1.pop_front();
                    None
                } else {
                    Some(place)
                }
            };
            let Some(place) = place else { break };
            if told != Some(place) {
                position(place).await;
                told = Some(place);
            }
            notified.await;
        }
        leave.taken = true;
        self.moved.notify_waiters();
        SlotGuard(self.clone())
    }
}

struct Leave {
    uploads: Arc<Uploads>,
    ticket: u64,
    taken: bool,
}

impl Drop for Leave {
    fn drop(&mut self) {
        if !self.taken {
            self.uploads.state.lock().expect("lock").1.retain(|t| *t != self.ticket);
            self.uploads.moved.notify_waiters();
        }
    }
}

pub(crate) struct SlotGuard(Arc<Uploads>);

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.0.state.lock().expect("lock").0 -= 1;
        self.0.moved.notify_waiters();
    }
}

/// Serves one transfer channel: one `Get`, then the file.
pub async fn upload(mut ch: Channel, index: Arc<Index>, access: Access, uploads: Arc<Uploads>, transfers: Arc<Transfers>) -> Result<()> {
    let request = ch.recv().await?.ok_or_else(|| anyhow!("closed before asking"))?;
    let Get { file, offset } = wire::decode(&request)?;
    let refuse = |e: TransferError| wire::encode(&TransferReply::Error(e));
    let resolved = tokio::task::spawn_blocking({
        let index = index.clone();
        // Whether everyone may have it goes along: a downloader may pass on only that.
        move || Ok::<_, crate::index::Error>(index.resolve(file, access)?.zip(Some(index.resolve(file, Access::PUBLIC)?.is_none())))
    })
    .await??;
    let Some(((path, size, mtime), restricted)) = resolved else {
        ch.send(&refuse(TransferError::NotFound)).await?;
        return ch.close().await;
    };
    if !unchanged(&path, size, mtime) {
        ch.send(&refuse(TransferError::Changed)).await?;
        return ch.close().await;
    }
    if offset > size {
        ch.send(&refuse(TransferError::BadOffset)).await?;
        return ch.close().await;
    }
    let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let id = transfers.add(Transfer {
        id: 0,
        direction: Direction::Upload,
        peer: ch.peer.clone(),
        name,
        size,
        done: offset,
        state: State::Connecting,
        speed: 0,
        sources: 0,
        request: None,
    });
    let result = async {
        let ch = &ch;
        let shared = transfers.clone();
        let _slot = uploads
            .slot(|position| {
                shared.update(id, |t| t.state = State::Queued(position));
                let msg = wire::encode(&TransferReply::Queued { position });
                let send = async move { ch.send(&msg).await };
                // A queued peer that went away only shows when we write: fine, it's dropped then.
                Box::pin(async move {
                    let _ = send.await;
                })
            })
            .await;
        transfers.update(id, |t| t.state = State::Active);
        ch.send(&wire::encode_with(&TransferReply::Start { size }, &restricted)).await?;
        let mut file = std::fs::File::open(&path)?;
        file.seek(SeekFrom::Start(offset))?;
        let (mut sent, mut meter, mut buf) = (offset, Meter::new(), vec![0u8; CHUNK]);
        while sent < size {
            let want = CHUNK.min((size - sent) as usize);
            file.read_exact(&mut buf[..want])?;
            ch.send(&buf[..want]).await?;
            sent += want as u64;
            let speed = meter.add(want as u64);
            transfers.update(id, |t| {
                t.done = sent;
                if let Some(s) = speed {
                    t.speed = s;
                }
            });
        }
        ch.close().await
    }
    .await;
    transfers.update(id, |t| {
        t.speed = 0;
        t.state = match &result {
            Ok(()) => State::Done,
            Err(e) => State::Failed(e.to_string()),
        }
    });
    result
}

/// Where a download writes until it's complete.
pub fn part_path(dest: &Path) -> PathBuf {
    let mut name = dest.file_name().unwrap_or_default().to_os_string();
    name.push(".part");
    dest.with_file_name(name)
}

/// Starts downloading `request` in the background; returns its transfer id.
pub fn download(peer: &Arc<Peer>, request: DownloadRequest) -> u64 {
    let transfers = peer.transfers.clone();
    let id = transfers.add(Transfer {
        id: 0,
        direction: Direction::Download,
        peer: request.peer.clone(),
        name: request.file.name.clone(),
        size: request.file.size,
        done: 0,
        state: State::Connecting,
        speed: 0,
        sources: 0,
        request: Some(request.clone()),
    });
    let (peer, shared) = (peer.clone(), transfers.clone());
    let task = tokio::spawn(async move {
        // Known by content: from everyone who has it. Else from this one peer.
        let fetch = async || match request.file.cid {
            Some(cid) => swarm::fetch(&peer, id, &request, cid).await,
            None => fetch(&peer, id, &request).await,
        };
        // A connection that drops mid-transfer (the network changed, a relay went away) is
        // worth a few more tries, each resuming from the .part file; a refusal isn't.
        let mut result = fetch().await;
        for wait in RETRIES {
            let Err(Fail::Retry(e)) = &result else { break };
            tracing::info!(error = %e, "download broke off; trying again in {wait:?}");
            shared.update(id, |t| (t.state, t.speed) = (State::Connecting, 0));
            tokio::time::sleep(wait).await;
            result = fetch().await;
        }
        shared.update(id, |t| {
            (t.speed, t.sources) = (0, 0);
            t.state = match result {
                Ok(()) => State::Done,
                Err(Fail::Retry(e) | Fail::Final(e)) => State::Failed(format!("{e:#}")),
            }
        });
        shared.tasks.lock().expect("lock").remove(&id);
    });
    transfers.tasks.lock().expect("lock").insert(id, task.abort_handle());
    id
}

/// Asks for a failed or cancelled download again (it resumes from its `.part` file).
pub fn retry(peer: &Arc<Peer>, id: u64) -> Option<u64> {
    let request = peer.transfers.snapshot().into_iter().find(|t| t.id == id)?.request?;
    peer.transfers.remove(id);
    Some(download(peer, request))
}

/// Waits before each retry of a download that broke off.
pub(crate) const RETRIES: [Duration; 3] = [Duration::from_secs(2), Duration::from_secs(5), Duration::from_secs(15)];

/// Why a download stopped: worth another try, or not.
pub(crate) enum Fail {
    Retry(anyhow::Error),
    Final(anyhow::Error),
}

impl<E: Into<anyhow::Error>> From<E> for Fail {
    fn from(e: E) -> Self {
        Fail::Retry(e.into())
    }
}

macro_rules! refuse {
    ($($arg:tt)*) => {
        return Err(Fail::Final(anyhow!($($arg)*)))
    };
}

async fn fetch(peer: &Arc<Peer>, id: u64, request: &DownloadRequest) -> std::result::Result<(), Fail> {
    let (rtc, transfers): (&Rtc, &Transfers) = (&peer.rtc, &peer.transfers);
    let size = request.file.size;
    if std::fs::metadata(&request.dest).is_ok_and(|m| m.len() == size) {
        transfers.update(id, |t| t.done = size);
        return Ok(()); // already here
    }
    if let Some(parent) = request.dest.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let part = part_path(&request.dest);
    let mut offset = std::fs::metadata(&part).map_or(0, |m| m.len());
    if offset > size {
        offset = 0; // not this file's beginning
    }
    let mut out = std::fs::OpenOptions::new().create(true).write(true).truncate(false).open(&part)?;
    out.set_len(offset)?;
    out.seek(SeekFrom::Start(offset))?;
    transfers.update(id, |t| t.done = offset);

    let mut ch = rtc.open(&request.peer, wire::TRANSFER, request.hint.as_deref()).await?;
    ch.send(&wire::encode(&Get { file: request.file.id, offset })).await?;
    // An uploader that doesn't say may be sharing with buddies only.
    let restricted = loop {
        let reply = ch.recv().await?.ok_or_else(|| anyhow!("the uploader closed the transfer"))?;
        let (reply, restricted) = wire::decode_with::<TransferReply, bool>(&reply)?;
        match reply {
            TransferReply::Queued { position } => transfers.update(id, |t| t.state = State::Queued(position)),
            TransferReply::Start { size: theirs } if theirs != size => refuse!("the file changed: {theirs} bytes, not {size}"),
            TransferReply::Start { .. } => break restricted.unwrap_or(true),
            TransferReply::Error(e) => refuse!("the uploader refused: {e:?}"),
        }
    };
    transfers.update(id, |t| t.state = State::Active);
    let (mut got, mut meter) = (offset, Meter::new());
    while got < size {
        let chunk = ch.recv().await?.ok_or_else(|| anyhow!("the transfer ended at {got} of {size} bytes"))?;
        if got + chunk.len() as u64 > size {
            refuse!("the uploader sent more than {size} bytes");
        }
        out.write_all(&chunk)?;
        got += chunk.len() as u64;
        let speed = meter.add(chunk.len() as u64);
        transfers.update(id, |t| {
            t.done = got;
            if let Some(s) = speed {
                t.speed = s;
            }
        });
    }
    let _ = ch.close().await;
    out.sync_all()?;
    drop(out);
    std::fs::rename(&part, &request.dest)?;
    if !restricted {
        swarm::provide_unhashed(peer, &request.dest);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn uploads_wait_their_turn() {
        let uploads = Arc::new(Uploads::new(1));
        let first = uploads.slot(|_| Box::pin(async {})).await;
        assert_eq!(uploads.load(), (0, 0));
        let positions = Arc::new(Mutex::new(Vec::new()));
        let (u, p) = (uploads.clone(), positions.clone());
        let second = tokio::spawn(async move {
            let _slot = u
                .slot(move |pos| {
                    p.lock().unwrap().push(pos);
                    Box::pin(async {})
                })
                .await;
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(uploads.load(), (0, 1));
        drop(first);
        second.await.unwrap();
        assert_eq!(*positions.lock().unwrap(), [0]);
        assert_eq!(uploads.load(), (1, 0));
    }

    #[test]
    fn part_files_sit_beside_their_destination() {
        assert_eq!(part_path(Path::new("/d/song.flac")), Path::new("/d/song.flac.part"));
    }
}
