//! Files by content, from everyone who has them. A download that knows its content id
//! ([`crate::dag`]) takes blocks from several peers at once, checks each against its hash as it
//! arrives, and passes on what it has while it still runs; finished downloads are passed on for
//! as long as they stay where they are ([`Index::provide`]).
//!
//! Peers are the ones whose listings named the file, and whoever answers a signed "who has"
//! flooded on [`WHO_TOPIC`]. What came from a share for buddies is never asked about or passed on.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use freeseek_types::WHO_DOMAIN;
use freeseek_types::wire::{self, BLOCKS, Blocks, BlocksReply, BlocksRequest, Cid, Codec, LEAVES, MAX_WHO, PAGE, PROVIDERS, Providers, SignedWho, TURN, WHO_TOPIC, Who};
use tokio::sync::{Notify, OnceCell, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

use crate::dag::{self, BLOCK, Dag, Hash};
use crate::index::{Access, Held};
use crate::peer::{Peer, now, random_id};
use crate::rtc::Channel;
use crate::transfer::{Direction, DownloadRequest, Fail, Meter, RETRIES, State, Transfer};

/// Peers one download takes blocks from at once.
const MAX_SOURCES: usize = 8;
/// More that it keeps in reserve.
const MAX_WAITING: usize = 32;
/// A block asked of one peer this long ago may be asked of another, too.
const SLOW: Duration = Duration::from_secs(10);
/// How often to ask a peer that is still downloading what it got since.
const REFRESH: Duration = Duration::from_secs(5);
/// How long such a peer may have nothing for us.
const PATIENCE: Duration = Duration::from_secs(120);
/// How long a download without any source waits for one.
const FIND: Duration = Duration::from_secs(15);
/// "Who has" queries: at most this often (peers answer 20 a minute), and again for the same
/// content this much later.
const ASK_EVERY: Duration = Duration::from_secs(5);
const ASK_AGAIN: Duration = Duration::from_secs(60);
/// How long a peer that asks for a file we've just begun waits for us to know what it's made of.
const PREPARE: Duration = Duration::from_secs(10);
/// Longest wait for an answer, and for one block.
const ANSWER: Duration = Duration::from_secs(30);
const BLOCK_TIME: Duration = Duration::from_secs(60);

/// Who to tell about peers that have some content, and when we last asked for it.
struct Wanted {
    tell: mpsc::UnboundedSender<String>,
    asked: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct Swarm {
    /// Downloads under way, to pass on what they have.
    active: Mutex<HashMap<Cid, Weak<Partial>>>,
    wanted: Mutex<Vec<(Cid, Wanted)>>,
    new_wanted: Notify,
    /// Our recent queries, to make sense of answers.
    queries: Mutex<VecDeque<(u64, Vec<Cid>)>>,
}

/// A peer sent something that can't be true: it isn't asked again.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Lied(String);

macro_rules! lied {
    ($($arg:tt)*) => {
        Fail::Final(Lied(format!($($arg)*)).into())
    };
}

/// What a file is made of, checked against its content id.
struct Layout {
    leaves: Vec<Hash>,
}

#[derive(Default)]
struct Progress {
    have: Vec<bool>,
    /// When each missing block was last asked for.
    asked: Vec<Option<Instant>>,
    missing: usize,
}

#[derive(Clone, Copy, PartialEq)]
enum Source {
    Connecting,
    Queued(u32),
    Active,
}

/// A download by content under way.
struct Partial {
    cid: Cid,
    /// Taken once the file is complete.
    file: Mutex<Option<File>>,
    layout: OnceCell<Layout>,
    size: AtomicU64,
    progress: Mutex<Progress>,
    /// A source shares it with buddies only.
    restricted: AtomicBool,
    /// A source has said whether it does, or couldn't be reached to say.
    contacted: AtomicBool,
    sources: Mutex<HashMap<String, Source>>,
    meter: Mutex<Meter>,
    /// Ticks when a block arrives, or one asked for didn't.
    changed: watch::Sender<u64>,
}

impl Partial {
    fn new(cid: Cid, file: File) -> Partial {
        Partial {
            cid,
            file: Mutex::new(Some(file)),
            layout: OnceCell::new(),
            size: AtomicU64::new(0),
            progress: Mutex::default(),
            restricted: AtomicBool::new(false),
            contacted: AtomicBool::new(false),
            sources: Mutex::default(),
            meter: Mutex::new(Meter::new()),
            changed: watch::channel(0).0,
        }
    }

    fn tick(&self) {
        self.changed.send_modify(|n| *n += 1);
    }

    fn complete(&self) -> bool {
        self.layout.initialized() && self.progress.lock().expect("lock").missing == 0
    }

    fn size(&self) -> u64 {
        self.size.load(Ordering::Relaxed)
    }

    /// Bytes we have.
    fn done(&self) -> u64 {
        let progress = self.progress.lock().expect("lock");
        progress.have.iter().enumerate().filter(|(_, have)| **have).map(|(i, _)| dag::leaf_len(self.size(), i as u64) as u64).sum()
    }

    /// Takes on the layout: finds the blocks the file already holds from an earlier try (or
    /// another peer), whatever wrote them. Blocks.
    fn resume(&self, layout: &Layout, size: u64) -> std::io::Result<()> {
        let mut have = vec![false; layout.leaves.len()];
        if let Some(file) = self.file.lock().expect("lock").as_mut() {
            let mut left = file.metadata()?.len();
            file.seek(SeekFrom::Start(0))?;
            let mut block = Vec::with_capacity(BLOCK);
            for (i, leaf) in layout.leaves.iter().enumerate() {
                let len = dag::leaf_len(size, i as u64);
                if left < len as u64 {
                    break;
                }
                block.clear();
                Read::by_ref(file).take(len as u64).read_to_end(&mut block)?;
                left -= len as u64;
                have[i] = dag::hash(&block) == *leaf;
            }
        }
        self.size.store(size, Ordering::Relaxed);
        let missing = have.iter().filter(|h| !**h).count();
        *self.progress.lock().expect("lock") = Progress { asked: vec![None; have.len()], have, missing };
        Ok(())
    }

    fn wants(&self, i: usize, p: &Progress, blocks: &Blocks) -> bool {
        !p.have[i] && blocks.has(i) && p.asked[i].is_none_or(|t| t.elapsed() >= SLOW)
    }

    fn wants_any(&self, blocks: &Blocks) -> bool {
        let p = self.progress.lock().expect("lock");
        (0..p.have.len()).any(|i| self.wants(i, &p, blocks))
    }

    /// Picks up to [`TURN`] blocks to ask a peer that has `blocks` for: a run from a random
    /// place, so that peers downloading the same file soon have different parts to swap.
    fn pick(self: &Arc<Self>, blocks: &Blocks) -> Picked {
        let mut p = self.progress.lock().expect("lock");
        let n = p.have.len();
        let start = (random_id() % n.max(1) as u64) as usize;
        let picked: Vec<u32> = (0..n).map(|i| (start + i) % n).filter(|&i| self.wants(i, &p, blocks)).take(TURN).map(|i| i as u32).collect();
        for &i in &picked {
            p.asked[i as usize] = Some(Instant::now());
        }
        Picked { partial: self.clone(), blocks: picked.into() }
    }

    /// Checks block `i` and writes it down; its length, or `None` if we had it by now.
    fn put(&self, i: u32, data: &[u8]) -> Result<Option<usize>, Fail> {
        let layout = self.layout.get().expect("picked from it");
        if dag::hash(data) != layout.leaves[i as usize] {
            return Err(lied!("the peer sent a block that doesn't match its hash"));
        }
        {
            // The file's lock first and held throughout: nobody reads a block before it's there.
            let mut file = self.file.lock().expect("lock");
            let Some(file) = file.as_mut() else { return Ok(None) };
            if self.progress.lock().expect("lock").have[i as usize] {
                return Ok(None);
            }
            file.seek(SeekFrom::Start(u64::from(i) * BLOCK as u64))?;
            file.write_all(data)?;
            if self.cid.codec == Codec::Raw {
                self.size.store(data.len() as u64, Ordering::Relaxed); // the hash vouches for it
            }
            let mut p = self.progress.lock().expect("lock");
            p.have[i as usize] = true;
            p.missing -= 1;
        }
        self.tick();
        Ok(Some(data.len()))
    }

    /// Block `i` as we have it, for another peer. Blocks.
    fn read(&self, i: u32) -> Result<Vec<u8>> {
        let mut file = self.file.lock().expect("lock");
        let file = file.as_mut().ok_or_else(|| anyhow!("the download just finished"))?;
        if !self.progress.lock().expect("lock").have.get(i as usize).is_some_and(|h| *h) {
            bail!("we don't have block {i} yet");
        }
        read_block(file, self.size(), i)
    }
}

fn read_block(file: &mut File, size: u64, i: u32) -> Result<Vec<u8>> {
    let mut block = vec![0; dag::leaf_len(size, u64::from(i))];
    file.seek(SeekFrom::Start(u64::from(i) * BLOCK as u64))?;
    file.read_exact(&mut block)?;
    Ok(block)
}

/// Blocks asked of a peer; those that didn't come are free for others when this drops.
struct Picked {
    partial: Arc<Partial>,
    blocks: VecDeque<u32>,
}

impl Drop for Picked {
    fn drop(&mut self) {
        if self.blocks.is_empty() {
            return;
        }
        {
            let mut p = self.partial.progress.lock().expect("lock");
            for &i in &self.blocks {
                p.asked[i as usize] = None;
            }
        }
        self.partial.tick();
    }
}

/// Lists a download as under way for as long as it is.
struct Listed<'a>(&'a Peer, Arc<Partial>);

impl Drop for Listed<'_> {
    fn drop(&mut self) {
        let mut active = self.0.swarm.active.lock().expect("lock");
        if active.get(&self.1.cid).is_some_and(|p| p.as_ptr() == Arc::as_ptr(&self.1)) {
            active.remove(&self.1.cid);
        }
    }
}

/// Where a download by content writes until it's complete. Not the `.part` of a download from
/// one peer: that one grows from the start, this one has holes.
pub fn parts_path(dest: &Path) -> PathBuf {
    let mut name = dest.file_name().unwrap_or_default().to_os_string();
    name.push(".parts");
    dest.with_file_name(name)
}

/// Hashes `path` as it is now. Blocks.
fn hash_file(path: &Path) -> Option<Dag> {
    let meta = std::fs::metadata(path).ok()?;
    crate::hash::file(path, meta.len(), crate::index::mtime_secs(&meta) as u64, || true)
}

/// Remembers a finished download, to pass it on.
async fn provide(peer: &Arc<Peer>, dag: Dag, dest: PathBuf) {
    if !peer.settings.reprovide.load(Ordering::Relaxed) {
        return;
    }
    let index = peer.index.clone();
    let stored = tokio::task::spawn_blocking(move || {
        // A long scan keeps the index busy; it ends.
        let mut stored = index.provide(&dag, &dest);
        for _ in 0..10 {
            if stored.is_ok() {
                break;
            }
            std::thread::sleep(Duration::from_secs(1));
            stored = index.provide(&dag, &dest);
        }
        stored
    })
    .await;
    if let Ok(Err(e)) = stored {
        tracing::warn!(error = %e, "a finished download won't be passed on");
    }
}

/// Hashes a download that came without a content id, in the background, and passes it on.
pub(crate) fn provide_unhashed(peer: &Arc<Peer>, dest: &Path) {
    if !peer.settings.reprovide.load(Ordering::Relaxed) {
        return;
    }
    let (peer, dest) = (peer.clone(), dest.to_owned());
    tokio::spawn(async move {
        let path = dest.clone();
        if let Ok(Some(dag)) = tokio::task::spawn_blocking(move || hash_file(&path)).await {
            provide(&peer, dag, dest).await;
        }
    });
}

/// Downloads the file with content `cid` for transfer `id`, from everyone who has it.
pub(crate) async fn fetch(peer: &Arc<Peer>, id: u64, request: &DownloadRequest, cid: Cid) -> Result<(), Fail> {
    let transfers = &peer.transfers;
    if std::fs::metadata(&request.dest).is_ok_and(|m| request.about || m.len() == request.file.size) {
        let dest = request.dest.clone();
        if tokio::task::spawn_blocking(move || hash_file(&dest)).await?.is_some_and(|d| d.root == cid) {
            transfers.update(id, |t| t.done = t.size);
            return Ok(()); // already here
        }
    }
    if let Some(parent) = request.dest.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let parts = parts_path(&request.dest);
    let part = crate::transfer::part_path(&request.dest);
    if !parts.exists() && part.exists() {
        std::fs::rename(&part, &parts)?; // begun before the file had an id
    }
    let file = std::fs::OpenOptions::new().create(true).read(true).write(true).truncate(false).open(&parts)?;
    let partial = Arc::new(Partial::new(cid, file));
    peer.swarm.active.lock().expect("lock").insert(cid, Arc::downgrade(&partial));
    let listed = Listed(peer, partial.clone());

    let mut waiting: VecDeque<(String, Option<String>)> = VecDeque::new();
    if !request.peer.is_empty() {
        waiting.push_back((request.peer.clone(), request.hint.clone()));
    }
    waiting.extend(request.also.iter().map(|p| (p.clone(), None)));
    let mut busy: HashSet<String> = waiting.iter().map(|(p, _)| p.clone()).collect();
    let mut bad: HashSet<String> = HashSet::new();
    let mut found: Option<mpsc::UnboundedReceiver<String>> = None;
    let mut workers = JoinSet::new();
    let mut changed = partial.changed.subscribe();
    // Without a source, we give up then.
    let mut give_up = Instant::now() + FIND;
    let mut why = anyhow!("nobody online has this file");
    while !partial.complete() {
        while workers.len() < MAX_SOURCES
            && let Some((from, hint)) = waiting.pop_front()
        {
            let (peer, partial, request) = (peer.clone(), partial.clone(), request.clone());
            workers.spawn(async move {
                let result = take_blocks(&peer, id, &partial, &request, &from, hint.as_deref()).await;
                partial.sources.lock().expect("lock").remove(&from);
                show(&peer, id, &partial);
                (from, result)
            });
        }
        // Others are asked for once we know the file is for everyone; if nobody could tell us,
        // asking is all that's left.
        let ask = partial.contacted.load(Ordering::Relaxed) || workers.is_empty();
        if found.is_none() && ask && !partial.restricted.load(Ordering::Relaxed) {
            found = Some(peer.find(cid));
            give_up = Instant::now() + FIND;
        }
        if found.is_none() && workers.is_empty() {
            return Err(Fail::Final(why)); // only for buddies, and none of them has it now
        }
        tokio::select! {
            Some(ended) = workers.join_next() => {
                let (from, result) = ended?;
                busy.remove(&from);
                match result {
                    Ok(()) => {}
                    Err(Fail::Final(e)) => {
                        tracing::info!(peer = %from, error = %e, "not downloading from this peer any more");
                        if e.is::<Lied>() {
                            bad.insert(from);
                        }
                        why = e;
                    }
                    Err(Fail::Retry(e)) => why = e,
                }
                give_up = give_up.max(Instant::now() + FIND / 2);
            }
            Some(from) = async { found.as_mut()?.recv().await }, if found.is_some() => {
                if waiting.len() < MAX_WAITING && !bad.contains(&from) && busy.insert(from.clone()) {
                    waiting.push_back((from, None));
                }
            }
            _ = changed.changed() => {}
            _ = tokio::time::sleep_until(give_up), if workers.is_empty() => return Err(Fail::Final(why)),
        }
    }
    drop(workers); // the rest ask for blocks we have by now
    drop(listed);
    let file = partial.file.lock().expect("lock").take().ok_or_else(|| anyhow!("finished twice"))?;
    let size = partial.size();
    file.set_len(size)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&parts, &request.dest)?;
    transfers.update(id, |t| (t.size, t.done) = (size, size));
    if !partial.restricted.load(Ordering::Relaxed) {
        let leaves = partial.layout.get().expect("complete").leaves.clone();
        provide(peer, Dag::new(leaves, size), request.dest.clone()).await;
    }
    Ok(())
}

/// Shows transfer `id` as its sources are doing.
fn show(peer: &Peer, id: u64, partial: &Partial) {
    let (active, queued) = {
        let sources = partial.sources.lock().expect("lock");
        let queued = sources.values().filter_map(|s| if let Source::Queued(n) = s { Some(*n) } else { None }).min();
        (sources.values().filter(|s| **s == Source::Active).count() as u32, queued)
    };
    peer.transfers.update(id, |t| {
        t.sources = active;
        t.state = match (active, queued) {
            (0, None) => State::Connecting,
            (0, Some(n)) => State::Queued(n),
            _ => State::Active,
        };
        if active == 0 {
            t.speed = 0;
        }
    });
}

/// Takes blocks from one peer until nothing is missing, trying again if the connection breaks.
async fn take_blocks(peer: &Arc<Peer>, id: u64, partial: &Arc<Partial>, request: &DownloadRequest, from: &str, hint: Option<&str>) -> Result<(), Fail> {
    let mut waits = RETRIES.into_iter();
    loop {
        let before = partial.done();
        let result = session(peer, id, partial, request, from, hint).await;
        let Err(Fail::Retry(e)) = result else { return result };
        if partial.done() > before {
            waits = RETRIES.into_iter(); // it was going well
        }
        let Some(wait) = waits.next() else { return Err(Fail::Retry(e)) };
        tracing::info!(peer = %from, error = %e, "a source broke off; trying again in {wait:?}");
        partial.contacted.store(true, Ordering::Relaxed);
        partial.tick();
        partial.sources.lock().expect("lock").insert(from.into(), Source::Connecting);
        show(peer, id, partial);
        tokio::time::sleep(wait).await;
    }
}

pub(crate) async fn hear(ch: &mut Channel, within: Duration) -> Result<Vec<u8>> {
    timeout(within, ch.recv()).await.map_err(|_| anyhow!("the peer stopped answering"))??.ok_or_else(|| anyhow!("the peer closed the transfer"))
}

pub(crate) async fn ask(ch: &mut Channel, request: BlocksRequest) -> Result<BlocksReply> {
    ch.send(&wire::encode(&request)).await?;
    Ok(wire::decode(&hear(ch, ANSWER).await?)?)
}

/// Asks what `ch`'s peer has of the file.
async fn have(ch: &mut Channel, partial: &Partial, request: &DownloadRequest) -> Result<(u64, Blocks), Fail> {
    match ask(ch, BlocksRequest::Have(partial.cid)).await? {
        BlocksReply::Have { size, restricted, blocks } => {
            let fits = if request.about { size <= request.file.size } else { size == request.file.size };
            if !fits || size > dag::MAX_FILE || (partial.cid.codec == Codec::Raw) != (size <= BLOCK as u64) {
                return Err(lied!("the peer's file has another size: {size} bytes"));
            }
            if restricted {
                partial.restricted.store(true, Ordering::Relaxed);
            }
            if !partial.contacted.swap(true, Ordering::Relaxed) {
                partial.tick();
            }
            Ok((size, blocks))
        }
        BlocksReply::NotFound => Err(Fail::Final(anyhow!("the peer doesn't share the file any more"))),
        other => Err(lied!("unexpected answer {other:?}")),
    }
}

/// Gets the leaf hashes from `ch`'s peer; they and the size must lead to the content id.
async fn learn(ch: &mut Channel, partial: &Arc<Partial>, size: u64) -> Result<Layout, Fail> {
    let mut leaves = Vec::new();
    if partial.cid.codec == Codec::Raw {
        leaves.push(partial.cid.hash);
    }
    let count = dag::leaf_count(size) as usize;
    while leaves.len() < count {
        let BlocksReply::Leaves(bytes) = ask(ch, BlocksRequest::Leaves { from: leaves.len() as u32 }).await? else {
            return Err(Fail::Retry(anyhow!("the peer didn't send the file's hashes")));
        };
        let (hashes, rest) = bytes.as_chunks::<32>();
        if hashes.is_empty() || !rest.is_empty() || leaves.len() + hashes.len() > count {
            return Err(lied!("the peer sent broken hashes"));
        }
        leaves.extend_from_slice(hashes);
    }
    let partial = partial.clone();
    tokio::task::spawn_blocking(move || {
        let layout = if partial.cid.codec == Codec::Raw {
            Layout { leaves }
        } else {
            let dag = Dag::new(leaves, size);
            if dag.root != partial.cid {
                return Err(lied!("the peer's hashes are of another file"));
            }
            Layout { leaves: dag.leaves }
        };
        partial.resume(&layout, size)?;
        Ok(layout)
    })
    .await?
}

/// One connection to a source.
async fn session(peer: &Arc<Peer>, id: u64, partial: &Arc<Partial>, request: &DownloadRequest, from: &str, hint: Option<&str>) -> Result<(), Fail> {
    let is = |state: Source| {
        partial.sources.lock().expect("lock").insert(from.into(), state);
        show(peer, id, partial);
    };
    is(Source::Connecting);
    let mut ch = peer.rtc.open(from, BLOCKS, hint).await?;
    let (size, mut blocks) = have(&mut ch, partial, request).await?;
    partial.layout.get_or_try_init(|| learn(&mut ch, partial, size)).await?;
    peer.transfers.update(id, |t| (t.size, t.done) = (partial.size(), partial.done()));
    partial.tick();
    let mut useful = Instant::now();
    let mut changed = partial.changed.subscribe();
    while !partial.complete() {
        changed.borrow_and_update();
        if !partial.wants_any(&blocks) {
            is(Source::Connecting);
            if blocks != Blocks::All && useful.elapsed() > PATIENCE {
                let _ = ch.close().await;
                return Err(Fail::Retry(anyhow!("the peers online don't have all of the file")));
            }
            let refresh = tokio::time::sleep(REFRESH);
            tokio::pin!(refresh);
            loop {
                tokio::select! {
                    _ = &mut refresh => break,
                    _ = changed.changed() => if partial.complete() || partial.wants_any(&blocks) { break },
                }
            }
            if blocks != Blocks::All && !partial.complete() {
                blocks = have(&mut ch, partial, request).await?.1;
            }
            continue;
        }
        useful = Instant::now();
        ch.send(&wire::encode(&BlocksRequest::Turn)).await?;
        loop {
            // No limit: the queue takes as long as it takes.
            let reply = ch.recv().await?.ok_or_else(|| anyhow!("the peer closed the transfer"))?;
            match wire::decode(&reply)? {
                BlocksReply::Queued { position } => is(Source::Queued(position)),
                BlocksReply::Ready => break,
                other => return Err(lied!("unexpected answer {other:?}")),
            }
        }
        is(Source::Active);
        let mut picked = partial.pick(&blocks);
        ch.send(&wire::encode(&BlocksRequest::Want(picked.blocks.iter().copied().collect()))).await?;
        while let Some(&i) = picked.blocks.front() {
            let block = hear(&mut ch, BLOCK_TIME).await?;
            let new = partial.put(i, &block)?;
            picked.blocks.pop_front();
            if let Some(n) = new {
                let speed = partial.meter.lock().expect("lock").add(n as u64);
                peer.transfers.update(id, |t| {
                    t.size = partial.size();
                    t.done += n as u64;
                    if let Some(s) = speed {
                        t.speed = s;
                    }
                });
            }
        }
    }
    let _ = ch.close().await;
    Ok(())
}

/// Where a file we serve by content is.
enum Serving {
    File { held: Held, leaves: Vec<Hash> },
    Partial(Arc<Partial>),
}

impl Serving {
    fn size(&self) -> u64 {
        match self {
            Serving::File { held, .. } => held.size,
            Serving::Partial(p) => p.size(),
        }
    }

    fn leaves(&self) -> &[Hash] {
        match self {
            Serving::File { leaves, .. } => leaves,
            Serving::Partial(p) => &p.layout.get().expect("served only with one").leaves,
        }
    }

    fn have(&self) -> BlocksReply {
        let (restricted, blocks) = match self {
            Serving::File { held, .. } => (held.restricted, Blocks::All),
            Serving::Partial(p) => (false, Blocks::of(&p.progress.lock().expect("lock").have)),
        };
        BlocksReply::Have { size: self.size(), restricted, blocks }
    }

    /// Block `i`; an error if it isn't what its hash says any more. Blocks.
    fn read(&self, i: u32) -> Result<Vec<u8>> {
        let block = match self {
            Serving::File { held, .. } => read_block(&mut File::open(&held.path)?, held.size, i)?,
            Serving::Partial(p) => p.read(i)?,
        };
        if self.leaves().get(i as usize) != Some(&dag::hash(&block)) {
            bail!("block {i} changed on disk");
        }
        Ok(block)
    }
}

/// An upload's row in [`Transfers`](crate::transfer::Transfers); it's there from the first turn on.
struct Row<'a> {
    peer: &'a Peer,
    id: OnceLock<u64>,
    sent: AtomicU64,
}

impl Drop for Row<'_> {
    fn drop(&mut self) {
        let Some(&id) = self.id.get() else { return };
        if self.sent.load(Ordering::Relaxed) == 0 {
            return self.peer.transfers.remove(id); // it found others first
        }
        // However it ended: the peer took what it wanted from us.
        self.peer.transfers.update(id, |t| (t.state, t.speed) = (State::Done, 0));
    }
}

impl Peer {
    /// What we'd serve of `cid` to someone with `access`. Blocks.
    fn serving(&self, cid: &Cid, access: Access) -> Result<Option<Serving>> {
        let pass_on = self.settings.reprovide.load(Ordering::Relaxed);
        let mut held = self.index.held(cid, access)?;
        if pass_on && held.as_ref().is_none_or(|h| h.restricted) {
            held = self.index.provided(cid)?.or(held);
        }
        if let Some(held) = held
            && let Some(leaves) = self.index.leaves(cid)?
        {
            return Ok(Some(Serving::File { held, leaves: leaves.as_chunks::<32>().0.to_vec() }));
        }
        let partial = self.swarm.active.lock().expect("lock").get(cid).and_then(Weak::upgrade);
        let known = |p: &Arc<Partial>| pass_on && !p.restricted.load(Ordering::Relaxed) && p.layout.initialized() && p.file.lock().expect("lock").is_some();
        Ok(partial.filter(known).map(Serving::Partial))
    }

    /// A download of `cid` that doesn't know yet what the file is made of, but will pass it on.
    fn preparing(&self, cid: &Cid) -> Option<Arc<Partial>> {
        let partial = self.swarm.active.lock().expect("lock").get(cid)?.upgrade()?;
        let will = self.settings.reprovide.load(Ordering::Relaxed) && partial.contacted.load(Ordering::Relaxed) && !partial.restricted.load(Ordering::Relaxed);
        (will && !partial.layout.initialized()).then_some(partial)
    }

    /// Answers one [`BLOCKS`] channel.
    pub(crate) async fn serve_blocks(self: Arc<Self>, mut ch: Channel) -> Result<()> {
        let mut now: Option<(Cid, Arc<Serving>)> = None;
        let row = Row { peer: &self, id: OnceLock::new(), sent: AtomicU64::new(0) };
        let mut meter = Meter::new();
        while let Some(request) = timeout(PATIENCE, ch.recv()).await?? {
            match (wire::decode(&request)?, &now) {
                (BlocksRequest::Have(cid), _) => {
                    // Looked up each time: shares, buddies and the switch may have changed.
                    let access = self.access(&ch.peer);
                    let look = async || {
                        let peer = self.clone();
                        tokio::task::spawn_blocking(move || peer.serving(&cid, access)).await?
                    };
                    let mut serving = look().await?;
                    if serving.is_none()
                        && let Some(partial) = self.preparing(&cid)
                    {
                        let mut changed = partial.changed.subscribe();
                        let _ = timeout(PREPARE, changed.wait_for(|_| partial.layout.initialized())).await;
                        serving = look().await?;
                    }
                    // Whoever wants it from us soon has some of it, for us if we're still at it.
                    self.tell(&ch.peer, |wanted| *wanted == cid);
                    let reply = serving.as_ref().map_or(BlocksReply::NotFound, Serving::have);
                    now = serving.map(|s| (cid, Arc::new(s)));
                    ch.send(&wire::encode(&reply)).await?;
                }
                (BlocksRequest::Leaves { from }, Some((_, serving))) => {
                    let leaves = serving.leaves();
                    let from = (from as usize).min(leaves.len());
                    let bytes = leaves[from..leaves.len().min(from + LEAVES)].as_flattened().to_vec();
                    ch.send(&wire::encode(&BlocksReply::Leaves(bytes))).await?;
                }
                (BlocksRequest::Turn, Some((cid, serving))) => {
                    let id = *row.id.get_or_init(|| self.uploading(&ch.peer, cid, serving));
                    let _slot = {
                        let ch = &ch;
                        self.uploads
                            .slot(|position| {
                                self.transfers.update(id, |t| t.state = State::Queued(position));
                                let msg = wire::encode(&BlocksReply::Queued { position });
                                Box::pin(async move {
                                    let _ = ch.send(&msg).await; // gone: we notice at Ready
                                })
                            })
                            .await
                    };
                    self.transfers.update(id, |t| t.state = State::Active);
                    ch.send(&wire::encode(&BlocksReply::Ready)).await?;
                    let BlocksRequest::Want(blocks) = wire::decode(&hear(&mut ch, SLOW).await?)? else { bail!("a turn, but nothing wanted") };
                    if blocks.len() > TURN {
                        bail!("{} blocks wanted in one turn", blocks.len());
                    }
                    for i in blocks {
                        let from = serving.clone();
                        let block = match tokio::task::spawn_blocking(move || from.read(i)).await? {
                            Ok(block) => block,
                            Err(e) => {
                                if let Serving::File { .. } = **serving {
                                    tracing::warn!(cid = %dag::format(cid), error = %e, "a shared file isn't what it was");
                                    let (index, cid) = (self.index.clone(), *cid);
                                    tokio::task::spawn_blocking(move || index.forget_hash(&cid)).await??;
                                }
                                return Err(e);
                            }
                        };
                        // A peer that stops reading mustn't keep the slot.
                        timeout(BLOCK_TIME, ch.send(&block)).await??;
                        let sent = row.sent.fetch_add(block.len() as u64, Ordering::Relaxed) + block.len() as u64;
                        let speed = meter.add(block.len() as u64);
                        self.transfers.update(id, |t| {
                            t.done = sent.min(t.size);
                            if let Some(s) = speed {
                                t.speed = s;
                            }
                        });
                    }
                }
                (BlocksRequest::Nodes(cids), _) => {
                    if cids.len() > PAGE as usize {
                        bail!("{} nodes wanted at once", cids.len());
                    }
                    let (peer, access) = (self.clone(), self.access(&ch.peer));
                    let reply = tokio::task::spawn_blocking(move || peer.nodes(&cids, access)).await??;
                    ch.send(&wire::encode(&reply)).await?;
                }
                (other, _) => bail!("{other:?} out of turn"),
            }
        }
        ch.close().await
    }

    /// Folder nodes, as many as fit a message. Blocks.
    pub(crate) fn nodes(&self, cids: &[Cid], access: Access) -> Result<BlocksReply> {
        let pass_on = self.settings.reprovide.load(Ordering::Relaxed);
        let (mut nodes, mut bytes, mut only_buddies) = (Vec::new(), 0, false);
        for cid in cids {
            let node = self.index.node(cid, access, pass_on)?.map(|(block, restricted)| {
                bytes += block.len();
                only_buddies |= restricted;
                block
            });
            nodes.push(node);
            if bytes > dag::MAX_NODE {
                break;
            }
        }
        Ok(BlocksReply::Nodes { nodes, restricted: only_buddies })
    }

    fn uploading(&self, to: &str, cid: &Cid, serving: &Serving) -> u64 {
        let name = match serving {
            Serving::File { held, .. } => held.path.file_name().map(|n| n.to_string_lossy().into_owned()),
            Serving::Partial(_) => {
                let list = self.transfers.snapshot();
                list.into_iter().find(|t| t.request.as_ref().is_some_and(|r| r.file.cid == Some(*cid))).map(|t| t.name)
            }
        };
        self.transfers.add(Transfer {
            id: 0,
            direction: Direction::Upload,
            peer: to.into(),
            name: name.unwrap_or_else(|| dag::format(cid)),
            size: serving.size(),
            done: 0,
            state: State::Connecting,
            speed: 0,
            sources: 0,
            request: None,
        })
    }

    /// Peers that have (some of) `cid`, as they answer; asked again and again until the receiver
    /// is dropped.
    pub(crate) fn find(&self, cid: Cid) -> mpsc::UnboundedReceiver<String> {
        let (tell, found) = mpsc::unbounded_channel();
        self.swarm.wanted.lock().expect("lock").push((cid, Wanted { tell, asked: None }));
        self.swarm.new_wanted.notify_one();
        found
    }

    /// Tells the downloads of what `has` picks that `peer` has it.
    fn tell(&self, peer: &str, has: impl Fn(&Cid) -> bool) {
        for (_, w) in self.swarm.wanted.lock().expect("lock").iter().filter(|(cid, _)| has(cid)) {
            let _ = w.tell.send(peer.to_owned());
        }
    }

    /// Floods "who has" queries for what [`Peer::find`] wants, many ids in each.
    pub(crate) async fn ask_around(self: Arc<Self>) {
        let closed = self.rtc.closed();
        tokio::pin!(closed);
        loop {
            let cids = {
                let mut wanted = self.swarm.wanted.lock().expect("lock");
                wanted.retain(|(_, w)| !w.tell.is_closed());
                // What was never asked for goes first.
                wanted.sort_by_key(|(_, w)| w.asked);
                let mut cids = Vec::new();
                for (cid, w) in wanted.iter_mut().filter(|(_, w)| w.asked.is_none_or(|t| t.elapsed() >= ASK_AGAIN)).take(MAX_WHO) {
                    w.asked = Some(Instant::now());
                    cids.push(*cid);
                }
                cids.sort();
                cids.dedup();
                cids
            };
            let wait = if cids.is_empty() {
                ASK_AGAIN / 4
            } else {
                if let Err(e) = self.ask_who(cids).await {
                    tracing::debug!(error = %e, "asking who has something failed");
                }
                ASK_EVERY
            };
            let asked = Instant::now();
            tokio::select! {
                _ = &mut closed => return,
                _ = tokio::time::sleep(wait) => {}
                _ = self.swarm.new_wanted.notified() => {
                    // More may follow at once (a folder), and small files may be done by then.
                    let soon = Duration::from_millis(300);
                    let next = if wait == ASK_EVERY { (asked + ASK_EVERY).max(Instant::now() + soon) } else { Instant::now() + soon };
                    tokio::time::sleep_until(next).await;
                }
            }
        }
    }

    async fn ask_who(&self, cids: Vec<Cid>) -> Result<()> {
        let who = Who { id: random_id(), cids: cids.clone(), from: self.rtc.peer_id(), hint: self.rtc.hint().borrow().clone(), ts: now() };
        let sig = self.rtc.sign(WHO_DOMAIN, &who.signed_data()).await?;
        {
            let mut queries = self.swarm.queries.lock().expect("lock");
            queries.push_back((who.id, cids));
            if queries.len() > 64 {
                queries.pop_front();
            }
        }
        self.rtc.topic_publish(WHO_TOPIC, &wire::encode(&SignedWho { who, sig })).await
    }

    /// Answers a "who has" heard on the topic, if we have any of it.
    pub(crate) async fn answer_who(self: Arc<Self>, data: &[u8]) -> Result<()> {
        let SignedWho { who, sig } = wire::decode(data)?;
        if who.from == self.rtc.peer_id() {
            return Ok(());
        }
        if who.cids.len() > MAX_WHO {
            bail!("asks for too much at once");
        }
        self.check(WHO_DOMAIN, &who.from, who.ts, &who.signed_data(), &sig)?;
        let (peer, access, cids) = (self.clone(), self.access(&who.from), who.cids);
        let have = tokio::task::spawn_blocking(move || {
            let mut have = Vec::new();
            for (i, cid) in cids.iter().enumerate() {
                let folder = || peer.index.node(cid, access, peer.settings.reprovide.load(Ordering::Relaxed));
                if peer.serving(cid, access)?.is_some() || peer.preparing(cid).is_some() || folder()?.is_some() {
                    have.push(i as u32);
                }
            }
            anyhow::Ok(have)
        })
        .await??;
        if have.is_empty() {
            return Ok(());
        }
        // In the background: reaching the asker can take a while, and others ask meanwhile.
        tokio::spawn(async move {
            let answered = async {
                let ch = self.rtc.open(&who.from, PROVIDERS, Some(who.hint.as_str()).filter(|h| !h.is_empty())).await?;
                ch.send(&wire::encode(&Providers { who: who.id, have })).await?;
                ch.close().await
            };
            if let Err(e) = answered.await {
                tracing::debug!(error = %e, "couldn't say we have something");
            }
        });
        Ok(())
    }

    pub(crate) async fn take_providers(self: Arc<Self>, mut ch: Channel) {
        if let Ok(message) = hear(&mut ch, ANSWER).await
            && let Ok(Providers { who, have }) = wire::decode(&message)
        {
            // Only what we asked for in that query counts.
            let has: HashSet<Cid> = {
                let queries = self.swarm.queries.lock().expect("lock");
                let cids = queries.iter().find(|(id, _)| *id == who).map(|(_, cids)| cids.as_slice()).unwrap_or_default();
                have.iter().filter_map(|i| cids.get(*i as usize)).copied().collect()
            };
            self.tell(&ch.peer, |cid| has.contains(cid));
        }
        let _ = ch.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partial(data: &[u8], on_disk: &[u8]) -> (tempfile::TempDir, Arc<Partial>, Dag) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.parts");
        std::fs::write(&path, on_disk).unwrap();
        let dag = Dag::read(data, || true).unwrap().unwrap().0;
        let file = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let p = Partial::new(dag.root, file);
        let layout = Layout { leaves: dag.leaves.clone() };
        p.resume(&layout, data.len() as u64).unwrap();
        assert!(p.layout.set(layout).is_ok());
        (dir, Arc::new(p), dag)
    }

    #[test]
    fn resuming_keeps_only_blocks_that_check_out() {
        let data: Vec<u8> = (0..3 * BLOCK + 10).map(|i| (i % 253) as u8).collect();
        // The first block is damaged, the third cut short.
        let mut disk = data[..2 * BLOCK + 500].to_vec();
        disk[7] ^= 1;
        let (_dir, p, _) = partial(&data, &disk);
        assert_eq!(p.progress.lock().unwrap().have, [false, true, false, false]);
        assert_eq!(p.done(), BLOCK as u64);

        // A block that doesn't match is refused and stays wanted; the right one is taken once.
        assert!(matches!(p.put(0, &data[1..BLOCK + 1]), Err(Fail::Final(_))));
        assert!(p.read(0).is_err());
        assert!(matches!(p.put(0, &data[..BLOCK]), Ok(Some(BLOCK))));
        assert!(matches!(p.put(0, &data[..BLOCK]), Ok(None)));
        assert_eq!(p.read(0).unwrap(), data[..BLOCK]);
        assert!(matches!(p.put(3, &data[3 * BLOCK..]), Ok(Some(10))));
        assert!(matches!(p.put(2, &data[2 * BLOCK..3 * BLOCK]), Ok(Some(_))));
        assert!(p.complete());
    }

    #[tokio::test(start_paused = true)]
    async fn blocks_are_asked_of_one_peer_at_a_time_unless_it_is_slow() {
        let data = vec![5; 20 * BLOCK];
        let (_dir, p, _) = partial(&data, &[]);
        let first = p.pick(&Blocks::All);
        assert_eq!(first.blocks.len(), TURN);
        let second = p.pick(&Blocks::All);
        assert_eq!(second.blocks.len(), 20 - TURN, "only what the first wasn't asked for");
        assert!(!p.wants_any(&Blocks::All));
        // What a peer didn't deliver is free again at once; what it's slow with, after a while.
        let undelivered: Vec<u32> = second.blocks.iter().copied().collect();
        drop(second);
        let mut again: Vec<u32> = p.pick(&Blocks::All).blocks.iter().copied().collect();
        again.sort();
        let mut undelivered = undelivered;
        undelivered.sort();
        assert_eq!(again, undelivered);
        tokio::time::advance(SLOW).await;
        assert_eq!(p.pick(&Blocks::All).blocks.len(), TURN);
        // From a peer with some of it, only what it has.
        tokio::time::advance(SLOW).await;
        let mut some = [false; 20];
        some[3] = true;
        assert_eq!(p.pick(&Blocks::of(&some)).blocks, [3]);
    }
}
