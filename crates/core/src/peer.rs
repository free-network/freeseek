//! freeseek's peer side over rtc-node: serves browsing, searches and uploads from the share
//! index, and browses, searches and downloads from others.
//!
//! Searches flood on the [`SEARCH_TOPIC`] app topic, signed by the searcher's node; peers with
//! hits open a results channel back. Each answering peer checks the signature first, so a query
//! can't send everyone's results (and connections) to someone who didn't ask.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Result};
use freeseek_types::wire::{
    self, BrowseRequest, BrowseResponse, DirPage, FileInfo, Query, Results, SignedQuery, WalkEntry, BLOCKS, BROWSE, PAGE, PROVIDERS, SEARCH_RESULTS, SEARCH_TOPIC, TRANSFER, WHO_TOPIC,
};
use freeseek_types::SEARCH_DOMAIN;
use tokio::sync::mpsc;

use crate::index::{Access, Index};
use crate::rtc::client::key_of_peer;
use crate::rtc::{Channel, Rtc};
use crate::swarm::Swarm;
use crate::transfer::{self, DownloadRequest, Transfers, Uploads};

/// Queries older (or further ahead) than this aren't answered.
const QUERY_AGE: u64 = 5 * 60;
/// Queries one peer may have us answer per minute.
const QUERIES_PER_MINUTE: u32 = 20;
const MAX_QUERY: usize = 256;
const HITS_PER_QUERY: u32 = 200;

/// What the user set that peers see or that decides what they may do.
pub struct Settings {
    pub nick: RwLock<String>,
    /// Peer ids that may see buddies-only shares.
    pub buddies: RwLock<HashSet<String>>,
    /// Whether to pass on what we download, as soon as we have some of it.
    pub reprovide: AtomicBool,
}

impl Settings {
    pub fn new(nick: &str, buddies: impl IntoIterator<Item = String>) -> Settings {
        Settings { nick: RwLock::new(nick.into()), buddies: RwLock::new(buddies.into_iter().collect()), reprovide: AtomicBool::new(true) }
    }
}

/// Since when, and how many.
type Rate = (Instant, u32);

pub struct Peer {
    pub rtc: Rtc,
    pub index: Arc<Index>,
    pub settings: Arc<Settings>,
    pub transfers: Arc<Transfers>,
    pub uploads: Arc<Uploads>,
    searches: Mutex<HashMap<u64, mpsc::UnboundedSender<(String, Results)>>>,
    /// Queries each peer had us answer lately, by topic.
    asked: Mutex<HashMap<(&'static str, String), Rate>>,
    pub(crate) swarm: Swarm,
}

pub(crate) fn random_id() -> u64 {
    let mut id = [0u8; 8];
    getrandom::fill(&mut id).expect("OS randomness");
    u64::from_le_bytes(id)
}

pub(crate) fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// Search results as they arrive, by peer. The search is forgotten when this drops.
pub struct Search {
    pub id: u64,
    pub results: mpsc::UnboundedReceiver<(String, Results)>,
    peer: Arc<Peer>,
}

impl Drop for Search {
    fn drop(&mut self) {
        self.peer.searches.lock().expect("lock").remove(&self.id);
    }
}

/// A browsing session with one peer.
pub struct Browser {
    shares: Shares,
    /// Whether the last answer was about a share for buddies.
    pub restricted: bool,
}

/// Whose shares a [`Browser`] shows.
enum Shares {
    Theirs(Channel),
    Ours(Arc<Index>),
}

/// Answers a browse request from our index. Blocks.
fn browse_index(index: &Index, access: Access, request: BrowseRequest) -> crate::index::Result<(BrowseResponse, bool)> {
    let (BrowseRequest::List { dir, .. } | BrowseRequest::Walk { dir, .. }) = request;
    let answer = match request {
        BrowseRequest::List { dir, offset } => index.list_dir(dir, access, offset, PAGE)?.map_or(BrowseResponse::NotFound, BrowseResponse::Page),
        BrowseRequest::Walk { dir, offset } => {
            index.walk(dir, access, offset, PAGE)?.map_or(BrowseResponse::NotFound, |(entries, next)| BrowseResponse::Walk { entries, next })
        }
    };
    Ok((answer, index.restricted(dir)?))
}

impl Browser {
    async fn ask(&mut self, request: BrowseRequest) -> Result<BrowseResponse> {
        let (answer, restricted) = match &mut self.shares {
            Shares::Theirs(ch) => {
                ch.send(&wire::encode(&request)).await?;
                let reply = ch.recv().await?.ok_or_else(|| anyhow!("the peer stopped answering"))?;
                wire::decode_listing(&reply)?
            }
            Shares::Ours(index) => {
                let index = index.clone();
                tokio::task::spawn_blocking(move || browse_index(&index, Access::ALL, request)).await??
            }
        };
        self.restricted = restricted;
        Ok(answer)
    }

    pub async fn close(self) {
        if let Shares::Theirs(ch) = self.shares {
            let _ = ch.close().await;
        }
    }

    /// A page of a folder (0: the peer's shares); `None` if it isn't there for us.
    pub async fn list(&mut self, dir: u64, offset: u32) -> Result<Option<DirPage>> {
        match self.ask(BrowseRequest::List { dir, offset }).await? {
            BrowseResponse::Page(page) => Ok(Some(page)),
            BrowseResponse::NotFound => Ok(None),
            other => bail!("unexpected answer {other:?}"),
        }
    }

    /// Every file under a folder, recursively.
    pub async fn walk(&mut self, dir: u64) -> Result<Vec<WalkEntry>> {
        let (mut all, mut offset) = (Vec::new(), Some(0));
        while let Some(o) = offset {
            match self.ask(BrowseRequest::Walk { dir, offset: o }).await? {
                BrowseResponse::Walk { entries, next } => {
                    all.extend(entries);
                    offset = next;
                }
                BrowseResponse::NotFound => bail!("the folder isn't shared with us"),
                other => bail!("unexpected answer {other:?}"),
            }
        }
        Ok(all)
    }
}

impl Peer {
    /// Starts serving on `rtc`: browse, results and transfer channels, and the search topic.
    pub async fn start(rtc: Rtc, index: Arc<Index>, settings: Arc<Settings>, transfers: Arc<Transfers>, slots: usize) -> Result<Arc<Peer>> {
        let peer = Arc::new(Peer {
            rtc: rtc.clone(),
            index,
            settings,
            transfers,
            uploads: Arc::new(Uploads::new(slots)),
            searches: Mutex::default(),
            asked: Mutex::default(),
            swarm: Swarm::default(),
        });
        let mut browse = rtc.register(BROWSE).await?;
        let mut results = rtc.register(SEARCH_RESULTS).await?;
        let mut uploads = rtc.register(TRANSFER).await?;
        let mut blocks = rtc.register(BLOCKS).await?;
        let mut providers = rtc.register(PROVIDERS).await?;
        let mut queries = rtc.topic_subscribe(SEARCH_TOPIC).await?;
        let mut whos = rtc.topic_subscribe(WHO_TOPIC).await?;
        let p = peer.clone();
        tokio::spawn(async move {
            while let Some(ch) = blocks.next().await {
                let p = p.clone();
                tokio::spawn(async move {
                    if let Err(e) = p.serve_blocks(ch).await {
                        tracing::debug!(error = %e, "serving blocks ended early");
                    }
                });
            }
        });
        let p = peer.clone();
        tokio::spawn(async move {
            while let Some(ch) = providers.next().await {
                tokio::spawn(p.clone().take_providers(ch));
            }
        });
        let p = peer.clone();
        tokio::spawn(async move {
            while let Some(m) = whos.recv().await {
                if let Err(e) = p.clone().answer_who(&m.data).await {
                    tracing::debug!(error = %e, "not answering who has something");
                }
            }
        });
        tokio::spawn(peer.clone().ask_around());
        let p = peer.clone();
        tokio::spawn(async move {
            while let Some(ch) = browse.next().await {
                tokio::spawn(p.clone().serve_browse(ch));
            }
        });
        let p = peer.clone();
        tokio::spawn(async move {
            while let Some(ch) = results.next().await {
                tokio::spawn(p.clone().take_results(ch));
            }
        });
        let p = peer.clone();
        tokio::spawn(async move {
            while let Some(ch) = uploads.next().await {
                let access = p.access(&ch.peer);
                let (index, up, transfers) = (p.index.clone(), p.uploads.clone(), p.transfers.clone());
                tokio::spawn(async move {
                    if let Err(e) = transfer::upload(ch, index, access, up, transfers).await {
                        tracing::debug!(error = %e, "upload ended early");
                    }
                });
            }
        });
        let p = peer.clone();
        tokio::spawn(async move {
            while let Some(m) = queries.recv().await {
                if let Err(e) = p.clone().answer(&m.data).await {
                    tracing::debug!(error = %e, "not answering a query");
                }
            }
        });
        Ok(peer)
    }

    pub fn access(&self, peer: &str) -> Access {
        Access { buddy: self.settings.buddies.read().expect("lock").contains(peer) }
    }

    async fn serve_browse(self: Arc<Self>, mut ch: Channel) {
        let access = self.access(&ch.peer);
        while let Ok(Some(request)) = ch.recv().await {
            let Ok(request) = wire::decode::<BrowseRequest>(&request) else {
                let _ = ch.reset().await;
                return;
            };
            let index = self.index.clone();
            let answer = tokio::task::spawn_blocking(move || browse_index(&index, access, request)).await;
            let (answer, restricted) = match answer {
                Ok(Ok(a)) => a,
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "browsing the index failed");
                    (BrowseResponse::NotFound, false)
                }
                Err(_) => return,
            };
            if ch.send(&wire::encode_listing(answer, restricted)).await.is_err() {
                return;
            }
        }
    }

    /// Opens a browsing session with `peer`; with ourselves, it shows our own shares.
    pub async fn browse(&self, peer: &str, hint: Option<&str>) -> Result<Browser> {
        let shares = if peer == self.rtc.peer_id() { Shares::Ours(self.index.clone()) } else { Shares::Theirs(self.rtc.open(peer, BROWSE, hint).await?) };
        Ok(Browser { shares, restricted: false })
    }

    /// Floods a search; results come in on the returned [`Search`].
    pub async fn search(self: &Arc<Self>, text: &str) -> Result<Search> {
        let text = text.trim();
        if text.is_empty() || text.len() > MAX_QUERY || crate::index::fts_query(text).is_none() {
            bail!("search for at least one word (at most {MAX_QUERY} bytes)");
        }
        let query = Query { id: random_id(), text: text.into(), from: self.rtc.peer_id(), hint: self.rtc.hint().borrow().clone(), ts: now() };
        let sig = self.rtc.sign(SEARCH_DOMAIN, &query.signed_data()).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        self.searches.lock().expect("lock").insert(query.id, tx);
        self.rtc.topic_publish(SEARCH_TOPIC, &wire::encode(&SignedQuery { query: query.clone(), sig })).await?;
        Ok(Search { id: query.id, results: rx, peer: self.clone() })
    }

    /// Whether a query heard on a topic is to be answered: recent, signed by the peer answers
    /// would go to, and not one of too many from it.
    pub(crate) fn check(&self, domain: &'static str, from: &str, ts: u64, data: &[u8], sig: &[u8]) -> Result<()> {
        if ts.abs_diff(now()) > QUERY_AGE {
            bail!("query too old");
        }
        let key = key_of_peer(from).ok_or_else(|| anyhow!("{from} carries no ed25519 key"))?;
        if !freeseek_types::verify(&key, domain, data, sig) {
            bail!("query not signed by {from}");
        }
        let mut asked = self.asked.lock().expect("lock");
        asked.retain(|_, (since, _)| since.elapsed() < Duration::from_secs(60));
        let (_, n) = asked.entry((domain, from.to_owned())).or_insert((Instant::now(), 0));
        *n += 1;
        if *n > QUERIES_PER_MINUTE {
            bail!("{from} asks too often");
        }
        Ok(())
    }

    /// Answers a query heard on the search topic, if it checks out and we have hits.
    async fn answer(self: Arc<Self>, data: &[u8]) -> Result<()> {
        let SignedQuery { query, sig } = wire::decode(data)?;
        if query.from == self.rtc.peer_id() {
            return Ok(());
        }
        if query.text.len() > MAX_QUERY {
            bail!("query too long");
        }
        self.check(SEARCH_DOMAIN, &query.from, query.ts, &query.signed_data(), &sig)?;
        let (index, access, text) = (self.index.clone(), self.access(&query.from), query.text.clone());
        let hits = tokio::task::spawn_blocking(move || index.search(&text, access, HITS_PER_QUERY)).await??;
        if hits.is_empty() {
            return Ok(());
        }
        let ch = self.rtc.open(&query.from, SEARCH_RESULTS, Some(&query.hint).filter(|h| !h.is_empty()).map(String::as_str)).await?;
        let (free_slots, queued) = self.uploads.load();
        let nick = self.settings.nick.read().expect("lock").clone();
        for hits in hits.chunks(PAGE as usize) {
            ch.send(&wire::encode_listing(Results { query: query.id, nick: nick.clone(), hits: hits.to_vec(), free_slots, queued }, false)).await?;
        }
        ch.close().await
    }

    async fn take_results(self: Arc<Self>, mut ch: Channel) {
        while let Ok(Some(message)) = ch.recv().await {
            let Ok((results, _)) = wire::decode_listing::<Results>(&message) else { break };
            let search = self.searches.lock().expect("lock").get(&results.query).cloned();
            match search {
                Some(tx) => {
                    let _ = tx.send((ch.peer.clone(), results));
                }
                None => break, // a search we gave up on, or never made
            }
        }
        let _ = ch.close().await;
    }

    /// Downloads one file into `dir` under its own name (made safe). `also`: others who have the
    /// same content.
    pub fn download_file(self: &Arc<Self>, peer: &str, hint: Option<&str>, also: Vec<String>, file: FileInfo, dir: &Path) -> Result<u64> {
        let name = wire::safe_components(&file.name).filter(|p| p.len() == 1).ok_or_else(|| anyhow!("unsafe file name {:?}", file.name))?;
        let request = DownloadRequest { peer: peer.into(), hint: hint.map(str::to_owned), also, about: false, dest: dir.join(&name[0]), file };
        Ok(transfer::download(self, request))
    }

    /// Downloads a whole folder, recursively, into `dir/<name>`, keeping its layout. Entries with
    /// unsafe paths are skipped (and counted).
    pub async fn download_folder(self: &Arc<Self>, peer: &str, hint: Option<&str>, folder: u64, name: &str, dir: &Path) -> Result<(Vec<u64>, usize)> {
        let base = wire::safe_components(name).filter(|p| p.len() == 1).ok_or_else(|| anyhow!("unsafe folder name {name:?}"))?;
        let mut browser = self.browse(peer, hint).await?;
        let entries = browser.walk(folder).await?;
        browser.close().await;
        let (mut ids, mut skipped) = (Vec::new(), 0);
        for entry in entries {
            let Some(parts) = wire::safe_components(&entry.path) else {
                skipped += 1;
                continue;
            };
            let dest: PathBuf = parts.iter().fold(dir.join(&base[0]), |p, c| p.join(c));
            let request = DownloadRequest { peer: peer.into(), hint: hint.map(str::to_owned), also: Vec::new(), about: false, file: entry.file, dest };
            ids.push(transfer::download(self, request));
        }
        Ok((ids, skipped))
    }
}
