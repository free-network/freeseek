//! What the window shows and does, apart from drawing it: rows ready to show, filters, and every
//! action, as [`Command`]s in and [`Update`]s out (`freeseek_types::ui`). The desktop app drives
//! one in its process; `freeseekd` drives one for browsers over a WebSocket. Settings and shares
//! are stored by the [`Host`]: settings.json and the index for the app, the TOML for the daemon.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use freeseek_types::directory::Entry;
use freeseek_types::ui::{self, Command, Update};
use freeseek_types::wire::{Cid, DirInfo, FileInfo, Hit};
use tokio::sync::broadcast;

use crate::index::{Access, Root};
use crate::link::{self, Link};
use crate::peer::{Browser, Search};
use crate::rtc::client::peer_of_key;
use crate::service::Service;
use crate::transfer::{self, Direction, State};

/// Where settings and shares are kept.
pub trait Host: Send + Sync + 'static {
    fn settings(&self) -> ui::Settings;
    /// Stores them (and applies what applies at once); the answer is shown as the status.
    fn save_settings(&self, settings: ui::Settings) -> Result<String>;
    fn download_dir(&self) -> PathBuf;
    /// Stores `peer` as a buddy or not; the service's buddies are already updated.
    fn save_buddies(&self, buddies: &HashSet<String>) -> Result<()>;
    /// Shares a folder; returns the new share's id, to scan.
    fn add_share(&self, name: &str, path: &Path, public: bool) -> Result<i64>;
    fn remove_share(&self, root: &Root) -> Result<()>;
    fn set_share_public(&self, root: &Root, public: bool) -> Result<()>;
}

pub fn size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 { format!("{bytes} B") } else { format!("{value:.1} {}", UNITS[unit]) }
}

/// Time left at the current speed, empty when there is none to go by.
pub fn eta(left: u64, speed: u64) -> String {
    if speed == 0 {
        return String::new();
    }
    match left.div_ceil(speed) {
        s if s < 3600 => format!("{}:{:02}", s / 60, s % 60),
        s if s < 100 * 3600 => format!("{} h {:02} min", s / 3600, s / 60 % 60),
        _ => "∞".into(),
    }
}

fn ago(secs: u64) -> String {
    match crate::freenet::now().saturating_sub(secs) {
        s if s < 60 => "just now".into(),
        s if s < 3600 => format!("{} min ago", s / 60),
        s => format!("{} h ago", s / 3600),
    }
}

/// What a file is, by its extension: picks its icon and its search filter.
pub fn kind(name: &str) -> &'static str {
    let ext = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase()).unwrap_or_default();
    match ext.as_str() {
        "mp3" | "flac" | "ogg" | "opus" | "wav" | "m4a" | "aac" | "aiff" | "aif" | "wma" | "ape" | "alac" | "wv" | "mka" => "audio",
        "mkv" | "mp4" | "avi" | "mov" | "webm" | "m4v" | "wmv" | "mpg" | "mpeg" | "ts" | "flv" => "video",
        "jpg" | "jpeg" | "png" | "gif" | "webp" | "bmp" | "tif" | "tiff" | "heic" | "svg" => "image",
        "pdf" | "epub" | "mobi" | "txt" | "md" | "doc" | "docx" | "odt" | "rtf" | "nfo" | "cbz" | "cbr" | "djvu" => "doc",
        "zip" | "rar" | "7z" | "tar" | "gz" | "xz" | "bz2" | "zst" | "iso" => "archive",
        _ => "file",
    }
}

/// Up to two letters for an avatar: the first of two words, else the first two.
pub fn initials(nick: &str) -> String {
    let words: Vec<char> = nick.split(|c: char| !c.is_alphanumeric()).filter_map(|w| w.chars().next()).collect();
    let picked: String = if words.len() >= 2 { words[..2].iter().collect() } else { nick.chars().filter(|c| c.is_alphanumeric()).take(2).collect() };
    picked.to_uppercase()
}

/// A stable avatar colour for a name.
fn hue(name: &str) -> i32 {
    name.bytes().map(i32::from).sum::<i32>() % 4
}

/// Positions of the same content together, in order of first appearance; what has no content id
/// stays by itself.
fn group(cids: impl Iterator<Item = Option<Cid>>) -> Vec<Vec<usize>> {
    let mut groups: Vec<Vec<usize>> = Vec::new();
    let mut by_cid: HashMap<Cid, usize> = HashMap::new();
    for (i, cid) in cids.enumerate() {
        let at = cid.map_or(groups.len(), |cid| *by_cid.entry(cid).or_insert(groups.len()));
        match groups.get_mut(at) {
            Some(same) => same.push(i),
            None => groups.push(vec![i]),
        }
    }
    groups
}

struct SearchRow {
    peer: String,
    nick: String,
    hit: Hit,
    free_slots: u32,
}

enum BrowseEntry {
    Dir(DirInfo),
    File(FileInfo),
}

#[derive(Default)]
struct BrowseState {
    peer: String,
    hint: Option<String>,
    /// Folders we went into: (id, path). Empty: the user's shares.
    stack: Vec<(u64, String)>,
    items: Vec<BrowseEntry>,
    next: Option<u32>,
}

#[derive(Default)]
struct ViewState {
    search: Vec<SearchRow>,
    /// The search filter: all, audio, video or other; and free slots only.
    search_kind: String,
    search_free: bool,
    /// The rows shown, in order: indexes into `search` of the same file from everyone who has it.
    search_shown: Vec<Vec<usize>>,
    current: Option<Search>,
    browse: BrowseState,
    /// Ids of the transfers shown, in order; and which: 0 all, 1 downloads, 2 uploads.
    transfers: Vec<u64>,
    transfer_filter: i32,
    users: Vec<Entry>,
    /// The Shares page shows a message, not the totals.
    shares_note: bool,
    room: String,
    room_task: Option<tokio::task::JoinHandle<()>>,
}

pub struct View {
    svc: Arc<Service>,
    host: Arc<dyn Host>,
    rt: tokio::runtime::Handle,
    state: Mutex<ViewState>,
    browser: tokio::sync::Mutex<Option<Browser>>,
    out: broadcast::Sender<Update>,
    latest: Mutex<BTreeMap<u8, Update>>,
}

impl View {
    /// Starts showing `svc`: the views that follow it update by themselves from here on.
    pub fn start(svc: Arc<Service>, host: Arc<dyn Host>, rt: tokio::runtime::Handle) -> Arc<View> {
        let view = Arc::new(View { svc, host, rt, state: Mutex::default(), browser: tokio::sync::Mutex::new(None), out: broadcast::channel(256).0, latest: Mutex::default() });
        view.emit(Update::Settings(view.host.settings()));
        view.show_shares(None);
        view.show_search();
        view.show_browse();
        view.follow();
        view
    }

    /// The latest update of each kind, then the ones after.
    pub fn subscribe(&self) -> (Vec<Update>, broadcast::Receiver<Update>) {
        let latest = self.latest.lock().expect("lock");
        (latest.values().cloned().collect(), self.out.subscribe())
    }

    fn emit(&self, update: Update) {
        self.latest.lock().expect("lock").insert(update.kind(), update.clone());
        let _ = self.out.send(update);
    }

    pub fn status(&self, text: impl Into<String>) {
        self.emit(Update::Status(text.into()));
    }

    fn spawn<F, Fut>(self: &Arc<Self>, work: F)
    where
        F: FnOnce(Arc<View>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let view = self.clone();
        self.rt.spawn(async move {
            if let Err(e) = work(view.clone()).await {
                view.status(format!("{e:#}"));
            }
        });
    }

    fn hint_of(&self, peer: &str) -> Option<String> {
        self.svc.users.borrow().iter().find(|e| peer_of_key(&e.key) == peer).map(|e| e.profile.hint.clone()).filter(|h| !h.is_empty())
    }

    fn nick_of(&self, peer: &str) -> String {
        if self.svc.peer().is_some_and(|p| p.rtc.peer_id() == peer) {
            return self.svc.settings.nick.read().expect("lock").clone();
        }
        self.svc.users.borrow().iter().find(|e| peer_of_key(&e.key) == peer).map_or_else(|| peer.chars().take(12).collect(), |e| e.profile.nick.clone())
    }

    fn online(&self) -> Result<Arc<crate::peer::Peer>> {
        self.svc.peer().ok_or_else(|| anyhow!("not online yet"))
    }

    fn show_search(&self) {
        let mut state = self.state.lock().expect("lock");
        // The same content is one row, whoever has it.
        let groups = group(state.search.iter().map(|r| r.hit.file.cid));
        let slots = |g: &[usize]| {
            let each: HashMap<&str, u32> = g.iter().map(|&i| (state.search[i].peer.as_str(), state.search[i].free_slots)).collect();
            (each.len(), each.values().sum::<u32>())
        };
        let free = state.search_free;
        let wanted = |g: &[usize], filter: &str| {
            let k = kind(&state.search[g[0]].hit.file.name);
            (!free || slots(g).1 > 0)
                && match filter {
                    "audio" => k == "audio",
                    "video" => k == "video",
                    "other" => k != "audio" && k != "video",
                    _ => true,
                }
        };
        let count = |f: &str| groups.iter().filter(|g| wanted(g, f)).count() as i32;
        let counts = ui::SearchCounts { all: count("all"), audio: count("audio"), video: count("video"), other: count("other") };
        let info_files = groups.len();
        let shown: Vec<Vec<usize>> = groups.iter().filter(|g| wanted(g, &state.search_kind)).cloned().collect();
        let buddies = self.svc.settings.buddies.read().expect("lock").clone();
        let rows = shown
            .iter()
            .map(|g| {
                let r = &state.search[g[0]];
                let (people, slots) = slots(g);
                ui::SearchItem {
                    nick: r.nick.clone(),
                    others: people as i32 - 1,
                    initials: initials(&r.nick),
                    hue: hue(&r.peer),
                    folder: r.hit.path.clone(),
                    name: r.hit.file.name.clone(),
                    size: size(r.hit.file.size),
                    slots: slots as i32,
                    kind: kind(&r.hit.file.name).into(),
                    buddy: buddies.contains(&r.peer),
                }
            })
            .collect();
        let users: HashSet<&str> = state.search.iter().map(|r| r.peer.as_str()).collect();
        let info = if state.search.is_empty() { String::new() } else { format!("{info_files} files from {} people", users.len()) };
        state.search_shown = shown;
        drop(state);
        self.emit(Update::Search { rows, counts, info });
    }

    fn show_browse(&self) {
        let state = self.state.lock().expect("lock");
        let b = &state.browse;
        let rows = b
            .items
            .iter()
            .map(|item| match item {
                BrowseEntry::Dir(d) => ui::BrowseItem { name: d.name.clone(), size: String::new(), dir: true, kind: "folder".into() },
                BrowseEntry::File(f) => ui::BrowseItem { name: f.name.clone(), size: size(f.size), dir: false, kind: kind(&f.name).into() },
            })
            .collect();
        let nick = if b.peer.is_empty() { String::new() } else { self.nick_of(&b.peer) };
        let entry = self.svc.users.borrow().iter().find(|e| peer_of_key(&e.key) == b.peer).cloned();
        let path = b.stack.last().map(|(_, p)| p.clone()).unwrap_or_default();
        let own = self.svc.peer().is_some_and(|p| p.rtc.peer_id() == b.peer);
        let browse = ui::Browse {
            own,
            user: if b.peer.is_empty() { String::new() } else { format!("{nick} ({})", b.peer) },
            initials: initials(&nick),
            hue: hue(&b.peer),
            stats: entry.map_or_else(String::new, |e| format!("{} files · {} shared · seen {}", e.profile.files, size(e.profile.bytes), ago(e.profile.seen))),
            buddy: self.svc.settings.buddies.read().expect("lock").contains(&b.peer),
            crumbs: std::iter::once("Shares".to_string()).chain(path.split('/').filter(|p| !p.is_empty()).map(str::to_owned)).collect(),
            path,
            rows,
            has_more: b.next.is_some(),
            nick,
        };
        drop(state);
        self.emit(Update::Browse(browse));
    }

    /// Lists folder `dir` of the browsed peer from `offset`, appending to what's shown.
    async fn load_dir(self: &Arc<Self>, dir: u64, offset: u32) -> Result<()> {
        let mut browser = self.browser.lock().await;
        let browser = browser.as_mut().ok_or_else(|| anyhow!("not browsing anyone"))?;
        let page = browser.list(dir, offset).await?.ok_or_else(|| anyhow!("that folder isn't shared with us"))?;
        {
            let mut state = self.state.lock().expect("lock");
            let b = &mut state.browse;
            if offset == 0 {
                b.items.clear();
            }
            b.items.extend(page.dirs.into_iter().map(BrowseEntry::Dir));
            b.items.extend(page.files.into_iter().map(BrowseEntry::File));
            b.next = page.next;
        }
        self.show_browse();
        Ok(())
    }

    async fn browse(self: Arc<Self>, peer: String) -> Result<()> {
        let p = self.online()?;
        let hint = self.hint_of(&peer);
        self.status(format!("Browsing {}…", self.nick_of(&peer)));
        *self.browser.lock().await = Some(p.browse(&peer, hint.as_deref()).await?);
        self.state.lock().expect("lock").browse = BrowseState { peer, hint, ..BrowseState::default() };
        self.emit(Update::Tab(1));
        self.load_dir(0, 0).await
    }

    fn show_transfers(&self) {
        let all = self.svc.transfers.snapshot();
        let finished = |t: &transfer::Transfer| matches!(t.state, State::Done | State::Failed(_) | State::Cancelled);
        let downloading: Vec<&transfer::Transfer> = all.iter().filter(|t| t.direction == Direction::Download && !finished(t)).collect();
        let uploads: Vec<&transfer::Transfer> = all.iter().filter(|t| t.direction == Direction::Upload && t.state == State::Active).collect();
        let down_speed: u64 = downloading.iter().map(|t| t.speed).sum();
        let up_speed: u64 = uploads.iter().map(|t| t.speed).sum();
        let (got, total) = downloading.iter().fold((0u64, 0u64), |(g, s), t| (g + t.done, s + t.size));
        let filter = self.state.lock().expect("lock").transfer_filter;
        let shown: Vec<&transfer::Transfer> = all
            .iter()
            .filter(|t| match filter {
                1 => t.direction == Direction::Download,
                2 => t.direction == Direction::Upload,
                _ => true,
            })
            .collect();
        let rows = shown
            .iter()
            .map(|t| {
                let percent = (t.done * 100).checked_div(t.size).unwrap_or(100);
                let (state, tone) = match &t.state {
                    State::Connecting => ("connecting".into(), "wait"),
                    State::Queued(n) => (format!("queued #{}", n + 1), "wait"),
                    State::Active => ("transferring".into(), "active"),
                    State::Done => ("done".into(), "done"),
                    State::Failed(_) => ("failed".into(), "failed"),
                    State::Cancelled => ("cancelled".into(), "plain"),
                };
                let upload = t.direction == Direction::Upload;
                ui::TransferItem {
                    upload,
                    nick: match (t.peer.is_empty(), t.sources) {
                        (true, 0) => "whoever has it".into(),
                        (true, n) => format!("{n} people"),
                        (false, n) if n > 1 => format!("{} and {} more", self.nick_of(&t.peer), n - 1),
                        _ => self.nick_of(&t.peer),
                    },
                    name: t.name.clone(),
                    kind: kind(&t.name).into(),
                    progress: if t.size == 0 { 1.0 } else { t.done as f32 / t.size as f32 },
                    amount: format!("{percent}% of {}", size(t.size)),
                    speed: if t.state == State::Active { format!("{}/s", size(t.speed)) } else { String::new() },
                    left: if t.state == State::Active { eta(t.size.saturating_sub(t.done), t.speed) } else { String::new() },
                    state,
                    tone: tone.into(),
                    note: if let State::Failed(e) = &t.state { e.to_string() } else { String::new() },
                    can_cancel: !finished(t),
                    can_retry: !upload && matches!(t.state, State::Failed(_) | State::Cancelled),
                }
            })
            .collect();
        self.state.lock().expect("lock").transfers = shown.iter().map(|t| t.id).collect();
        self.emit(Update::Transfers(ui::Transfers {
            rows,
            counts: ui::TransferCounts {
                all: all.len() as i32,
                down: all.iter().filter(|t| t.direction == Direction::Download).count() as i32,
                up: all.iter().filter(|t| t.direction == Direction::Upload).count() as i32,
            },
            active: downloading.len() as i32,
            down_speed: format!("{}/s", size(down_speed)),
            up_speed: format!("{}/s", size(up_speed)),
            uploads_info: format!("{} uploading", uploads.len()),
            left: eta(total.saturating_sub(got), down_speed),
            amount: if downloading.is_empty() { String::new() } else { format!("{} of {}", size(got), size(total)) },
            progress: if total == 0 { 0.0 } else { got as f32 / total as f32 },
        }));
    }

    fn show_users(&self) {
        let users = self.svc.users.borrow().clone();
        let buddies = self.svc.settings.buddies.read().expect("lock").clone();
        let rows = users
            .iter()
            .map(|e| {
                let (p, peer) = (&e.profile, peer_of_key(&e.key));
                ui::UserItem { nick: p.nick.clone(), initials: initials(&p.nick), hue: hue(&peer), files: p.files as i32, size: size(p.bytes), seen: ago(p.seen), buddy: buddies.contains(&peer) }
            })
            .collect();
        self.state.lock().expect("lock").users = users;
        self.emit(Update::Users(rows));
    }

    /// Shows the shares, with `status` over them (else their totals).
    pub fn show_shares(&self, status: Option<String>) {
        let roots = self.svc.index.roots().unwrap_or_default();
        let rows = roots.iter().map(|r| ui::ShareItem { name: r.name.clone(), path: r.path.display().to_string(), public: r.public }).collect();
        let (files, bytes) = self.svc.index.totals(Access::ALL).unwrap_or_default();
        self.state.lock().expect("lock").shares_note = status.is_some();
        let status = status.unwrap_or_else(|| match *self.svc.index.unhashed().borrow() {
            0 => format!("{files} files, {} shared", size(bytes)),
            n => format!("{files} files, {} shared · {n} still to hash", size(bytes)),
        });
        self.emit(Update::Shares { rows, status });
    }

    /// Rescans shares (all of them, or one) in the background, showing progress.
    pub fn rescan(self: &Arc<Self>, only: Option<i64>) {
        let view = self.clone();
        self.rt.spawn_blocking(move || {
            for root in view.svc.index.roots().unwrap_or_default().into_iter().filter(|r| only.is_none_or(|id| id == r.id)) {
                let name = root.name.clone();
                if let Err(e) = view.svc.index.scan(root.id, |n| view.show_shares(Some(format!("Scanning {name}: {n} files…")))) {
                    view.status(format!("Scanning {} failed: {e}", root.name));
                }
            }
            view.svc.update_totals();
            view.show_shares(None);
        });
    }

    /// Keeps transfers, users and the status line in step with the service.
    fn follow(self: &Arc<Self>) {
        let v = self.clone();
        self.rt.spawn(async move {
            let mut transfers = v.svc.transfers.watch();
            loop {
                v.show_transfers();
                if transfers.changed().await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(250)).await; // at most 4 updates a second
            }
        });
        let v = self.clone();
        self.rt.spawn(async move {
            let mut unhashed = v.svc.index.unhashed();
            while unhashed.changed().await.is_ok() {
                if !v.state.lock().expect("lock").shares_note {
                    v.show_shares(None);
                }
            }
        });
        let v = self.clone();
        self.rt.spawn(async move {
            let mut users = v.svc.users.subscribe();
            loop {
                v.show_users();
                if users.changed().await.is_err() {
                    return;
                }
            }
        });
        let v = self.clone();
        self.rt.spawn(async move {
            let (mut status, mut freenet, mut users) = (v.svc.status.subscribe(), v.svc.freenet_up.subscribe(), v.svc.users.subscribe());
            let mut shown = String::new();
            loop {
                let n = v.svc.users.borrow().len();
                let online = if *freenet.borrow_and_update() { format!("Freenet: connected, {n} users") } else { "Freenet: not reachable (is a Freenet node running?)".into() };
                let line = format!("{} · {online}", *status.borrow_and_update());
                // Only news replaces the line: a message such as "Saved." stays until then.
                if line != shown {
                    v.status(line.clone());
                    shown = line;
                }
                tokio::select! {
                    r = status.changed() => if r.is_err() { return },
                    r = freenet.changed() => if r.is_err() { return },
                    r = users.changed() => if r.is_err() { return },
                }
            }
        });
    }

    /// A row's file as its first peer has it, and the other peers with the same content.
    fn search_row(&self, row: i32) -> Result<(String, Hit, Vec<String>)> {
        let state = self.state.lock().expect("lock");
        let rows = state.search_shown.get(row as usize).ok_or_else(|| anyhow!("pick a file"))?;
        let mut rows = rows.iter().filter_map(|&i| state.search.get(i));
        let first = rows.next().ok_or_else(|| anyhow!("pick a file"))?;
        Ok((first.peer.clone(), first.hit.clone(), rows.map(|r| r.peer.clone()).filter(|p| *p != first.peer).collect()))
    }

    fn show_link(&self, link: &Link) {
        self.emit(Update::Link(link.to_string()));
    }

    /// Downloads what a `freeseek:` link leads to.
    async fn open_link(self: Arc<Self>, text: String) -> Result<()> {
        let link: Link = text.parse()?;
        let peer = self.online()?;
        self.status(if link.folder { format!("Looking for someone who has {}…", link.name) } else { format!("Downloading {}…", link.name) });
        self.emit(Update::Tab(2));
        let opened = peer.open_link(&link, &self.host.download_dir()).await?;
        if link.folder {
            self.queued(opened.ids.len(), opened.skipped, &link.name);
        }
        Ok(())
    }

    fn queued(&self, files: usize, skipped: usize, name: &str) {
        self.status(format!("Queued {files} files from {name}{}", if skipped > 0 { format!(" ({skipped} with unsafe names skipped)") } else { String::new() }));
    }

    /// Makes the link to a folder of the user being browsed (or of ours).
    async fn link_folder(self: Arc<Self>, dir: DirInfo) -> Result<()> {
        self.status(format!("Making a link to {}…", dir.name));
        let peer = self.online()?;
        let own = self.state.lock().expect("lock").browse.peer == peer.rtc.peer_id();
        let (entries, restricted) = {
            let mut browser = self.browser.lock().await;
            let browser = browser.as_mut().ok_or_else(|| anyhow!("not browsing anyone"))?;
            (browser.walk(dir.id).await?, browser.restricted)
        };
        if restricted && !own {
            bail!("{} is shared with buddies only: ask its owner for a link", dir.name);
        }
        let index = self.svc.index.clone();
        let link = tokio::task::spawn_blocking(move || {
            let (link, nodes) = link::folder(&dir.name, entries)?;
            let root = if own { index.root_of(dir.id)? } else { None };
            index.store_nodes(&nodes, root, true)?;
            anyhow::Ok(link)
        })
        .await??;
        self.show_link(&link);
        self.status(if restricted { format!("Link to {} ready: only your buddies can open it.", link.name) } else { format!("Link to {} ready.", link.name) });
        Ok(())
    }

    fn browse_dir(&self, f: impl FnOnce(&mut BrowseState) -> u64) -> u64 {
        f(&mut self.state.lock().expect("lock").browse)
    }

    /// Does what `command` asks; from any thread (the window's, a WebSocket's).
    pub fn handle(self: &Arc<Self>, command: Command) {
        let _runtime = self.rt.enter(); // some of it spawns
        match command {
            Command::Search(text) if text.trim().starts_with(link::SCHEME) => self.spawn(move |v| v.open_link(text)),
            Command::Search(query) => self.spawn(move |v| async move {
                let peer = v.online()?;
                let mut search = peer.search(&query).await?;
                let mut results = std::mem::replace(&mut search.results, tokio::sync::mpsc::unbounded_channel().1);
                let id = search.id;
                {
                    let mut state = v.state.lock().expect("lock");
                    state.search.clear();
                    state.current = Some(search);
                }
                v.show_search();
                v.status(format!("Searching for \"{query}\"…"));
                // Batch the updates: results can pour in from many peers at once.
                let mut tick = tokio::time::interval(Duration::from_millis(250));
                let mut dirty = false;
                loop {
                    tokio::select! {
                        got = results.recv() => match got {
                            Some((from, r)) => {
                                let nick = if r.nick.is_empty() { v.nick_of(&from) } else { r.nick.clone() };
                                let mut state = v.state.lock().expect("lock");
                                if state.current.as_ref().map(|s| s.id) != Some(id) {
                                    return Ok(()); // a newer search replaced this one
                                }
                                state.search.extend(r.hits.into_iter().map(|hit| SearchRow { peer: from.clone(), nick: nick.clone(), hit, free_slots: r.free_slots }));
                                dirty = true;
                            }
                            None => return Ok(()),
                        },
                        _ = tick.tick() => if std::mem::take(&mut dirty) { v.show_search() },
                    }
                }
            }),
            Command::SearchFilter { kind, free } => {
                {
                    let mut state = self.state.lock().expect("lock");
                    state.search_kind = kind;
                    state.search_free = free;
                }
                self.show_search();
            }
            Command::SearchDownload(row) => self.spawn(move |v| async move {
                let (peer, hit, also) = v.search_row(row)?;
                v.online()?.download_file(&peer, v.hint_of(&peer).as_deref(), also, hit.file, &v.host.download_dir())?;
                Ok(())
            }),
            Command::SearchDownloadFolder(row) => self.spawn(move |v| async move {
                let (peer, hit, _) = v.search_row(row)?;
                let name = hit.path.rsplit('/').next().unwrap_or("folder").to_owned();
                let (ids, skipped) = v.online()?.download_folder(&peer, v.hint_of(&peer).as_deref(), hit.dir, &name, &v.host.download_dir()).await?;
                v.queued(ids.len(), skipped, &name);
                Ok(())
            }),
            Command::SearchBrowse(row) => self.spawn(move |v| async move {
                let (peer, ..) = v.search_row(row)?;
                v.browse(peer).await
            }),
            Command::SearchLink(row) => self.spawn(move |v| async move {
                let (_, hit, _) = v.search_row(row)?;
                v.show_link(&link::file(&hit.file)?);
                Ok(())
            }),
            Command::BrowseLink(row) => self.spawn(move |v| async move {
                let dir = {
                    let state = v.state.lock().expect("lock");
                    match state.browse.items.get(row as usize) {
                        Some(BrowseEntry::Dir(d)) => Some(d.clone()),
                        Some(BrowseEntry::File(f)) => {
                            let link = link::file(f)?;
                            drop(state);
                            v.show_link(&link);
                            None
                        }
                        None => bail!("pick something"),
                    }
                };
                match dir {
                    Some(dir) => v.link_folder(dir).await,
                    None => Ok(()),
                }
            }),
            Command::LinkClose => self.emit(Update::Link(String::new())),
            Command::BrowseOpen(row) => {
                let dir = {
                    let mut state = self.state.lock().expect("lock");
                    let b = &mut state.browse;
                    match b.items.get(row as usize) {
                        Some(BrowseEntry::Dir(d)) => {
                            let path = b.stack.last().map_or_else(|| d.name.clone(), |(_, p)| format!("{p}/{}", d.name));
                            let id = d.id;
                            b.stack.push((id, path));
                            Some(id)
                        }
                        _ => None,
                    }
                };
                if let Some(dir) = dir {
                    self.spawn(move |v| async move { v.load_dir(dir, 0).await });
                }
            }
            Command::BrowseUp => {
                let dir = self.browse_dir(|b| {
                    b.stack.pop();
                    b.stack.last().map_or(0, |(id, _)| *id)
                });
                self.spawn(move |v| async move { v.load_dir(dir, 0).await });
            }
            Command::BrowseCrumb(depth) => {
                let dir = self.browse_dir(|b| {
                    b.stack.truncate(depth.max(0) as usize);
                    b.stack.last().map_or(0, |(id, _)| *id)
                });
                self.spawn(move |v| async move { v.load_dir(dir, 0).await });
            }
            Command::BrowseMore => {
                let (dir, next) = {
                    let state = self.state.lock().expect("lock");
                    (state.browse.stack.last().map_or(0, |(id, _)| *id), state.browse.next)
                };
                if let Some(next) = next {
                    self.spawn(move |v| async move { v.load_dir(dir, next).await });
                }
            }
            Command::BrowseDownload(row) => self.spawn(move |v| async move {
                let (peer, hint, item) = {
                    let state = v.state.lock().expect("lock");
                    let b = &state.browse;
                    let item = match b.items.get(row as usize) {
                        Some(BrowseEntry::Dir(d)) => BrowseEntry::Dir(d.clone()),
                        Some(BrowseEntry::File(f)) => BrowseEntry::File(f.clone()),
                        None => bail!("pick something"),
                    };
                    (b.peer.clone(), b.hint.clone(), item)
                };
                let p = v.online()?;
                match item {
                    BrowseEntry::File(f) => drop(p.download_file(&peer, hint.as_deref(), Vec::new(), f, &v.host.download_dir())?),
                    BrowseEntry::Dir(d) => {
                        let (ids, _) = p.download_folder(&peer, hint.as_deref(), d.id, &d.name, &v.host.download_dir()).await?;
                        v.status(format!("Queued {} files from {}", ids.len(), d.name));
                    }
                }
                Ok(())
            }),
            Command::BrowseDownloadHere => self.spawn(move |v| async move {
                let (peer, hint, (dir, path)) = {
                    let state = v.state.lock().expect("lock");
                    let b = &state.browse;
                    (b.peer.clone(), b.hint.clone(), b.stack.last().cloned().ok_or_else(|| anyhow!("open a folder first"))?)
                };
                let name = path.rsplit('/').next().unwrap_or("folder").to_owned();
                let (ids, _) = v.online()?.download_folder(&peer, hint.as_deref(), dir, &name, &v.host.download_dir()).await?;
                v.status(format!("Queued {} files from {name}", ids.len()));
                Ok(())
            }),
            Command::TransfersShow(filter) => {
                self.state.lock().expect("lock").transfer_filter = filter;
                self.show_transfers();
            }
            Command::TransferCancel(row) => {
                if let Some(id) = self.state.lock().expect("lock").transfers.get(row as usize).copied() {
                    self.svc.transfers.cancel(id);
                }
            }
            Command::TransferRetry(row) => {
                let id = self.state.lock().expect("lock").transfers.get(row as usize).copied();
                if let (Some(id), Some(peer)) = (id, self.svc.peer()) {
                    transfer::retry(&peer, id);
                }
            }
            Command::TransfersClear => self.svc.transfers.clear_finished(),
            Command::UserBrowse(row) => {
                if let Some(peer) = self.state.lock().expect("lock").users.get(row as usize).map(|e| peer_of_key(&e.key)) {
                    self.spawn(move |v| v.browse(peer));
                }
            }
            Command::UserBuddy(row) => {
                let Some(peer) = self.state.lock().expect("lock").users.get(row as usize).map(|e| peer_of_key(&e.key)) else { return };
                let buddies = {
                    let mut buddies = self.svc.settings.buddies.write().expect("lock");
                    if !buddies.remove(&peer) {
                        buddies.insert(peer);
                    }
                    buddies.clone()
                };
                if let Err(e) = self.host.save_buddies(&buddies) {
                    self.status(format!("Saving the buddies failed: {e:#}"));
                }
                self.show_users();
                self.show_browse();
                self.show_search();
            }
            Command::RoomJoin(name) => {
                let name = name.trim().to_string();
                if name.is_empty() {
                    return;
                }
                let Some(rooms) = self.svc.rooms.borrow().clone() else { return self.status("not online yet") };
                let mut messages = rooms.join(&name);
                self.emit(Update::Room(name.clone()));
                self.emit(Update::RoomLines(Vec::new()));
                let v = self.clone();
                let task = self.rt.spawn(async move {
                    loop {
                        let me = v.svc.peer().map(|p| p.rtc.peer_id()).unwrap_or_default();
                        let lines = messages
                            .borrow_and_update()
                            .iter()
                            .map(|m| {
                                let secs = m.said.ts / 1000;
                                let from = peer_of_key(&m.key);
                                ui::RoomLine {
                                    time: format!("{:02}:{:02}", secs / 3600 % 24, secs / 60 % 60),
                                    nick: m.said.nick.clone(),
                                    initials: initials(&m.said.nick),
                                    hue: hue(&from),
                                    text: m.said.text.clone(),
                                    mine: from == me,
                                }
                            })
                            .collect();
                        v.emit(Update::RoomLines(lines));
                        if messages.changed().await.is_err() {
                            return;
                        }
                    }
                });
                let mut state = self.state.lock().expect("lock");
                state.room = name;
                if let Some(old) = state.room_task.replace(task) {
                    old.abort(); // the room we were in
                }
            }
            Command::RoomSay(text) => {
                let text = text.trim().to_string();
                let room = self.state.lock().expect("lock").room.clone();
                if text.is_empty() || room.is_empty() {
                    return;
                }
                self.spawn(move |v| async move {
                    let rooms = v.svc.rooms.borrow().clone().ok_or_else(|| anyhow!("not online yet"))?;
                    let nick = v.svc.settings.nick.read().expect("lock").clone();
                    rooms.say(&room, &nick, &text).await
                });
            }
            Command::ShareAdd { name, path, public } => {
                let v = self.clone();
                self.rt.spawn_blocking(move || {
                    let (name, path) = (name.trim().to_string(), path.trim().to_string());
                    match v.host.add_share(&name, Path::new(&path), public) {
                        Ok(id) => {
                            v.show_shares(None);
                            v.rescan(Some(id));
                        }
                        Err(e) => v.show_shares(Some(format!("Can't share {path}: {e:#}"))),
                    }
                });
            }
            Command::ShareRemove(row) => self.with_share(row, |host, root| host.remove_share(root)),
            Command::ShareToggle(row) => self.with_share(row, |host, root| host.set_share_public(root, !root.public)),
            Command::ShareBrowse(row) => self.spawn(move |v| async move {
                let name = v.svc.index.roots()?.get(row as usize).map(|r| r.name.clone()).ok_or_else(|| anyhow!("pick a share"))?;
                let me = v.online()?.rtc.peer_id();
                v.clone().browse(me).await?;
                let share = v.browse_dir(|b| {
                    let dir = b.items.iter().find_map(|item| if let BrowseEntry::Dir(d) = item { (d.name == name).then_some(d.id) } else { None });
                    b.stack.extend(dir.map(|id| (id, name)));
                    dir.unwrap_or(0)
                });
                v.load_dir(share, 0).await
            }),
            Command::SharesRescan => self.rescan(None),
            Command::SettingsSave(settings) => {
                let message = match self.host.save_settings(settings) {
                    Ok(message) => message,
                    Err(e) => format!("Saving settings failed: {e:#}"),
                };
                self.emit(Update::Settings(self.host.settings()));
                self.status(message);
            }
        }
    }

    fn with_share(self: &Arc<Self>, row: i32, change: impl FnOnce(&dyn Host, &Root) -> Result<()> + Send + 'static) {
        let v = self.clone();
        self.rt.spawn_blocking(move || {
            let status = match v.svc.index.roots().unwrap_or_default().get(row as usize) {
                Some(root) => change(v.host.as_ref(), root).err().map(|e| format!("Changing {} failed: {e:#}", root.name)),
                None => None,
            };
            v.svc.update_totals();
            v.show_shares(status);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eta_rounds_up_and_needs_a_speed() {
        assert_eq!(eta(1000, 0), "");
        assert_eq!(eta(1001, 10), "1:41");
        assert_eq!(eta(7200 * 10, 10), "2 h 00 min");
        assert_eq!(eta(u64::MAX, 1), "∞");
    }

    #[test]
    fn results_with_the_same_content_are_one_row() {
        let cid = |n| Some(Cid { codec: freeseek_types::wire::Codec::Raw, hash: [n; 32] });
        assert_eq!(group([cid(1), None, cid(2), cid(1), None, cid(1)].into_iter()), [vec![0, 3, 5], vec![1], vec![2], vec![4]]);
    }

    #[test]
    fn kinds_and_initials() {
        assert_eq!(kind("05 Song.FLAC"), "audio");
        assert_eq!(kind("notes"), "file");
        assert_eq!(initials("mira"), "MI");
        assert_eq!(initials("night owl"), "NO");
        assert_eq!(initials("…"), "");
    }
}
