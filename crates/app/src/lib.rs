//! freeseek's window: the UI thread runs Slint, a tokio runtime runs everything else, and the
//! two meet in callbacks (which spawn work) and `upgrade_in_event_loop` (which shows results).
//! Desktops start here from `main.rs`; Android from [`android_main`].

mod services;

pub use services::NodeSource;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use freeseek_core::peer::{Browser, Search};
use freeseek_core::rtc::client::peer_of_key;
use freeseek_core::transfer::{self, Direction, State};
use freeseek_types::wire::{DirInfo, FileInfo, Hit};
use services::Services;
use slint::{ComponentHandle, ModelRc, SharedString, VecModel};

slint::include_modules!();

fn size(bytes: u64) -> String {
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
fn eta(left: u64, speed: u64) -> String {
    if speed == 0 {
        return String::new();
    }
    match left.div_ceil(speed) {
        s if s < 3600 => format!("{}:{:02}", s / 60, s % 60),
        s if s < 100 * 3600 => format!("{} h {:02} min", s / 3600, s / 60 % 60),
        _ => "∞".into(),
    }
}

#[test]
fn eta_rounds_up_and_needs_a_speed() {
    assert_eq!(eta(1000, 0), "");
    assert_eq!(eta(1001, 10), "1:41");
    assert_eq!(eta(7200 * 10, 10), "2 h 00 min");
    assert_eq!(eta(u64::MAX, 1), "∞");
}

fn ago(secs: u64) -> String {
    let now = freeseek_core::freenet::now();
    match now.saturating_sub(secs) {
        s if s < 60 => "just now".into(),
        s if s < 3600 => format!("{} min ago", s / 60),
        s => format!("{} h ago", s / 3600),
    }
}

/// A list model; built on the UI thread (models aren't `Send`).
fn list<T: Clone + 'static>(rows: Vec<T>) -> ModelRc<T> {
    ModelRc::new(VecModel::from(rows))
}

/// What a file is, by its extension: picks its icon and its search filter.
fn kind(name: &str) -> &'static str {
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
fn initials(nick: &str) -> String {
    let words: Vec<char> = nick.split(|c: char| !c.is_alphanumeric()).filter_map(|w| w.chars().next()).collect();
    let picked: String = if words.len() >= 2 { words[..2].iter().collect() } else { nick.chars().filter(|c| c.is_alphanumeric()).take(2).collect() };
    picked.to_uppercase()
}

/// A stable avatar colour for a name.
fn hue(name: &str) -> i32 {
    name.bytes().map(i32::from).sum::<i32>() % 4
}

#[test]
fn kinds_and_initials() {
    assert_eq!(kind("05 Song.FLAC"), "audio");
    assert_eq!(kind("notes"), "file");
    assert_eq!(initials("mira"), "MI");
    assert_eq!(initials("night owl"), "NO");
    assert_eq!(initials("…"), "");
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
struct View {
    search: Vec<SearchRow>,
    /// The search filter: all, audio, video or other; and free slots only.
    search_kind: String,
    search_free: bool,
    /// Indexes into `search` of the rows shown, in order.
    search_shown: Vec<usize>,
    current: Option<Search>,
    browse: BrowseState,
    /// Ids of the transfers shown, in order; and which: 0 all, 1 downloads, 2 uploads.
    transfers: Vec<u64>,
    transfer_filter: i32,
    users: Vec<freeseek_types::directory::Entry>,
}

struct App {
    svc: Arc<Services>,
    rt: tokio::runtime::Handle,
    ui: slint::Weak<AppWindow>,
    view: Mutex<View>,
    browser: tokio::sync::Mutex<Option<Browser>>,
}

impl App {
    fn status(&self, text: impl Into<String>) {
        let text: SharedString = text.into().into();
        let _ = self.ui.upgrade_in_event_loop(move |ui| ui.set_status(text));
    }

    fn hint_of(&self, peer: &str) -> Option<String> {
        self.svc.users.borrow().iter().find(|e| peer_of_key(&e.key) == peer).map(|e| e.profile.hint.clone()).filter(|h| !h.is_empty())
    }

    fn nick_of(&self, peer: &str) -> String {
        self.svc.users.borrow().iter().find(|e| peer_of_key(&e.key) == peer).map_or_else(|| peer.chars().take(12).collect(), |e| e.profile.nick.clone())
    }

    fn show_search(&self) {
        let mut view = self.view.lock().expect("lock");
        let wanted = |r: &SearchRow, kind_filter: &str| {
            let k = kind(&r.hit.file.name);
            match kind_filter {
                "audio" => k == "audio",
                "video" => k == "video",
                "other" => k != "audio" && k != "video",
                _ => true,
            }
        };
        let free = view.search_free;
        let count = |f: &str| view.search.iter().filter(|r| wanted(r, f) && (!free || r.free_slots > 0)).count() as i32;
        let counts = SearchCounts { all: count("all"), audio: count("audio"), video: count("video"), other: count("other") };
        let shown: Vec<usize> = (0..view.search.len()).filter(|&i| wanted(&view.search[i], &view.search_kind) && (!free || view.search[i].free_slots > 0)).collect();
        let buddies = self.svc.settings.buddies.read().expect("lock").clone();
        let rows: Vec<SearchItem> = shown
            .iter()
            .map(|&i| {
                let r = &view.search[i];
                SearchItem {
                    nick: r.nick.clone().into(),
                    initials: initials(&r.nick).into(),
                    hue: hue(&r.peer),
                    folder: r.hit.path.clone().into(),
                    name: r.hit.file.name.clone().into(),
                    size: size(r.hit.file.size).into(),
                    slots: r.free_slots as i32,
                    kind: kind(&r.hit.file.name).into(),
                    buddy: buddies.contains(&r.peer),
                }
            })
            .collect();
        let users: std::collections::HashSet<&str> = view.search.iter().map(|r| r.peer.as_str()).collect();
        let info: SharedString = if view.search.is_empty() { SharedString::new() } else { format!("{} files from {} people", view.search.len(), users.len()).into() };
        view.search_shown = shown;
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            ui.set_search_rows(list(rows));
            ui.set_search_counts(counts);
            ui.set_search_info(info);
        });
    }

    fn show_browse(&self) {
        let view = self.view.lock().expect("lock");
        let b = &view.browse;
        let rows: Vec<BrowseItem> = b
            .items
            .iter()
            .map(|item| match item {
                BrowseEntry::Dir(d) => BrowseItem { name: d.name.clone().into(), size: SharedString::new(), dir: true, kind: "folder".into() },
                BrowseEntry::File(f) => BrowseItem { name: f.name.clone().into(), size: size(f.size).into(), dir: false, kind: kind(&f.name).into() },
            })
            .collect();
        let user: SharedString = if b.peer.is_empty() { SharedString::new() } else { format!("{} ({})", self.nick_of(&b.peer), b.peer).into() };
        let nick = if b.peer.is_empty() { String::new() } else { self.nick_of(&b.peer) };
        let entry = self.svc.users.borrow().iter().find(|e| peer_of_key(&e.key) == b.peer).cloned();
        let stats: SharedString = entry.map_or_else(String::new, |e| format!("{} files · {} shared · seen {}", e.profile.files, size(e.profile.bytes), ago(e.profile.seen))).into();
        let buddy = self.svc.settings.buddies.read().expect("lock").contains(&b.peer);
        let path = b.stack.last().map(|(_, p)| p.clone()).unwrap_or_default();
        let crumbs: Vec<SharedString> = std::iter::once("Shares".to_string()).chain(path.split('/').filter(|p| !p.is_empty()).map(str::to_owned)).map(Into::into).collect();
        let (initials, hue, nick) = (SharedString::from(initials(&nick)), hue(&b.peer), SharedString::from(nick));
        let (path, more) = (SharedString::from(path), b.next.is_some());
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            ui.set_browse_rows(list(rows));
            ui.set_browse_user(user);
            ui.set_browse_nick(nick);
            ui.set_browse_initials(initials);
            ui.set_browse_hue(hue);
            ui.set_browse_stats(stats);
            ui.set_browse_buddy(buddy);
            ui.set_browse_path(path);
            ui.set_browse_crumbs(list(crumbs));
            ui.set_browse_has_more(more);
        });
    }

    /// Lists folder `dir` of the browsed peer from `offset`, appending to what's shown.
    async fn load_dir(self: &Arc<Self>, dir: u64, offset: u32) -> anyhow::Result<()> {
        let mut browser = self.browser.lock().await;
        let browser = browser.as_mut().ok_or_else(|| anyhow::anyhow!("not browsing anyone"))?;
        let page = browser.list(dir, offset).await?.ok_or_else(|| anyhow::anyhow!("that folder isn't shared with us"))?;
        {
            let mut view = self.view.lock().expect("lock");
            let b = &mut view.browse;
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

    async fn browse(self: Arc<Self>, peer: String) -> anyhow::Result<()> {
        let p = self.svc.peer().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
        let hint = self.hint_of(&peer);
        self.status(format!("Browsing {}…", self.nick_of(&peer)));
        *self.browser.lock().await = Some(p.browse(&peer, hint.as_deref()).await?);
        self.view.lock().expect("lock").browse = BrowseState { peer, hint, ..BrowseState::default() };
        let _ = self.ui.upgrade_in_event_loop(|ui| ui.set_tab(1));
        self.load_dir(0, 0).await
    }

    fn show_transfers(&self) {
        let all = self.svc.transfers.snapshot();
        let finished = |t: &transfer::Transfer| matches!(t.state, State::Done | State::Failed(_) | State::Cancelled);
        let downloading: Vec<&transfer::Transfer> = all.iter().filter(|t| t.direction == Direction::Download && !finished(t)).collect();
        let uploading = all.iter().filter(|t| t.direction == Direction::Upload && t.state == State::Active).count();
        let down_speed: u64 = downloading.iter().map(|t| t.speed).sum();
        let up_speed: u64 = all.iter().filter(|t| t.direction == Direction::Upload && t.state == State::Active).map(|t| t.speed).sum();
        let (got, total) = downloading.iter().fold((0u64, 0u64), |(g, s), t| (g + t.done, s + t.size));
        let left = eta(total.saturating_sub(got), down_speed);
        let amount: SharedString = if downloading.is_empty() { SharedString::new() } else { format!("{} of {}", size(got), size(total)).into() };
        let progress = if total == 0 { 0.0 } else { got as f32 / total as f32 };
        let active = downloading.len() as i32;
        let counts = TransferCounts {
            all: all.len() as i32,
            down: all.iter().filter(|t| t.direction == Direction::Download).count() as i32,
            up: all.iter().filter(|t| t.direction == Direction::Upload).count() as i32,
        };
        let filter = self.view.lock().expect("lock").transfer_filter;
        let shown: Vec<&transfer::Transfer> = all
            .iter()
            .filter(|t| match filter {
                1 => t.direction == Direction::Download,
                2 => t.direction == Direction::Upload,
                _ => true,
            })
            .collect();
        let rows: Vec<TransferItem> = shown
            .iter()
            .map(|t| {
                let percent = (t.done * 100).checked_div(t.size).unwrap_or(100);
                let note = if let State::Failed(e) = &t.state { e.to_string() } else { String::new() };
                let (state, tone) = match &t.state {
                    State::Connecting => ("connecting".into(), "wait"),
                    State::Queued(n) => (format!("queued #{}", n + 1), "wait"),
                    State::Active => ("transferring".into(), "active"),
                    State::Done => ("done".into(), "done"),
                    State::Failed(_) => ("failed".into(), "failed"),
                    State::Cancelled => ("cancelled".into(), "plain"),
                };
                let upload = t.direction == Direction::Upload;
                TransferItem {
                    upload,
                    nick: self.nick_of(&t.peer).into(),
                    name: t.name.clone().into(),
                    kind: kind(&t.name).into(),
                    progress: if t.size == 0 { 1.0 } else { t.done as f32 / t.size as f32 },
                    amount: format!("{percent}% of {}", size(t.size)).into(),
                    speed: if t.state == State::Active { format!("{}/s", size(t.speed)).into() } else { SharedString::new() },
                    left: if t.state == State::Active { eta(t.size.saturating_sub(t.done), t.speed).into() } else { SharedString::new() },
                    state: state.into(),
                    tone: tone.into(),
                    note: note.into(),
                    can_cancel: !finished(t),
                    can_retry: !upload && matches!(t.state, State::Failed(_) | State::Cancelled),
                }
            })
            .collect();
        self.view.lock().expect("lock").transfers = shown.iter().map(|t| t.id).collect();
        let (down, up) = (SharedString::from(format!("{}/s", size(down_speed))), SharedString::from(format!("{}/s", size(up_speed))));
        let uploads: SharedString = format!("{uploading} uploading").into();
        let left = SharedString::from(left);
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            ui.set_transfer_rows(list(rows));
            ui.set_transfer_counts(counts);
            ui.set_transfers_active(active);
            ui.set_down_speed(down);
            ui.set_up_speed(up);
            ui.set_uploads_info(uploads);
            ui.set_transfers_left(left);
            ui.set_transfers_amount(amount);
            ui.set_transfers_progress(progress);
        });
    }

    fn show_users(&self) {
        let users = self.svc.users.borrow().clone();
        let buddies = self.svc.settings.buddies.read().expect("lock").clone();
        let rows: Vec<UserItem> = users
            .iter()
            .map(|e| {
                let (p, peer) = (&e.profile, peer_of_key(&e.key));
                UserItem {
                    nick: p.nick.clone().into(),
                    initials: initials(&p.nick).into(),
                    hue: hue(&peer),
                    files: p.files as i32,
                    size: size(p.bytes).into(),
                    seen: ago(p.seen).into(),
                    buddy: buddies.contains(&peer),
                }
            })
            .collect();
        self.view.lock().expect("lock").users = users;
        let _ = self.ui.upgrade_in_event_loop(move |ui| ui.set_user_rows(list(rows)));
    }

    fn show_shares(&self, status: Option<String>) {
        let roots = self.svc.index.roots().unwrap_or_default();
        let rows: Vec<ShareItem> = roots.iter().map(|r| ShareItem { name: r.name.clone().into(), path: r.path.display().to_string().into(), public: r.public }).collect();
        let (files, bytes) = self.svc.index.totals(freeseek_core::index::Access::ALL).unwrap_or_default();
        let status: SharedString = status.unwrap_or_else(|| format!("{files} files, {} shared", size(bytes))).into();
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            ui.set_share_rows(list(rows));
            ui.set_share_status(status);
        });
    }

    /// Rescans shares (all of them, or one) in the background, showing progress.
    fn rescan(self: &Arc<Self>, only: Option<i64>) {
        let app = self.clone();
        self.rt.spawn_blocking(move || {
            for root in app.svc.index.roots().unwrap_or_default().into_iter().filter(|r| only.is_none_or(|id| id == r.id)) {
                let name = root.name.clone();
                let result = app.svc.index.scan(root.id, |n| app.show_shares(Some(format!("Scanning {name}: {n} files…"))));
                if let Err(e) = result {
                    app.status(format!("Scanning {} failed: {e}", root.name));
                }
            }
            app.svc.update_totals();
            app.show_shares(None);
        });
    }

    fn download_dir(&self) -> std::path::PathBuf {
        self.svc.config().download_dir
    }
}

fn wire(app: &Arc<App>, ui: &AppWindow) {
    macro_rules! spawn {
        ($app:expr, $body:expr) => {{
            let app = $app.clone();
            app.rt.clone().spawn(async move {
                let result: anyhow::Result<()> = $body(app.clone()).await;
                if let Err(e) = result {
                    app.status(format!("{e:#}"));
                }
            });
        }};
    }

    let a = app.clone();
    ui.on_search(move |query| {
        let query = query.to_string();
        spawn!(a, move |app: Arc<App>| async move {
            let peer = app.svc.peer().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
            let mut search = peer.search(&query).await?;
            let mut results = std::mem::replace(&mut search.results, tokio::sync::mpsc::unbounded_channel().1);
            let id = search.id;
            {
                let mut view = app.view.lock().expect("lock");
                view.search.clear();
                view.current = Some(search);
            }
            app.show_search();
            app.status(format!("Searching for \"{query}\"…"));
            // Batch the table updates: results can pour in from many peers at once.
            let mut tick = tokio::time::interval(Duration::from_millis(250));
            let mut dirty = false;
            loop {
                tokio::select! {
                    got = results.recv() => match got {
                        Some((from, r)) => {
                            let nick = if r.nick.is_empty() { app.nick_of(&from) } else { r.nick.clone() };
                            let mut view = app.view.lock().expect("lock");
                            if view.current.as_ref().map(|s| s.id) != Some(id) {
                                return Ok(()); // a newer search replaced this one
                            }
                            view.search.extend(r.hits.into_iter().map(|hit| SearchRow { peer: from.clone(), nick: nick.clone(), hit, free_slots: r.free_slots }));
                            dirty = true;
                        }
                        None => return Ok(()),
                    },
                    _ = tick.tick() => if std::mem::take(&mut dirty) { app.show_search() },
                }
            }
        });
    });

    let a = app.clone();
    ui.on_search_filter(move |kind, free| {
        {
            let mut view = a.view.lock().expect("lock");
            view.search_kind = kind.to_string();
            view.search_free = free;
        }
        a.show_search();
    });

    let a = app.clone();
    ui.on_search_download(move |row| {
        spawn!(a, move |app: Arc<App>| async move {
            let (peer, file) = {
                let view = app.view.lock().expect("lock");
                let r = view.search_shown.get(row as usize).and_then(|&i| view.search.get(i)).ok_or_else(|| anyhow::anyhow!("pick a file"))?;
                (r.peer.clone(), r.hit.file.clone())
            };
            let p = app.svc.peer().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
            p.download_file(&peer, app.hint_of(&peer).as_deref(), file, &app.download_dir())?;
            Ok(())
        });
    });

    let a = app.clone();
    ui.on_search_download_folder(move |row| {
        spawn!(a, move |app: Arc<App>| async move {
            let (peer, dir, name) = {
                let view = app.view.lock().expect("lock");
                let r = view.search_shown.get(row as usize).and_then(|&i| view.search.get(i)).ok_or_else(|| anyhow::anyhow!("pick a file"))?;
                (r.peer.clone(), r.hit.dir, r.hit.path.rsplit('/').next().unwrap_or("folder").to_owned())
            };
            let p = app.svc.peer().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
            let (ids, skipped) = p.download_folder(&peer, app.hint_of(&peer).as_deref(), dir, &name, &app.download_dir()).await?;
            app.status(format!("Queued {} files from {name}{}", ids.len(), if skipped > 0 { format!(" ({skipped} with unsafe names skipped)") } else { String::new() }));
            Ok(())
        });
    });

    let a = app.clone();
    ui.on_search_browse(move |row| {
        let peer = {
            let view = a.view.lock().expect("lock");
            view.search_shown.get(row as usize).and_then(|&i| view.search.get(i)).map(|r| r.peer.clone())
        };
        if let Some(peer) = peer {
            spawn!(a, move |app: Arc<App>| app.browse(peer));
        }
    });

    let a = app.clone();
    ui.on_browse_open(move |row| {
        let dir = {
            let mut view = a.view.lock().expect("lock");
            let b = &mut view.browse;
            match b.items.get(row as usize) {
                Some(BrowseEntry::Dir(d)) => {
                    let path = match b.stack.last() {
                        Some((_, p)) => format!("{p}/{}", d.name),
                        None => d.name.clone(),
                    };
                    b.stack.push((d.id, path));
                    Some(d.id)
                }
                _ => None,
            }
        };
        if let Some(dir) = dir {
            spawn!(a, move |app: Arc<App>| async move { app.load_dir(dir, 0).await });
        }
    });

    let a = app.clone();
    ui.on_browse_up(move || {
        let dir = {
            let mut view = a.view.lock().expect("lock");
            view.browse.stack.pop();
            view.browse.stack.last().map_or(0, |(id, _)| *id)
        };
        spawn!(a, move |app: Arc<App>| async move { app.load_dir(dir, 0).await });
    });

    let a = app.clone();
    ui.on_browse_crumb(move |depth| {
        let dir = {
            let mut view = a.view.lock().expect("lock");
            view.browse.stack.truncate(depth.max(0) as usize);
            view.browse.stack.last().map_or(0, |(id, _)| *id)
        };
        spawn!(a, move |app: Arc<App>| async move { app.load_dir(dir, 0).await });
    });

    let a = app.clone();
    ui.on_browse_download_here(move || {
        spawn!(a, move |app: Arc<App>| async move {
            let (peer, hint, (dir, path)) = {
                let view = app.view.lock().expect("lock");
                let b = &view.browse;
                (b.peer.clone(), b.hint.clone(), b.stack.last().cloned().ok_or_else(|| anyhow::anyhow!("open a folder first"))?)
            };
            let name = path.rsplit('/').next().unwrap_or("folder").to_owned();
            let p = app.svc.peer().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
            let (ids, _) = p.download_folder(&peer, hint.as_deref(), dir, &name, &app.download_dir()).await?;
            app.status(format!("Queued {} files from {name}", ids.len()));
            Ok(())
        });
    });

    let a = app.clone();
    ui.on_browse_more(move || {
        let (dir, next) = {
            let view = a.view.lock().expect("lock");
            (view.browse.stack.last().map_or(0, |(id, _)| *id), view.browse.next)
        };
        if let Some(next) = next {
            spawn!(a, move |app: Arc<App>| async move { app.load_dir(dir, next).await });
        }
    });

    let a = app.clone();
    ui.on_browse_download(move |row| {
        spawn!(a, move |app: Arc<App>| async move {
            let (peer, hint, item) = {
                let view = app.view.lock().expect("lock");
                let b = &view.browse;
                let item = match b.items.get(row as usize) {
                    Some(BrowseEntry::Dir(d)) => BrowseEntry::Dir(d.clone()),
                    Some(BrowseEntry::File(f)) => BrowseEntry::File(f.clone()),
                    None => anyhow::bail!("pick something"),
                };
                (b.peer.clone(), b.hint.clone(), item)
            };
            let p = app.svc.peer().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
            match item {
                BrowseEntry::File(f) => drop(p.download_file(&peer, hint.as_deref(), f, &app.download_dir())?),
                BrowseEntry::Dir(d) => {
                    let (ids, _) = p.download_folder(&peer, hint.as_deref(), d.id, &d.name, &app.download_dir()).await?;
                    app.status(format!("Queued {} files from {}", ids.len(), d.name));
                }
            }
            Ok(())
        });
    });

    let a = app.clone();
    ui.on_transfer_cancel(move |row| {
        if let Some(id) = a.view.lock().expect("lock").transfers.get(row as usize).copied() {
            a.svc.transfers.cancel(id);
        }
    });

    let a = app.clone();
    ui.on_transfer_retry(move |row| {
        let id = a.view.lock().expect("lock").transfers.get(row as usize).copied();
        if let (Some(id), Some(peer)) = (id, a.svc.peer()) {
            let _guard = a.rt.enter(); // retry spawns on the runtime
            transfer::retry(peer.rtc.clone(), a.svc.transfers.clone(), id);
        }
    });

    let a = app.clone();
    ui.on_transfers_show(move |filter| {
        a.view.lock().expect("lock").transfer_filter = filter;
        a.show_transfers();
    });

    let a = app.clone();
    ui.on_transfers_clear(move || a.svc.transfers.clear_finished());

    let a = app.clone();
    ui.on_user_browse(move |row| {
        let peer = a.view.lock().expect("lock").users.get(row as usize).map(|e| peer_of_key(&e.key));
        if let Some(peer) = peer {
            spawn!(a, move |app: Arc<App>| app.browse(peer));
        }
    });

    let a = app.clone();
    ui.on_user_buddy(move |row| {
        let Some(peer) = a.view.lock().expect("lock").users.get(row as usize).map(|e| peer_of_key(&e.key)) else { return };
        {
            let mut buddies = a.svc.settings.buddies.write().expect("lock");
            if !buddies.remove(&peer) {
                buddies.insert(peer);
            }
            let mut config = a.svc.config.lock().expect("lock");
            config.buddies = buddies.iter().cloned().collect();
            if let Err(e) = config.save() {
                a.status(format!("Saving settings failed: {e}"));
            }
        }
        a.show_users();
        a.show_browse();
        a.show_search();
    });

    let a = app.clone();
    ui.on_room_join(move |name| {
        let name = name.trim().to_string();
        if name.is_empty() {
            return;
        }
        spawn!(a, move |app: Arc<App>| async move {
            let rooms = app.svc.rooms.borrow().clone().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
            let mut messages = rooms.join(&name);
            let shown: SharedString = name.clone().into();
            let _ = app.ui.upgrade_in_event_loop(move |ui| {
                ui.set_room(shown);
                ui.set_room_lines(list(Vec::<RoomLine>::new()));
            });
            loop {
                let me = app.svc.peer().map(|p| p.rtc.peer_id()).unwrap_or_default();
                let lines: Vec<RoomLine> = messages
                    .borrow_and_update()
                    .iter()
                    .map(|m| {
                        let secs = m.said.ts / 1000;
                        let from = peer_of_key(&m.key);
                        RoomLine {
                            time: format!("{:02}:{:02}", secs / 3600 % 24, secs / 60 % 60).into(),
                            nick: m.said.nick.clone().into(),
                            initials: initials(&m.said.nick).into(),
                            hue: hue(&from),
                            text: m.said.text.clone().into(),
                            mine: from == me,
                        }
                    })
                    .collect();
                let _ = app.ui.upgrade_in_event_loop(move |ui| ui.set_room_lines(list(lines)));
                if messages.changed().await.is_err() {
                    return Ok(());
                }
            }
        });
    });

    let a = app.clone();
    ui.on_room_say(move |text| {
        let text = text.trim().to_string();
        let Some(ui) = a.ui.upgrade() else { return };
        let room = ui.get_room().to_string();
        if text.is_empty() || room.is_empty() {
            return;
        }
        spawn!(a, move |app: Arc<App>| async move {
            let rooms = app.svc.rooms.borrow().clone().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
            let nick = app.svc.config().nick;
            rooms.say(&room, &nick, &text).await
        });
    });

    let a = app.clone();
    ui.on_share_add(move |name, path, public| {
        let (name, path) = (name.trim().to_string(), path.trim().to_string());
        let app = a.clone();
        a.rt.spawn_blocking(move || match app.svc.index.add_root(&name, std::path::Path::new(&path), public) {
            Ok(root) => {
                app.show_shares(None);
                app.rescan(Some(root.id));
            }
            Err(e) => app.show_shares(Some(format!("Can't share {path}: {e}"))),
        });
    });

    let a = app.clone();
    ui.on_share_remove(move |row| {
        let app = a.clone();
        a.rt.spawn_blocking(move || {
            if let Some(root) = app.svc.index.roots().unwrap_or_default().get(row as usize)
                && let Err(e) = app.svc.index.remove_root(root.id)
            {
                app.status(format!("Removing the share failed: {e}"));
            }
            app.svc.update_totals();
            app.show_shares(None);
        });
    });

    let a = app.clone();
    ui.on_share_toggle(move |row| {
        let app = a.clone();
        a.rt.spawn_blocking(move || {
            if let Some(root) = app.svc.index.roots().unwrap_or_default().get(row as usize) {
                let _ = app.svc.index.set_public(root.id, !root.public);
            }
            app.svc.update_totals();
            app.show_shares(None);
        });
    });

    let a = app.clone();
    ui.on_shares_rescan(move || a.rescan(None));

    let a = app.clone();
    ui.on_settings_save(move || {
        let Some(ui) = a.ui.upgrade() else { return };
        let mut config = a.svc.config.lock().expect("lock");
        let restart = config.slots != ui.get_slots() as usize || config.freenet_url != ui.get_freenet_url().as_str();
        config.nick = ui.get_nick().trim().chars().take(freeseek_types::directory::MAX_NICK).collect();
        config.download_dir = ui.get_download_dir().to_string().into();
        config.slots = ui.get_slots().max(1) as usize;
        config.freenet_url = ui.get_freenet_url().to_string();
        config.theme = [services::Theme::System, services::Theme::Light, services::Theme::Dark][ui.get_theme().clamp(0, 2) as usize];
        *a.svc.settings.nick.write().expect("lock") = config.nick.clone();
        let nick = config.nick.clone();
        a.svc.me.send_modify(|me| me.nick = nick);
        match config.save() {
            Ok(()) if restart => a.status("Saved. Upload slots and the Freenet node take effect when freeseek starts again."),
            Ok(()) => a.status("Saved."),
            Err(e) => a.status(format!("Saving settings failed: {e}")),
        }
    });
}

/// Keeps the window in step with the services.
fn watch(app: &Arc<App>) {
    let a = app.clone();
    app.rt.spawn(async move {
        let mut transfers = a.svc.transfers.watch();
        loop {
            a.show_transfers();
            if transfers.changed().await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await; // at most 4 updates a second
        }
    });
    let a = app.clone();
    app.rt.spawn(async move {
        let mut users = a.svc.users.subscribe();
        loop {
            a.show_users();
            if users.changed().await.is_err() {
                return;
            }
        }
    });
    let a = app.clone();
    app.rt.spawn(async move {
        let (mut status, mut freenet, mut users_rx) = (a.svc.status.subscribe(), a.svc.freenet_up.subscribe(), a.svc.users.subscribe());
        loop {
            let users = a.svc.users.borrow().len();
            let online = if *freenet.borrow_and_update() { format!("Freenet: connected, {users} users") } else { "Freenet: not reachable (is a Freenet node running?)".into() };
            let current = status.borrow_and_update().clone();
            a.status(format!("{current} · {online}"));
            tokio::select! {
                r = status.changed() => if r.is_err() { return },
                r = freenet.changed() => if r.is_err() { return },
                r = users_rx.changed() => if r.is_err() { return },
            }
        }
    });
}

/// Runs freeseek until its window closes. `data`: where its state lives, if not the platform's
/// usual place.
pub fn run(node: NodeSource, data: Option<std::path::PathBuf>) -> anyhow::Result<()> {
    let running = start(node, data)?;
    running.ui.run()?;
    Ok(())
}

/// freeseek, started but not yet shown: its window, and the runtime behind it (dropping it stops
/// everything). For running the window under another event loop, as the UI tests do.
pub struct Running {
    pub ui: AppWindow,
    _rt: tokio::runtime::Runtime,
}

/// Sets freeseek up: services, the window and its wiring, and starts the background work.
pub fn start(node: NodeSource, data: Option<std::path::PathBuf>) -> anyhow::Result<Running> {
    if let Some(data) = data {
        services::set_data_dir(data);
    }
    let rt = tokio::runtime::Runtime::new()?;
    let svc = Services::new()?;
    let ui = AppWindow::new()?;
    let config = svc.config();
    ui.set_nick(config.nick.clone().into());
    ui.set_download_dir(config.download_dir.display().to_string().into());
    ui.set_slots(config.slots as i32);
    ui.set_freenet_url(config.freenet_url.clone().into());
    ui.set_theme(config.theme as i32);

    let app = Arc::new(App { svc: svc.clone(), rt: rt.handle().clone(), ui: ui.as_weak(), view: Mutex::default(), browser: tokio::sync::Mutex::new(None) });
    wire(&app, &ui);
    watch(&app);
    app.show_shares(None);
    app.rescan(None); // pick up what changed while we were away

    let a = app.clone();
    rt.spawn(async move {
        if let Err(e) = svc.run(node).await {
            a.status(format!("freeseek stopped: {e:#}"));
        }
    });
    Ok(Running { ui, _rt: rt })
}

/// Android: the activity (`MainActivity`, a NativeActivity) has started `NodeService`, which runs
/// rtc-node in its own process; we talk to it on loopback like any client.
#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
fn android_main(app: slint::android::AndroidApp) {
    let data = app.internal_data_path();
    // Nothing reads stdout on Android: the log goes beside the app's state.
    if let Some(log) = data.as_ref().and_then(|d| std::fs::OpenOptions::new().create(true).append(true).open(d.join("freeseek.log")).ok()) {
        let _ = tracing_subscriber::fmt().with_ansi(false).with_env_filter("info").with_writer(std::sync::Mutex::new(log)).try_init();
    }
    if let Err(e) = slint::android::init(app) {
        tracing::error!(error = %e, "starting Slint failed");
        return;
    }
    if let Err(e) = run(NodeSource::Url(services::ANDROID_NODE_URL.into()), data) {
        tracing::error!(error = %e, "freeseek stopped");
    }
}
