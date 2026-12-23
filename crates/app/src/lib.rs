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
use slint::{ComponentHandle, ModelRc, SharedString, StandardListViewItem, VecModel};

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

/// A table model from rows of text; built on the UI thread (models aren't `Send`).
fn table(rows: Vec<Vec<String>>) -> ModelRc<ModelRc<StandardListViewItem>> {
    let rows: Vec<ModelRc<StandardListViewItem>> =
        rows.into_iter().map(|row| ModelRc::new(VecModel::from(row.into_iter().map(|t| StandardListViewItem::from(SharedString::from(t))).collect::<Vec<_>>()))).collect();
    ModelRc::new(VecModel::from(rows))
}

struct SearchRow {
    peer: String,
    nick: String,
    hit: Hit,
    free_slots: u32,
}

enum BrowseItem {
    Dir(DirInfo),
    File(FileInfo),
}

#[derive(Default)]
struct BrowseState {
    peer: String,
    hint: Option<String>,
    /// Folders we went into: (id, path). Empty: the user's shares.
    stack: Vec<(u64, String)>,
    items: Vec<BrowseItem>,
    next: Option<u32>,
}

#[derive(Default)]
struct View {
    search: Vec<SearchRow>,
    current: Option<Search>,
    browse: BrowseState,
    transfers: Vec<u64>,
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
        let view = self.view.lock().expect("lock");
        let rows: Vec<Vec<String>> = view.search.iter().map(|r| vec![r.nick.clone(), r.hit.path.clone(), r.hit.file.name.clone(), size(r.hit.file.size), r.free_slots.to_string()]).collect();
        let users: std::collections::HashSet<&str> = view.search.iter().map(|r| r.peer.as_str()).collect();
        let info: SharedString = format!("{} files from {} users", rows.len(), users.len()).into();
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            ui.set_search_rows(table(rows));
            ui.set_search_info(info);
        });
    }

    fn show_browse(&self) {
        let view = self.view.lock().expect("lock");
        let b = &view.browse;
        let rows: Vec<Vec<String>> = b
            .items
            .iter()
            .map(|item| match item {
                BrowseItem::Dir(d) => vec![format!("📁 {}", d.name), String::new()],
                BrowseItem::File(f) => vec![f.name.clone(), size(f.size)],
            })
            .collect();
        let user: SharedString = if b.peer.is_empty() { SharedString::new() } else { format!("{} ({})", self.nick_of(&b.peer), b.peer).into() };
        let path: SharedString = b.stack.last().map(|(_, p)| p.clone()).unwrap_or_default().into();
        let more = b.next.is_some();
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            ui.set_browse_rows(table(rows));
            ui.set_browse_user(user);
            ui.set_browse_path(path);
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
            b.items.extend(page.dirs.into_iter().map(BrowseItem::Dir));
            b.items.extend(page.files.into_iter().map(BrowseItem::File));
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
        let list = self.svc.transfers.snapshot();
        let rows: Vec<Vec<String>> = list
            .iter()
            .map(|t| {
                let percent = (t.done * 100).checked_div(t.size).unwrap_or(100);
                let state = match &t.state {
                    State::Connecting => "connecting".into(),
                    State::Queued(n) => format!("queued (#{})", n + 1),
                    State::Active => "transferring".into(),
                    State::Done => "done".into(),
                    State::Failed(e) => format!("failed: {e}"),
                    State::Cancelled => "cancelled".into(),
                };
                let arrow = if t.direction == Direction::Download { "↓" } else { "↑" };
                let eta = if t.state == State::Active { eta(t.size.saturating_sub(t.done), t.speed) } else { String::new() };
                vec![arrow.into(), self.nick_of(&t.peer), t.name.clone(), format!("{percent}% of {}", size(t.size)), format!("{}/s", size(t.speed)), eta, state]
            })
            .collect();
        self.view.lock().expect("lock").transfers = list.iter().map(|t| t.id).collect();
        let _ = self.ui.upgrade_in_event_loop(move |ui| ui.set_transfer_rows(table(rows)));
    }

    fn show_users(&self) {
        let users = self.svc.users.borrow().clone();
        let buddies = self.svc.settings.buddies.read().expect("lock").clone();
        let rows: Vec<Vec<String>> = users
            .iter()
            .map(|e| {
                let p = &e.profile;
                let buddy = if buddies.contains(&peer_of_key(&e.key)) { "yes" } else { "" };
                vec![p.nick.clone(), p.files.to_string(), size(p.bytes), ago(p.seen), buddy.into()]
            })
            .collect();
        self.view.lock().expect("lock").users = users;
        let _ = self.ui.upgrade_in_event_loop(move |ui| ui.set_user_rows(table(rows)));
    }

    fn show_shares(&self, status: Option<String>) {
        let roots = self.svc.index.roots().unwrap_or_default();
        let rows: Vec<Vec<String>> = roots.iter().map(|r| vec![r.name.clone(), r.path.display().to_string(), if r.public { "everyone" } else { "buddies" }.into()]).collect();
        let (files, bytes) = self.svc.index.totals(freeseek_core::index::Access::ALL).unwrap_or_default();
        let status: SharedString = status.unwrap_or_else(|| format!("{files} files, {} shared", size(bytes))).into();
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            ui.set_share_rows(table(rows));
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
    ui.on_search_download(move |row| {
        spawn!(a, move |app: Arc<App>| async move {
            let (peer, file) = {
                let view = app.view.lock().expect("lock");
                let r = view.search.get(row as usize).ok_or_else(|| anyhow::anyhow!("pick a file"))?;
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
                let r = view.search.get(row as usize).ok_or_else(|| anyhow::anyhow!("pick a file"))?;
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
        let peer = a.view.lock().expect("lock").search.get(row as usize).map(|r| r.peer.clone());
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
                Some(BrowseItem::Dir(d)) => {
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
                    Some(BrowseItem::Dir(d)) => BrowseItem::Dir(d.clone()),
                    Some(BrowseItem::File(f)) => BrowseItem::File(f.clone()),
                    None => anyhow::bail!("pick something"),
                };
                (b.peer.clone(), b.hint.clone(), item)
            };
            let p = app.svc.peer().ok_or_else(|| anyhow::anyhow!("not online yet"))?;
            match item {
                BrowseItem::File(f) => drop(p.download_file(&peer, hint.as_deref(), f, &app.download_dir())?),
                BrowseItem::Dir(d) => {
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
                ui.set_room_lines(ModelRc::new(VecModel::from(Vec::<SharedString>::new())));
            });
            loop {
                let lines: Vec<String> = messages
                    .borrow_and_update()
                    .iter()
                    .map(|m| {
                        let secs = m.said.ts / 1000;
                        format!("[{:02}:{:02}] {}: {}", secs / 3600 % 24, secs / 60 % 60, m.said.nick, m.said.text)
                    })
                    .collect();
                let _ = app.ui.upgrade_in_event_loop(move |ui| {
                    ui.set_room_lines(ModelRc::new(VecModel::from(lines.into_iter().map(SharedString::from).collect::<Vec<_>>())));
                });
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
