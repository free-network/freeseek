//! freeseek without a window: shares the folders a TOML file names, answers searches and
//! browses, serves uploads. `freeseekd` and `freeseek --daemon` both run [`main`].
//!
//! The file is the truth: on start and on reload (SIGHUP) the index's shares become exactly its
//! `[[share]]`s, and nick and buddies follow it; nothing is written back. Shares are rescanned
//! every `rescan_minutes`. With a `web_password` it also serves the window to browsers
//! ([`crate::web`]): searching, downloading (to `download_dir`), chat, and Shares and Settings,
//! which edit the file (comments and layout kept) and apply it as a reload does.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;

use crate::index::{Index, Root};
use crate::service::{NodeSource, RunOptions, Service};
use crate::transfer::{Direction, State};
use crate::view::{Host, View};
use freeseek_types::ui;

pub const USAGE: &str = "usage: freeseekd [--config <file.toml>]

Shares the folders the config names, headless. Default config: ";

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// What peers and the directory call us.
    pub nick: String,
    #[serde(default = "default_slots")]
    pub slots: usize,
    #[serde(default = "default_freenet_url")]
    pub freenet_url: String,
    /// Peer ids that may see buddies-only shares.
    #[serde(default)]
    pub buddies: Vec<String>,
    /// Pass on what the web UI downloads, by content, to whoever asks.
    #[serde(default = "yes")]
    pub reprovide: bool,
    /// Lag and crash reports to the libp2p-rtc project.
    #[serde(default)]
    pub reports: bool,
    /// The index and rtc-node's state; relative paths are from the config's folder.
    pub data_dir: Option<PathBuf>,
    /// Minutes between rescans of every share; 0: only on start and reload.
    #[serde(default = "default_rescan")]
    pub rescan_minutes: u64,
    /// Where downloads from the web UI go; default `<data_dir>/downloads`.
    pub download_dir: Option<PathBuf>,
    /// The web UI's address; it's served only with a `web_password`. Plain HTTP: anything but
    /// loopback belongs behind a TLS proxy.
    #[serde(default = "default_web_listen")]
    pub web_listen: String,
    pub web_password: Option<String>,
    #[serde(default, rename = "share")]
    pub shares: Vec<Share>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Share {
    /// The name peers see.
    pub name: String,
    /// The folder, shared with everything below it; relative paths are from the config's folder.
    pub path: PathBuf,
    /// Everyone (the default), or only buddies.
    #[serde(default = "yes")]
    pub public: bool,
}

fn default_slots() -> usize {
    3
}
fn default_freenet_url() -> String {
    crate::freenet::DEFAULT_URL.into()
}
fn default_rescan() -> u64 {
    60
}
fn default_web_listen() -> String {
    "127.0.0.1:7720".into()
}
fn yes() -> bool {
    true
}

impl Config {
    /// Reads and checks `file`, with relative paths resolved against its folder.
    pub fn load(file: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(file).with_context(|| format!("reading {}", file.display()))?;
        let mut config: Config = toml::from_str(&text).with_context(|| format!("parsing {}", file.display()))?;
        let base = file.parent().unwrap_or(Path::new("."));
        for share in &mut config.shares {
            share.path = base.join(&share.path);
        }
        config.data_dir = config.data_dir.map(|d| base.join(d));
        config.download_dir = config.download_dir.map(|d| base.join(d));
        config.check()?;
        Ok(config)
    }

    fn check(&self) -> Result<()> {
        let nick = self.nick.trim();
        if nick.is_empty() || nick.chars().count() > freeseek_types::directory::MAX_NICK {
            bail!("nick must be 1 to {} characters", freeseek_types::directory::MAX_NICK);
        }
        if self.slots == 0 {
            bail!("slots must be at least 1");
        }
        if self.web_password.as_deref() == Some("") {
            bail!("web_password is empty: leave it out to serve no web UI");
        }
        let mut names = HashSet::new();
        for share in &self.shares {
            if !names.insert(share.name.as_str()) {
                bail!("two shares are called {:?}", share.name);
            }
            if !share.path.is_dir() {
                bail!("share {:?}: {} is not a folder", share.name, share.path.display());
            }
        }
        Ok(())
    }
}

/// Makes the index's shares exactly `shares`; returns the ids of those added (or moved), which
/// need a first scan.
pub fn sync_shares(index: &Index, shares: &[Share]) -> Result<Vec<i64>> {
    let wanted: HashMap<&str, &Share> = shares.iter().map(|s| (s.name.as_str(), s)).collect();
    let mut have = HashSet::new();
    let mut added = Vec::new();
    for root in index.roots()? {
        let Some(share) = wanted.get(root.name.as_str()) else {
            tracing::info!(share = %root.name, "no longer in the config: unshared");
            index.remove_root(root.id)?;
            continue;
        };
        if std::fs::canonicalize(&share.path)? != root.path {
            tracing::info!(share = %root.name, path = %share.path.display(), "moved: indexing it anew");
            index.remove_root(root.id)?;
            continue; // added below
        }
        if share.public != root.public {
            tracing::info!(share = %root.name, public = share.public, "visibility changed");
            index.set_public(root.id, share.public)?;
        }
        have.insert(root.name);
    }
    for share in shares.iter().filter(|s| !have.contains(&s.name)) {
        let root = index.add_root(&share.name, &share.path, share.public)?;
        tracing::info!(share = %share.name, path = %root.path.display(), public = share.public, "shared");
        added.push(root.id);
    }
    Ok(added)
}

pub struct Daemon {
    pub service: Arc<Service>,
    file: PathBuf,
    config: Mutex<Config>,
    data: PathBuf,
    /// The web UI's view logic and address, once it serves one.
    view: OnceLock<Arc<View>>,
    web: OnceLock<std::net::SocketAddr>,
}

impl Daemon {
    /// Loads `file`, opens the index (in its `data_dir`, else `default_data`) and makes its
    /// shares the config's. Nothing runs yet.
    pub fn open(file: &Path, default_data: &Path) -> Result<Arc<Daemon>> {
        let config = Config::load(file)?;
        let data = config.data_dir.clone().unwrap_or_else(|| default_data.to_owned());
        std::fs::create_dir_all(&data).with_context(|| format!("creating {}", data.display()))?;
        let index = Arc::new(Index::open(&data.join("index.db")).context("opening the share index")?);
        sync_shares(&index, &config.shares)?;
        let service = Service::new(index, config.nick.trim(), config.buddies.iter().cloned())?;
        service.set_reprovide(config.reprovide);
        Ok(Arc::new(Daemon { service, file: file.to_owned(), config: Mutex::new(config), data, view: OnceLock::new(), web: OnceLock::new() }))
    }

    pub fn config(&self) -> Config {
        self.config.lock().expect("lock").clone()
    }

    /// Where the web UI listens, once it does.
    pub fn web_addr(&self) -> Option<std::net::SocketAddr> {
        self.web.get().copied()
    }

    fn download_dir(&self) -> PathBuf {
        self.config().download_dir.unwrap_or_else(|| self.data.join("downloads"))
    }

    /// Makes `new` the config: shares, nick and buddies follow it; returns the shares to scan.
    /// Blocks (the index).
    fn apply(&self, new: Config) -> Result<Vec<i64>> {
        let added = sync_shares(&self.service.index, &new.shares)?;
        let old = std::mem::replace(&mut *self.config.lock().expect("lock"), new.clone());
        if new.nick != old.nick {
            self.service.set_nick(new.nick.trim());
        }
        self.service.set_reprovide(new.reprovide);
        *self.service.settings.buddies.write().expect("lock") = new.buddies.iter().cloned().collect();
        for (what, changed) in [
            ("slots", new.slots != old.slots),
            ("freenet_url", new.freenet_url != old.freenet_url),
            ("data_dir", new.data_dir != old.data_dir),
            ("reports", new.reports != old.reports),
            ("web_listen", new.web_listen != old.web_listen),
            ("web_password", new.web_password != old.web_password),
        ] {
            if changed {
                tracing::warn!(setting = what, "changed: takes effect when freeseekd starts again");
            }
        }
        self.service.update_totals();
        if let Some(view) = self.view.get() {
            view.show_shares(None);
        }
        Ok(added)
    }

    /// Re-reads the config and applies it. A config that doesn't load changes nothing.
    pub async fn reload(self: &Arc<Self>) -> Result<()> {
        let daemon = self.clone();
        let added = tokio::task::spawn_blocking(move || daemon.apply(Config::load(&daemon.file)?)).await??;
        self.scan(Some(added)).await;
        tracing::info!(file = %self.file.display(), "config reloaded");
        Ok(())
    }

    /// Changes the config file (keeping its comments and layout), then applies it. A change that
    /// makes it invalid isn't written. Blocks.
    fn edit(&self, change: impl FnOnce(&mut toml_edit::DocumentMut) -> Result<()>) -> Result<Vec<i64>> {
        let text = std::fs::read_to_string(&self.file).with_context(|| format!("reading {}", self.file.display()))?;
        let mut doc: toml_edit::DocumentMut = text.parse().with_context(|| format!("parsing {}", self.file.display()))?;
        change(&mut doc)?;
        // Checked where it will live: relative paths are from that folder.
        let next = self.file.with_extension("toml.next");
        std::fs::write(&next, doc.to_string())?;
        let config = Config::load(&next).inspect_err(|_| drop(std::fs::remove_file(&next)))?;
        std::fs::rename(&next, &self.file)?;
        tracing::info!(file = %self.file.display(), "config changed from the web UI");
        self.apply(config)
    }

    /// Scans shares (`only` these ids, or all) and republishes our totals.
    pub async fn scan(&self, only: Option<Vec<i64>>) {
        let index = self.service.index.clone();
        let done = tokio::task::spawn_blocking(move || {
            for root in index.roots().unwrap_or_default().into_iter().filter(|r| only.as_ref().is_none_or(|ids| ids.contains(&r.id))) {
                match index.scan(root.id, |_| {}) {
                    Ok(s) => tracing::info!(share = %root.name, files = s.files, dirs = s.dirs, skipped = s.skipped, "scanned"),
                    Err(e) => tracing::warn!(share = %root.name, error = %e, "scan failed"),
                }
            }
        })
        .await;
        if let Err(e) = done {
            tracing::error!(error = %e, "the scan panicked");
        }
        self.service.update_totals();
        if let Some(view) = self.view.get() {
            view.show_shares(None);
        }
    }

    /// Runs until SIGTERM or Ctrl-C: the service, rescans, reloads on SIGHUP, and logs what
    /// happens.
    pub async fn run(self: Arc<Self>, node: NodeSource) -> Result<()> {
        let config = self.config();
        let opts = RunOptions { node, data: self.data.clone(), reports: config.reports, freenet_url: config.freenet_url.clone(), slots: config.slots };
        let mut service = tokio::spawn(self.service.clone().run(opts));
        tokio::spawn(log_events(self.service.clone()));
        if let Some(password) = config.web_password.clone() {
            let listener = tokio::net::TcpListener::bind(&config.web_listen).await.with_context(|| format!("listening on {}", config.web_listen))?;
            let addr = listener.local_addr()?;
            let _ = self.web.set(addr);
            let host = Arc::new(DaemonHost(Arc::downgrade(&self)));
            let view = self.view.get_or_init(|| View::start(self.service.clone(), host, tokio::runtime::Handle::current())).clone();
            if !crate::web::bundled() {
                tracing::error!("this freeseekd was built without its web UI (run scripts/web.sh, then build again): the page only says so");
            }
            if !addr.ip().is_loopback() {
                tracing::warn!(%addr, "the web UI is plain HTTP: put a TLS proxy in front of it");
            }
            tracing::info!(url = %format!("http://{addr}/"), "web UI");
            tokio::spawn(async move {
                if let Err(e) = crate::web::serve(listener, &password, view).await {
                    tracing::error!(error = %e, "the web UI stopped");
                }
            });
        }
        self.scan(None).await;
        let every = Duration::from_secs(config.rescan_minutes.max(1) * 60);
        let mut rescan = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        let mut hangup = Signal::hangup()?;
        let mut terminate = Signal::terminate()?;
        loop {
            tokio::select! {
                _ = rescan.tick(), if config.rescan_minutes > 0 => self.scan(None).await,
                _ = hangup.recv() => if let Err(e) = self.reload().await {
                    tracing::error!(error = format!("{e:#}"), "the config doesn't load; keeping the old one");
                },
                _ = terminate.recv() => return Ok(()),
                _ = tokio::signal::ctrl_c() => return Ok(()),
                ended = &mut service => return Err(match ended {
                    Ok(Err(e)) => e,
                    Ok(Ok(())) => anyhow!("the service stopped"),
                    Err(e) => e.into(),
                }),
            }
        }
    }
}

/// The web UI's settings and shares live in the config file.
struct DaemonHost(Weak<Daemon>);

impl DaemonHost {
    fn daemon(&self) -> Result<Arc<Daemon>> {
        self.0.upgrade().ok_or_else(|| anyhow!("the daemon is stopping"))
    }
}

/// Sets `item` to `value`, keeping the comments and spacing around the old value.
fn put(item: &mut toml_edit::Item, value: impl Into<toml_edit::Value>) {
    let mut value = value.into();
    if let Some(old) = item.as_value() {
        *value.decor_mut() = old.decor().clone();
    }
    *item = toml_edit::Item::Value(value);
}

fn shares_of(doc: &mut toml_edit::DocumentMut) -> Result<&mut toml_edit::ArrayOfTables> {
    doc.entry("share").or_insert(toml_edit::Item::ArrayOfTables(Default::default())).as_array_of_tables_mut().ok_or_else(|| anyhow!("share isn't a list of [[share]] tables"))
}

impl Host for DaemonHost {
    fn settings(&self) -> ui::Settings {
        let Ok(daemon) = self.daemon() else { return ui::Settings::default() };
        let c = daemon.config();
        ui::Settings { nick: c.nick.clone(), download_dir: daemon.download_dir().display().to_string(), slots: c.slots as i32, freenet_url: c.freenet_url, theme: None, reprovide: c.reprovide }
    }

    fn save_settings(&self, s: ui::Settings) -> Result<String> {
        let daemon = self.daemon()?;
        let old = daemon.config();
        daemon.edit(|doc| {
            put(&mut doc["nick"], s.nick.trim());
            put(&mut doc["slots"], i64::from(s.slots.max(1)));
            put(&mut doc["freenet_url"], &s.freenet_url);
            put(&mut doc["download_dir"], &s.download_dir);
            put(&mut doc["reprovide"], s.reprovide);
            Ok(())
        })?;
        let restart = old.slots != s.slots.max(1) as usize || old.freenet_url != s.freenet_url;
        Ok(if restart { "Saved. Upload slots and the Freenet node take effect when freeseekd starts again.".into() } else { "Saved.".into() })
    }

    fn download_dir(&self) -> PathBuf {
        self.daemon().map(|d| d.download_dir()).unwrap_or_default()
    }

    fn save_buddies(&self, buddies: &HashSet<String>) -> Result<()> {
        let mut sorted: Vec<&String> = buddies.iter().collect();
        sorted.sort();
        self.daemon()?.edit(|doc| {
            put(&mut doc["buddies"], sorted.into_iter().map(String::as_str).collect::<toml_edit::Array>());
            Ok(())
        })?;
        Ok(())
    }

    fn add_share(&self, name: &str, path: &Path, public: bool) -> Result<i64> {
        let daemon = self.daemon()?;
        let path = path.to_str().ok_or_else(|| anyhow!("{} isn't UTF-8", path.display()))?.to_owned();
        daemon.edit(|doc| {
            let mut table = toml_edit::Table::new();
            table["name"] = toml_edit::value(name);
            table["path"] = toml_edit::value(path);
            table["public"] = toml_edit::value(public);
            shares_of(doc)?.push(table);
            Ok(())
        })?;
        daemon.service.index.roots()?.into_iter().find(|r| r.name == name).map(|r| r.id).ok_or_else(|| anyhow!("{name} wasn't shared"))
    }

    fn remove_share(&self, root: &Root) -> Result<()> {
        self.daemon()?.edit(|doc| {
            shares_of(doc)?.retain(|t| t.get("name").and_then(|n| n.as_str()) != Some(root.name.as_str()));
            Ok(())
        })?;
        Ok(())
    }

    fn set_share_public(&self, root: &Root, public: bool) -> Result<()> {
        self.daemon()?.edit(|doc| {
            let table = shares_of(doc)?.iter_mut().find(|t| t.get("name").and_then(|n| n.as_str()) == Some(root.name.as_str())).ok_or_else(|| anyhow!("{} isn't in the config", root.name))?;
            put(&mut table["public"], public);
            Ok(())
        })?;
        Ok(())
    }
}

/// SIGHUP and SIGTERM on Unix; on Windows neither comes (Ctrl-C still stops it).
struct Signal(#[cfg(unix)] tokio::signal::unix::Signal);

impl Signal {
    #[cfg(unix)]
    fn hangup() -> Result<Signal> {
        Ok(Signal(tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?))
    }
    #[cfg(unix)]
    fn terminate() -> Result<Signal> {
        Ok(Signal(tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?))
    }
    #[cfg(unix)]
    async fn recv(&mut self) {
        self.0.recv().await;
    }
    #[cfg(not(unix))]
    fn hangup() -> Result<Signal> {
        Ok(Signal())
    }
    #[cfg(not(unix))]
    fn terminate() -> Result<Signal> {
        Ok(Signal())
    }
    #[cfg(not(unix))]
    async fn recv(&mut self) {
        std::future::pending::<()>().await
    }
}

/// The log is the daemon's only window: status, Freenet, the directory and uploads.
async fn log_events(service: Arc<Service>) {
    let (mut status, mut freenet, mut users, mut transfers) = (service.status.subscribe(), service.freenet_up.subscribe(), service.users.subscribe(), service.transfers.watch());
    let mut states: HashMap<u64, &'static str> = HashMap::new();
    let mut known_users = usize::MAX;
    let mut freenet_up = None;
    loop {
        tokio::select! {
            r = status.changed() => { if r.is_err() { return } tracing::info!("{}", *status.borrow_and_update()); }
            r = freenet.changed() => {
                if r.is_err() { return }
                // Each reconnect attempt re-sends the same value: only a change is news.
                let up = *freenet.borrow_and_update();
                if freenet_up != Some(up) {
                    freenet_up = Some(up);
                    tracing::info!(connected = up, "Freenet");
                }
            }
            r = users.changed() => {
                if r.is_err() { return }
                let n = users.borrow_and_update().len();
                if n != known_users {
                    known_users = n;
                    tracing::info!(users = n, "directory");
                }
            }
            r = transfers.changed() => {
                if r.is_err() { return }
                for t in service.transfers.snapshot().into_iter().filter(|t| t.direction == Direction::Upload) {
                    let state = match &t.state {
                        State::Connecting | State::Queued(_) => "queued",
                        State::Active => "uploading",
                        State::Done => "done",
                        State::Failed(_) => "failed",
                        State::Cancelled => "cancelled",
                    };
                    if states.insert(t.id, state) != Some(state) {
                        match &t.state {
                            State::Failed(e) => tracing::warn!(file = %t.name, to = %t.peer, error = %e, "upload failed"),
                            _ => tracing::info!(file = %t.name, to = %t.peer, bytes = t.size, "upload {state}"),
                        }
                    }
                }
            }
        }
    }
}

/// The command line of `freeseekd` and `freeseek --daemon`: `[--config <file>]`.
pub fn main(args: impl IntoIterator<Item = String>) -> Result<()> {
    let dirs = directories::ProjectDirs::from("net", "free-network", "freeseek").ok_or_else(|| anyhow!("no home folder to keep the config and data in"))?;
    let mut file = dirs.config_dir().join("freeseekd.toml");
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" | "-c" => file = args.next().ok_or_else(|| anyhow!("--config needs a file"))?.into(),
            "--help" | "-h" => {
                println!("{USAGE}{}", file.display());
                return Ok(());
            }
            other => bail!("unknown argument {other:?}\n\n{USAGE}{}", file.display()),
        }
    }
    let daemon = Daemon::open(&file, &dirs.data_dir().join("daemon"))?;
    tracing::info!(config = %file.display(), "freeseekd starting");
    tokio::runtime::Runtime::new()?.block_on(daemon.run(NodeSource::Spawn(Vec::new())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configs_load_relative_paths_and_defaults_and_refuse_mistakes() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("music")).unwrap();
        let file = dir.path().join("d.toml");
        std::fs::write(&file, "nick = \"box\"\n[[share]]\nname = \"Music\"\npath = \"music\"\n").unwrap();
        let c = Config::load(&file).unwrap();
        assert_eq!((c.slots, c.rescan_minutes, c.shares[0].public, c.reprovide), (3, 60, true, true));
        assert_eq!(c.shares[0].path, dir.path().join("music"));
        for bad in ["nick = \"\"", "nick = \"x\"\nslot = 2", "nick = \"x\"\n[[share]]\nname = \"A\"\npath = \"nope\""] {
            std::fs::write(&file, bad).unwrap();
            assert!(Config::load(&file).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_index_follows_the_shares() {
        let dir = tempfile::tempdir().unwrap();
        for d in ["a", "b", "c"] {
            std::fs::create_dir(dir.path().join(d)).unwrap();
        }
        let index = Index::open(&dir.path().join("i.db")).unwrap();
        let share = |name: &str, path: &str, public| Share { name: name.into(), path: dir.path().join(path), public };
        assert_eq!(sync_shares(&index, &[share("A", "a", true), share("B", "b", true)]).unwrap().len(), 2);
        assert!(sync_shares(&index, &[share("A", "a", true), share("B", "b", true)]).unwrap().is_empty(), "no changes, no scans");
        // B goes, A turns buddies-only, C comes, and A moving to c re-adds it.
        sync_shares(&index, &[share("A", "a", false), share("C", "c", true)]).unwrap();
        let roots: Vec<(String, bool)> = index.roots().unwrap().into_iter().map(|r| (r.name, r.public)).collect();
        assert_eq!(roots, [("A".into(), false), ("C".into(), true)]);
        assert_eq!(sync_shares(&index, &[share("A", "c", false), share("C", "c", true)]).unwrap().len(), 1);
    }
}
