//! Everything behind the window: settings, the share index, rtc-node, the peer protocols and
//! Freenet. Started once; rtc-node sessions are re-established when the node restarts.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use freeseek_core::freenet::{self, Freenet, Me, Rooms};
use freeseek_core::index::{Access, Index};
use freeseek_core::peer::{Peer, Settings};
use freeseek_core::rtc::client::Auth;
use freeseek_core::rtc::supervisor::{Options, Supervisor};
use freeseek_core::rtc::Rtc;
use freeseek_core::transfer::Transfers;
use freeseek_types::directory::Entry;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub nick: String,
    pub download_dir: PathBuf,
    pub slots: usize,
    pub freenet_url: String,
    pub buddies: Vec<String>,
    /// Lag and crash reports to the libp2p-rtc project.
    pub reports: bool,
    pub theme: Theme,
}

/// In the order of the Settings tab's theme choices.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Theme {
    #[default]
    System,
    Light,
    Dark,
}

impl Default for Config {
    fn default() -> Self {
        // ponytail: the nick's tag needs no randomness to speak of; the clock's nanoseconds do.
        let tag = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos()) & 0xffff;
        let downloads = directories::UserDirs::new().and_then(|u| u.download_dir().map(|d| d.join("freeseek"))).unwrap_or_else(|| paths().data.join("downloads"));
        Config {
            nick: format!("user-{tag:04x}"),
            download_dir: downloads,
            slots: 3,
            freenet_url: freenet::DEFAULT_URL.into(),
            buddies: Vec::new(),
            reports: false,
            theme: Theme::System,
        }
    }
}

/// Where rtc-node comes from.
pub enum NodeSource {
    /// Download the nightly and run it as a child process (desktops), with these extra flags
    /// (tests: loopback only).
    Spawn(Vec<String>),
    /// One that runs already, at this `/v3` URL, in a state dir we can read (Android's
    /// `NodeService`).
    Url(String),
}

/// `NodeService` runs rtc-node with this `ws-listen` (not 7700: libp2p-rtc's own app uses that).
#[cfg_attr(not(target_os = "android"), allow(dead_code))]
pub const ANDROID_NODE_URL: &str = "ws://127.0.0.1:7711/v3";

static DATA_DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

/// Keeps settings and data in `dir` (Android: the app's internal storage).
pub fn set_data_dir(dir: PathBuf) {
    let _ = DATA_DIR.set(dir);
}

pub struct Paths {
    pub config: PathBuf,
    pub data: PathBuf,
}

pub fn paths() -> Paths {
    if let Some(dir) = DATA_DIR.get() {
        return Paths { config: dir.clone(), data: dir.clone() };
    }
    match directories::ProjectDirs::from("net", "free-network", "freeseek") {
        Some(dirs) => Paths { config: dirs.config_dir().to_owned(), data: dirs.data_dir().to_owned() },
        None => {
            let home = std::env::current_dir().unwrap_or_default().join(".freeseek");
            Paths { config: home.clone(), data: home }
        }
    }
}

impl Config {
    fn file() -> PathBuf {
        paths().config.join("settings.json")
    }

    pub fn load() -> Config {
        match std::fs::read(Self::file()) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|e| {
                tracing::warn!(error = %e, "settings.json doesn't parse; starting from defaults");
                Config::default()
            }),
            Err(_) => Config::default(),
        }
    }

    pub fn save(&self) -> Result<()> {
        let file = Self::file();
        std::fs::create_dir_all(file.parent().expect("a parent"))?;
        let partial = file.with_extension("json.partial");
        std::fs::write(&partial, serde_json::to_vec_pretty(self)?)?;
        std::fs::rename(partial, file)?;
        Ok(())
    }
}

/// The app's state, shared by the window's callbacks.
pub struct Services {
    pub config: Mutex<Config>,
    pub index: Arc<Index>,
    pub transfers: Arc<Transfers>,
    pub settings: Arc<Settings>,
    /// The current peer, once rtc-node is up (replaced when its session is re-established).
    pub peer: watch::Sender<Option<Arc<Peer>>>,
    pub users: watch::Sender<Vec<Entry>>,
    pub rooms: watch::Sender<Option<Rooms>>,
    pub me: watch::Sender<Me>,
    pub status: watch::Sender<String>,
    pub freenet_up: watch::Sender<bool>,
}

impl Services {
    pub fn new() -> Result<Arc<Services>> {
        let config = Config::load();
        let p = paths();
        std::fs::create_dir_all(&p.data)?;
        let index = Arc::new(Index::open(&p.data.join("index.db")).context("opening the share index")?);
        let (files, bytes) = index.totals(Access::PUBLIC)?;
        let settings = Arc::new(Settings { nick: RwLock::new(config.nick.clone()), buddies: RwLock::new(config.buddies.iter().cloned().collect::<HashSet<_>>()) });
        Ok(Arc::new(Services {
            me: watch::channel(Me { nick: config.nick.clone(), files, bytes }).0,
            config: Mutex::new(config),
            index,
            transfers: Arc::new(Transfers::default()),
            settings,
            peer: watch::channel(None).0,
            users: watch::channel(Vec::new()).0,
            rooms: watch::channel(None).0,
            status: watch::channel("Starting…".into()).0,
            freenet_up: watch::channel(false).0,
        }))
    }

    pub fn peer(&self) -> Option<Arc<Peer>> {
        self.peer.borrow().clone()
    }

    pub fn config(&self) -> Config {
        self.config.lock().expect("lock").clone()
    }

    /// Refreshes what our directory entry says about our shares.
    pub fn update_totals(&self) {
        if let Ok((files, bytes)) = self.index.totals(Access::PUBLIC) {
            self.me.send_modify(|me| (me.files, me.bytes) = (files, bytes));
        }
    }

    /// Starts rtc-node and keeps a session with it, the peer protocols on top, and Freenet.
    pub async fn run(self: Arc<Self>, node: NodeSource) -> Result<()> {
        let p = paths();
        let config = self.config();
        // Held for as long as we run: dropping it stops the node.
        let (_supervisor, url) = match node {
            NodeSource::Spawn(extra_args) => {
                self.status.send_replace("Getting rtc-node from the libp2p-rtc nightly release…".into());
                let transfers = self.transfers.clone();
                let supervisor = Supervisor::start(Options {
                    bin_dir: p.data.join("rtc-node"),
                    state_dir: p.data.join("rtc-node").join("state"),
                    reports: config.reports,
                    idle: Arc::new(move || transfers.idle()),
                    binary: std::env::var_os("FREESEEK_RTC_NODE").map(Into::into),
                    extra_args,
                })
                .await
                .context("starting rtc-node")?;
                let url = supervisor.url();
                (Some(supervisor), url)
            }
            NodeSource::Url(url) => (None, url),
        };

        let freenet = Freenet::start(config.freenet_url.clone());
        let mut up = freenet.connected();
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                me.freenet_up.send_replace(*up.borrow_and_update());
                if up.changed().await.is_err() {
                    return;
                }
            }
        });

        loop {
            self.status.send_replace("Connecting to rtc-node…".into());
            let rtc = connect(&url).await;
            let peer = Peer::start(rtc.clone(), self.index.clone(), self.settings.clone(), self.transfers.clone(), config.slots).await?;
            self.peer.send_replace(Some(peer));
            self.rooms.send_replace(Some(Rooms::new(freenet.clone(), rtc.clone())));
            self.status.send_replace(format!("Online as {}", rtc.peer_id()));
            let directory = tokio::spawn(freenet::run_directory(freenet.clone(), rtc.clone(), self.me.subscribe(), self.users.clone()));
            rtc.closed().await;
            directory.abort();
            self.peer.send_replace(None);
            self.status.send_replace("rtc-node went away; reconnecting…".into());
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

async fn connect(url: &str) -> Rtc {
    loop {
        match Rtc::connect(url, "freeseek", Auth::Cookie, |_| {}).await {
            Ok((rtc, _)) => return rtc,
            Err(e) => {
                tracing::debug!(error = %e, "rtc-node not ready yet");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}
