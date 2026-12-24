//! The window's settings (settings.json) and its [`Service`] (freeseek-core).

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use freeseek_core::freenet;
use freeseek_core::index::Index;
use freeseek_core::service::{RunOptions, Service};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub nick: String,
    pub download_dir: PathBuf,
    pub slots: usize,
    pub freenet_url: String,
    pub buddies: Vec<String>,
    /// Pass on what we download.
    pub reprovide: bool,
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
            reprovide: true,
            reports: false,
            theme: Theme::System,
        }
    }
}

pub use freeseek_core::service::NodeSource;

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

/// The app's state, shared by the window's callbacks: its settings and the running service.
pub struct Services {
    pub config: Mutex<Config>,
    service: Arc<Service>,
}

impl std::ops::Deref for Services {
    type Target = Service;
    fn deref(&self) -> &Service {
        &self.service
    }
}

impl Services {
    pub fn new() -> Result<Arc<Services>> {
        let config = Config::load();
        let p = paths();
        std::fs::create_dir_all(&p.data)?;
        let index = Arc::new(Index::open(&p.data.join("index.db")).context("opening the share index")?);
        let service = Service::new(index, &config.nick, config.buddies.iter().cloned())?;
        service.set_reprovide(config.reprovide);
        Ok(Arc::new(Services { config: Mutex::new(config), service }))
    }

    pub fn service(&self) -> Arc<Service> {
        self.service.clone()
    }

    pub fn config(&self) -> Config {
        self.config.lock().expect("lock").clone()
    }

    pub async fn run(self: Arc<Self>, node: NodeSource) -> Result<()> {
        let config = self.config();
        let opts = RunOptions { node, data: paths().data, reports: config.reports, freenet_url: config.freenet_url, slots: config.slots };
        self.service.clone().run(opts).await
    }
}
