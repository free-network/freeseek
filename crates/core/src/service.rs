//! freeseek running: the share index, rtc-node (started or found), the peer protocols on top and
//! Freenet. The window and the daemon both run one. Started once; rtc-node sessions are
//! re-established when the node restarts.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use freeseek_types::directory::Entry;
use tokio::sync::watch;

use crate::freenet::{self, Freenet, Me, Rooms};
use crate::index::{Access, Index};
use crate::peer::{Peer, Settings};
use crate::rtc::client::Auth;
use crate::rtc::supervisor::{Options, Supervisor};
use crate::rtc::Rtc;
use crate::transfer::Transfers;

/// Where rtc-node comes from.
pub enum NodeSource {
    /// Download the nightly and run it as a child process (desktops, servers), with these extra
    /// flags (tests: loopback only).
    Spawn(Vec<String>),
    /// One that runs already, at this `/v3` URL, in a state dir we can read (Android's
    /// `NodeService`).
    Url(String),
}

/// How to run: fixed for as long as the service runs.
pub struct RunOptions {
    pub node: NodeSource,
    /// rtc-node's binary and state go under `<data>/rtc-node`.
    pub data: PathBuf,
    /// Lag and crash reports to the libp2p-rtc project.
    pub reports: bool,
    pub freenet_url: String,
    pub slots: usize,
}

pub struct Service {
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

impl Service {
    pub fn new(index: Arc<Index>, nick: &str, buddies: impl IntoIterator<Item = String>) -> Result<Arc<Service>> {
        let (files, bytes) = index.totals(Access::PUBLIC)?;
        let settings = Arc::new(Settings::new(nick, buddies));
        Ok(Arc::new(Service {
            me: watch::channel(Me { nick: nick.into(), files, bytes }).0,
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

    /// Our nick, for peers and the directory.
    pub fn set_nick(&self, nick: &str) {
        *self.settings.nick.write().expect("lock") = nick.into();
        self.me.send_modify(|me| me.nick = nick.into());
    }

    /// Whether to pass on what we download.
    pub fn set_reprovide(&self, on: bool) {
        self.settings.reprovide.store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Refreshes what our directory entry says about our shares.
    pub fn update_totals(&self) {
        if let Ok((files, bytes)) = self.index.totals(Access::PUBLIC) {
            self.me.send_modify(|me| (me.files, me.bytes) = (files, bytes));
        }
    }

    /// Starts rtc-node and keeps a session with it, the peer protocols on top, and Freenet.
    pub async fn run(self: Arc<Self>, opts: RunOptions) -> Result<()> {
        tokio::spawn(crate::hash::run(self.index.clone()));
        // Held for as long as we run: dropping it stops the node.
        let (_supervisor, url) = match opts.node {
            NodeSource::Spawn(extra_args) => {
                self.status.send_replace("Getting rtc-node from the libp2p-rtc nightly release…".into());
                let transfers = self.transfers.clone();
                let supervisor = Supervisor::start(Options {
                    bin_dir: opts.data.join("rtc-node"),
                    state_dir: opts.data.join("rtc-node").join("state"),
                    reports: opts.reports,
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

        let freenet = Freenet::start(opts.freenet_url.clone());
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
            let peer = Peer::start(rtc.clone(), self.index.clone(), self.settings.clone(), self.transfers.clone(), opts.slots).await?;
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
