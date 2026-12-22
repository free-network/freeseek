//! Runs rtc-node as a child process: restarts it when it exits, and updates it to the latest
//! nightly once an hour while `idle` says nothing would be cut off. The node's own self-update is
//! off: on Windows it restarts as a new process, which a supervisor can't follow.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::process::{Child, Command};
use tokio::sync::watch;

use super::download;

const UPDATE_EVERY: Duration = Duration::from_secs(60 * 60);
const STOP_GRACE: Duration = Duration::from_secs(5);

pub struct Options {
    /// Where the binary goes.
    pub bin_dir: PathBuf,
    /// The node's state dir: identity, ledger, peers, and the auth cookie v3 sessions prove with.
    pub state_dir: PathBuf,
    /// Lag reports and crash reports to the libp2p-rtc project (off unless the user turns them on).
    pub reports: bool,
    /// Whether restarting the node now would cut nothing off (no transfer running).
    pub idle: Arc<dyn Fn() -> bool + Send + Sync>,
    /// A binary to run instead of the nightly (`FREESEEK_RTC_NODE`): never updated.
    pub binary: Option<PathBuf>,
    /// More rtc-node flags (tests: loopback only, no relays).
    pub extra_args: Vec<String>,
}

pub struct Supervisor {
    pub ws: SocketAddr,
    pub state_dir: PathBuf,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

fn free_port() -> Result<SocketAddr> {
    Ok(std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?)
}

fn spawn(bin: &std::path::Path, opts: &Options, ws: SocketAddr) -> Result<Child> {
    std::fs::create_dir_all(&opts.state_dir)?;
    let log_path = opts.state_dir.join("rtc-node.log");
    let log = std::fs::OpenOptions::new().create(true).append(true).open(&log_path)?;
    let reports = if opts.reports { "true" } else { "false" };
    let mut command = Command::new(bin);
    // If freeseek dies without stopping it (killed, crashed), the kernel stops the node too.
    // ponytail: Linux only; macOS and Windows have no such call, and an orphan lingers there.
    #[cfg(target_os = "linux")]
    // SAFETY: prctl is async-signal-safe, which is all pre_exec asks.
    unsafe {
        command.pre_exec(|| {
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
            Ok(())
        });
    }
    command
        .arg("--state-dir")
        .arg(&opts.state_dir)
        .args(["--ws-listen", &ws.to_string(), "--auto-update", "false", "--report", reports, "--crash-reports", reports])
        .args(&opts.extra_args)
        .stdout(log.try_clone()?)
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("starting {}", bin.display()))
}

/// Asks the node to stop (SIGTERM, so it tells its peers), and kills it if it doesn't.
async fn stop(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: signalling our own child's pid.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
        if tokio::time::timeout(STOP_GRACE, child.wait()).await.is_ok() {
            return;
        }
    }
    let _ = child.kill().await;
}

impl Supervisor {
    pub async fn start(opts: Options) -> Result<Supervisor> {
        let pinned = opts.binary.is_some();
        let mut bin = match &opts.binary {
            Some(path) => path.clone(),
            None => download::ensure(&opts.bin_dir).await?,
        };
        let ws = free_port()?;
        let mut child = spawn(&bin, &opts, ws)?;
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let state_dir = opts.state_dir.clone();
        let task = tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            let mut update = tokio::time::interval(UPDATE_EVERY);
            update.tick().await; // the first tick is now; we just fetched it
            loop {
                tokio::select! {
                    status = child.wait() => {
                        tracing::warn!(?status, "rtc-node exited; starting it again in {backoff:?}");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(60));
                    }
                    _ = update.tick() => {
                        if pinned || !(opts.idle)() {
                            continue;
                        }
                        let newer = match (download::latest_sum().await, download::file_sum(&bin)) {
                            (Ok(latest), Ok(ours)) => latest != ours,
                            (Err(e), _) | (_, Err(e)) => {
                                tracing::warn!(error = %e, "checking for a new rtc-node failed");
                                false
                            }
                        };
                        if !newer {
                            continue;
                        }
                        stop(&mut child).await;
                        match download::fetch(&opts.bin_dir).await {
                            Ok(path) => {
                                tracing::info!("updated rtc-node to the latest nightly");
                                bin = path;
                            }
                            Err(e) => tracing::warn!(error = %e, "updating rtc-node failed; keeping the old one"),
                        }
                        backoff = Duration::from_secs(1);
                    }
                    _ = stop_rx.changed() => {
                        stop(&mut child).await;
                        return;
                    }
                }
                match spawn(&bin, &opts, ws) {
                    Ok(c) => child = c,
                    Err(e) => {
                        tracing::error!(error = %e, "restarting rtc-node failed");
                        return;
                    }
                }
            }
        });
        Ok(Supervisor { ws, state_dir, stop: stop_tx, task })
    }

    /// The v3 WebSocket endpoint.
    pub fn url(&self) -> String {
        format!("ws://{}/v3", self.ws)
    }

    /// Stops the node and waits for it to exit.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
    }
}
