//! rtc-node on loopback for tests: `FREESEEK_RTC_NODE` if set (a local libp2p-rtc build), else
//! the nightly, downloaded.

use std::sync::Arc;
use std::time::Duration;

use freeseek_core::rtc::client::Auth;
use freeseek_core::rtc::supervisor::{Options, Supervisor};
use freeseek_core::rtc::Rtc;
use tokio::time::timeout;

pub const T: Duration = Duration::from_secs(30);

pub async fn node(dir: &std::path::Path) -> (Supervisor, Rtc) {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let opts = Options {
        bin_dir: std::env::temp_dir().join("freeseek-test-bin"),
        state_dir: dir.to_owned(),
        reports: false,
        idle: Arc::new(|| true),
        binary: std::env::var_os("FREESEEK_RTC_NODE").map(Into::into),
        extra_args: ["--listen", "/ip4/127.0.0.1/tcp/0", "--dns", "false", "--auto-relay", "false", "--upnp", "false", "--mdns", "false", "--mesh-peers", "0"]
            .map(String::from)
            .to_vec(),
    };
    let sup = Supervisor::start(opts).await.unwrap();
    let rtc = timeout(T, async {
        loop {
            match Rtc::connect(&sup.url(), "freeseek test", Auth::Cookie, |_| panic!("no ui for our own node")).await {
                Ok((rtc, _)) => return rtc,
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
    })
    .await
    .expect("rtc-node never came up");
    (sup, rtc)
}

