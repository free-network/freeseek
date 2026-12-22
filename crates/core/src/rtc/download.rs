//! Fetches rtc-node from the nightly release, checked against the release's `SHA256SUMS`.

use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use sha2::{Digest, Sha256};

pub const RELEASE: &str = "https://github.com/free-network/libp2p-rtc/releases/download/nightly";

/// The nightly asset for this machine. Android loads the `.so` build instead (its own app code).
pub fn asset() -> Result<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Ok("rtc-node-linux-x86_64"),
        ("linux", "aarch64") => Ok("rtc-node-linux-aarch64"),
        ("macos", "aarch64") => Ok("rtc-node-macos-aarch64"),
        ("windows", "x86_64") => Ok("rtc-node-windows-x86_64.exe"),
        (os, arch) => bail!("libp2p-rtc publishes no rtc-node for {os} on {arch}"),
    }
}

fn hex(bytes: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(bytes)
}

/// `name`'s SHA-256 in a `SHA256SUMS` file (`<hex>  <name>` lines).
pub fn sum_for(sums: &str, name: &str) -> Option<String> {
    sums.lines().find_map(|line| {
        let (sum, file) = line.split_once(char::is_whitespace)?;
        (file.trim_start().trim_start_matches('*') == name).then(|| sum.to_lowercase())
    })
}

async fn get(client: &reqwest::Client, url: &str) -> Result<Vec<u8>> {
    let response = client.get(url).send().await.with_context(|| format!("fetching {url}"))?.error_for_status()?;
    Ok(response.bytes().await?.to_vec())
}

fn client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder().user_agent(concat!("freeseek/", env!("CARGO_PKG_VERSION"))).build()?)
}

/// The SHA-256 the release lists for this machine's asset.
pub async fn latest_sum() -> Result<String> {
    let sums = String::from_utf8(get(&client()?, &format!("{RELEASE}/SHA256SUMS")).await?)?;
    sum_for(&sums, asset()?).ok_or_else(|| anyhow!("SHA256SUMS doesn't list {}", asset().unwrap_or_default()))
}

pub fn file_sum(path: &Path) -> Result<String> {
    Ok(hex(&Sha256::digest(std::fs::read(path)?)))
}

/// Downloads the current nightly into `dir` and returns its path, unless the binary there is
/// already that one. Written beside and renamed into place, so a half download never runs.
pub async fn fetch(dir: &Path) -> Result<PathBuf> {
    let name = asset()?;
    let path = dir.join(name);
    let want = latest_sum().await?;
    if path.exists() && file_sum(&path)? == want {
        return Ok(path);
    }
    tracing::info!(%name, "downloading rtc-node from the libp2p-rtc nightly release");
    let bytes = get(&client()?, &format!("{RELEASE}/{name}")).await?;
    let got = hex(&Sha256::digest(&bytes));
    if got != want {
        bail!("{name} from the release has SHA-256 {got}, SHA256SUMS says {want}");
    }
    std::fs::create_dir_all(dir)?;
    let partial = dir.join(format!("{name}.partial"));
    std::fs::write(&partial, &bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&partial, std::fs::Permissions::from_mode(0o755))?;
    }
    std::fs::rename(&partial, &path)?;
    Ok(path)
}

/// The binary in `dir` if there is one, else the nightly, fetched.
pub async fn ensure(dir: &Path) -> Result<PathBuf> {
    let path = dir.join(asset()?);
    if path.exists() { Ok(path) } else { fetch(dir).await }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_are_found_by_name() {
        let sums = "abc123  rtc-node-linux-x86_64\nDEF456 *rtc-node-windows-x86_64.exe\n";
        assert_eq!(sum_for(sums, "rtc-node-linux-x86_64").as_deref(), Some("abc123"));
        assert_eq!(sum_for(sums, "rtc-node-windows-x86_64.exe").as_deref(), Some("def456"));
        assert_eq!(sum_for(sums, "rtc-node-linux"), None);
    }
}
