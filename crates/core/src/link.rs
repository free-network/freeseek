//! Links to files and folders by content: `freeseek:<cid>?name=…&size=…`, with `&type=folder`
//! for folders. Whoever opens one asks the network who has the content; no peer is named in it.
//!
//! A folder's link leads to its UnixFS node ([`crate::dag::folder`]), made when the link is and
//! served by whoever made or opened it. It's the folder as it was then.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Error, Result, anyhow, bail};
use freeseek_types::wire::{self, BLOCKS, BlocksReply, BlocksRequest, Cid, Codec, FileInfo, PAGE, WalkEntry};
use tokio::time::{Instant, timeout_at};

use crate::dag;
use crate::index::Access;
use crate::peer::Peer;
use crate::transfer::{self, DownloadRequest};

pub const SCHEME: &str = "freeseek:";
/// Folders within folders, and entries under one link: more is refused.
const MAX_DEPTH: usize = 64;
const MAX_ENTRIES: usize = 200_000;
/// How long to look for someone who has a linked folder.
const FIND: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Link {
    pub cid: Cid,
    pub name: String,
    pub size: u64,
    pub folder: bool,
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query.append_pair("name", &self.name).append_pair("size", &self.size.to_string());
        if self.folder {
            query.append_pair("type", "folder");
        }
        write!(f, "{SCHEME}{}?{}", dag::format(&self.cid), query.finish())
    }
}

impl FromStr for Link {
    type Err = Error;

    fn from_str(text: &str) -> Result<Link> {
        let rest = text.trim().strip_prefix(SCHEME).ok_or_else(|| anyhow!("not a {SCHEME} link"))?;
        let (cid, query) = rest.split_once('?').ok_or_else(|| anyhow!("the link is cut short"))?;
        let query: HashMap<String, String> = url::form_urlencoded::parse(query.as_bytes()).into_owned().collect();
        let name = query.get("name").ok_or_else(|| anyhow!("the link has no name"))?;
        if wire::safe_components(name).is_none_or(|p| p.len() != 1) {
            bail!("the link's name isn't safe to save as: {name:?}");
        }
        let link = Link {
            cid: dag::parse(cid).map_err(|e| anyhow!("the link's id is broken: {e}"))?,
            name: name.clone(),
            size: query.get("size").and_then(|s| s.parse().ok()).ok_or_else(|| anyhow!("the link has no size"))?,
            folder: query.get("type").is_some_and(|t| t == "folder"),
        };
        if link.folder && link.cid.codec != Codec::DagPb {
            bail!("the link's id isn't a folder's");
        }
        Ok(link)
    }
}

/// The link to a listed file.
pub fn file(file: &FileInfo) -> Result<Link> {
    let cid = file.cid.ok_or_else(|| anyhow!("{} has no content id yet; try again once it's hashed", file.name))?;
    Ok(Link { cid, name: file.name.clone(), size: file.size, folder: false })
}

/// A folder's nodes, by id.
pub type Nodes = Vec<(Cid, Vec<u8>)>;

/// The link to a folder with `entries` (as a walk lists them), and the nodes behind it.
pub fn folder(name: &str, entries: Vec<WalkEntry>) -> Result<(Link, Nodes)> {
    #[derive(Default)]
    struct Folder {
        folders: BTreeMap<String, Folder>,
        files: BTreeMap<String, dag::Link>,
    }
    fn build(folder: Folder, nodes: &mut Nodes) -> Result<(Cid, u64)> {
        let mut links: Vec<dag::Link> = folder.files.into_values().collect();
        for (name, sub) in folder.folders {
            let (cid, tsize) = build(sub, nodes)?;
            links.push(dag::Link { name, cid, tsize });
        }
        let (cid, block, tsize) = dag::folder(links)?;
        nodes.push((cid, block));
        Ok((cid, tsize))
    }

    let unhashed = entries.iter().filter(|e| e.file.cid.is_none()).count();
    if unhashed > 0 {
        bail!("{unhashed} files in {name} have no content id yet; try again once they're hashed");
    }
    let (mut root, mut size) = (Folder::default(), 0u64);
    for entry in entries {
        let mut parts = wire::safe_components(&entry.path).ok_or_else(|| anyhow!("can't link a name others can't save: {:?}", entry.path))?;
        if parts.len() > MAX_DEPTH {
            bail!("folders too deep to link");
        }
        let file = parts.pop().expect("at least one");
        if entry.file.size > dag::MAX_FILE {
            bail!("{file} is too large to link");
        }
        let mut at = &mut root;
        for part in parts {
            at = at.folders.entry(part).or_default();
        }
        size = size.saturating_add(entry.file.size);
        // The size is the lister's word; the id settles what's downloaded.
        let link = dag::Link { name: file.clone(), cid: entry.file.cid.expect("counted above"), tsize: dag::tsize(entry.file.size) };
        at.files.insert(file, link);
    }
    let mut nodes = Vec::new();
    let (cid, _) = build(root, &mut nodes)?;
    Ok((Link { cid, name: name.into(), size, folder: true }, nodes))
}

/// A linked folder's files.
struct Listing {
    /// Path under the folder, id, and the size at most.
    files: Vec<(String, Cid, u64)>,
    nodes: Nodes,
    skipped: usize,
    restricted: bool,
}

/// What opening a link started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Opened {
    /// The downloads' ids.
    pub ids: Vec<u64>,
    /// Entries left out for their unsafe names.
    pub skipped: usize,
}

impl Peer {
    /// Downloads what `link` leads to into `dir`, from whoever has it.
    pub async fn open_link(self: &Arc<Self>, link: &Link, dir: &Path) -> Result<Opened> {
        let request = |peer: &str, name: &str, cid: Cid, size: u64, about: bool, dest: std::path::PathBuf| DownloadRequest {
            peer: peer.into(),
            hint: None,
            also: Vec::new(),
            about,
            file: FileInfo { id: 0, name: name.into(), size, mtime: 0, cid: Some(cid) },
            dest,
        };
        if !link.folder {
            let ids = vec![transfer::download(self, request("", &link.name, link.cid, link.size, false, dir.join(&link.name)))];
            return Ok(Opened { ids, skipped: 0 });
        }
        // The link may be one we made or opened before: then we have the folder's nodes.
        let mut found = None;
        let (until, mut tried) = (Instant::now() + FIND, HashSet::new());
        let mut why = anyhow!("nobody online has this folder");
        loop {
            let from = match &mut found {
                None if tried.is_empty() => String::new(),
                None => {
                    found = Some(self.find(link.cid));
                    continue;
                }
                Some(found) => match timeout_at(until, found.recv()).await {
                    Ok(Some(from)) => from,
                    _ => return Err(why),
                },
            };
            if !tried.insert(from.clone()) {
                continue;
            }
            let listing = match timeout_at(until + FIND, self.linked_files(&from, link.cid)).await.unwrap_or_else(|_| Err(anyhow!("listing the folder took too long"))) {
                Ok(listing) => listing,
                Err(_) if from.is_empty() => continue,
                Err(e) => {
                    tracing::info!(peer = %from, error = %e, "can't list a linked folder from this peer");
                    why = e;
                    continue;
                }
            };
            if !from.is_empty() && !listing.restricted && self.settings.reprovide.load(Ordering::Relaxed) {
                let (index, nodes) = (self.index.clone(), listing.nodes);
                tokio::task::spawn_blocking(move || index.store_nodes(&nodes, None, false)).await??;
            }
            let ids = listing
                .files
                .into_iter()
                .map(|(path, cid, size)| {
                    let dest = path.split('/').fold(dir.join(&link.name), |p, part| p.join(part));
                    transfer::download(self, request(&from, path.rsplit('/').next().unwrap_or(&path), cid, size, true, dest))
                })
                .collect();
            return Ok(Opened { ids, skipped: listing.skipped });
        }
    }

    /// Everything under the linked folder `root`, from `peer`, who has its nodes (empty: from us).
    async fn linked_files(self: &Arc<Self>, peer: &str, root: Cid) -> Result<Listing> {
        let mut ch = if peer.is_empty() { None } else { Some(self.rtc.open(peer, BLOCKS, None).await?) };
        let mut listing = Listing { files: Vec::new(), nodes: Vec::new(), skipped: 0, restricted: false };
        // Level by level: entries that may be folders, with their paths ("" is the root).
        let mut level = vec![(String::new(), root, 0)];
        let (mut entries, mut depth) = (0, 0);
        while !level.is_empty() {
            depth += 1;
            if depth > MAX_DEPTH {
                bail!("the linked folder is nested too deep");
            }
            let mut ids: Vec<Cid> = level.iter().map(|(_, cid, _)| *cid).collect();
            ids.sort();
            ids.dedup();
            let mut folders: HashMap<Cid, Vec<dag::Link>> = HashMap::new();
            let mut left = ids.as_slice();
            while !left.is_empty() {
                let asked = &left[..left.len().min(PAGE as usize)];
                let reply = match &mut ch {
                    Some(ch) => crate::swarm::ask(ch, BlocksRequest::Nodes(asked.to_vec())).await?,
                    None => {
                        let (us, asked) = (self.clone(), asked.to_vec());
                        tokio::task::spawn_blocking(move || us.nodes(&asked, Access::ALL)).await??
                    }
                };
                let BlocksReply::Nodes { nodes, restricted } = reply else { bail!("unexpected answer") };
                if nodes.is_empty() || nodes.len() > asked.len() {
                    bail!("the peer sent {} nodes for {}", nodes.len(), asked.len());
                }
                listing.restricted |= restricted;
                left = &left[nodes.len()..];
                for (cid, block) in asked.iter().zip(nodes) {
                    if let Some(block) = block {
                        folders.insert(*cid, dag::read_folder(cid, block.clone())?);
                        listing.nodes.push((*cid, block));
                    }
                }
            }
            let mut next = Vec::new();
            for (path, cid, tsize) in level {
                let Some(links) = folders.get(&cid) else {
                    if path.is_empty() {
                        bail!("the peer doesn't have the folder any more");
                    }
                    listing.files.push((path, cid, tsize));
                    continue;
                };
                for link in links {
                    entries += 1;
                    if entries > MAX_ENTRIES {
                        bail!("more than {MAX_ENTRIES} files behind one link");
                    }
                    if wire::safe_components(&link.name).is_none_or(|p| p.len() != 1) {
                        listing.skipped += 1;
                        continue;
                    }
                    let path = if path.is_empty() { link.name.clone() } else { format!("{path}/{}", link.name) };
                    match link.cid.codec {
                        Codec::Raw => listing.files.push((path, link.cid, link.tsize)),
                        Codec::DagPb => next.push((path, link.cid, link.tsize)),
                    }
                }
            }
            level = next;
        }
        if let Some(ch) = ch {
            let _ = ch.close().await;
        }
        Ok(listing)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RAW: &str = "bafkr4ifubncn7wl6pkcktfvjdl4lqumiyzwbe2kaxj5k2lt242zykqbkui";
    const FOLDER: &str = "bafyb4iazqtzkuzfgr3gg5lvrqso6q7nixfqxkus65v4ez5hhpcjpbxot3y";

    #[test]
    fn links_read_back_and_broken_or_unsafe_ones_are_refused() {
        let link = Link { cid: dag::parse(RAW).unwrap(), name: "50% & más.flac".into(), size: 5, folder: false };
        assert_eq!(link.to_string().parse::<Link>().unwrap(), link);
        let link = Link { cid: dag::parse(FOLDER).unwrap(), name: "An Album".into(), size: 5, folder: true };
        assert_eq!(link.to_string(), format!("freeseek:{FOLDER}?name=An+Album&size=5&type=folder"));
        assert_eq!(format!("  {link}\n").parse::<Link>().unwrap(), link);
        for bad in [
            "http://example.com".to_string(),
            format!("freeseek:{RAW}"),
            format!("freeseek:{RAW}?name=a"),
            format!("freeseek:{RAW}?name=..&size=1"),
            format!("freeseek:{RAW}?name=a%2Fb&size=1"),
            format!("freeseek:{RAW}?name=a&size=1&type=folder"),
            "freeseek:bafyoops?name=a&size=1".to_string(),
        ] {
            assert!(bad.parse::<Link>().is_err(), "{bad}");
        }
    }

    #[test]
    fn folder_links_hold_nested_folders_and_wait_for_hashes() {
        let file = |path: &str, cid| WalkEntry { path: path.into(), file: FileInfo { id: 1, name: String::new(), size: 2, mtime: 0, cid } };
        let hi = Some(Cid { codec: Codec::Raw, hash: dag::hash(b"hi") });
        let (link, nodes) = folder("f", vec![file("x/sub/a b.txt", hi), file("x/top.txt", hi)]).unwrap();
        assert_eq!((link.size, nodes.len()), (4, 3));
        assert!(nodes.iter().any(|(cid, _)| dag::format(cid) == FOLDER), "sub is the folder Kubo makes of it");
        assert_eq!(nodes.last().unwrap().0, link.cid);
        assert!(folder("f", vec![file("a", None)]).unwrap_err().to_string().contains("1 files"));
        assert!(folder("f", vec![file("../a", hi)]).is_err());
        let mut huge = file("a", hi);
        huge.file.size = u64::MAX;
        assert!(folder("f", vec![huge]).is_err());
        assert!(folder("f", vec![file(&format!("{}f", "d/".repeat(100_000)), hi)]).is_err(), "no deep recursion");
    }
}
