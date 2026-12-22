//! What peers send each other over libp2p-rtc channels (postcard, one message per frame).

use serde::{Deserialize, Serialize};

/// libp2p-rtc protocols (v3 scope `protocols: ["/freeseek/"]`).
pub const BROWSE: &str = "/freeseek/browse/1";
pub const SEARCH_RESULTS: &str = "/freeseek/results/1";
pub const TRANSFER: &str = "/freeseek/transfer/1";
pub const CHAT: &str = "/freeseek/chat/1";
/// App topic searches are flooded on (v3 scope `topics: ["/freeseek/"]`).
pub const SEARCH_TOPIC: &str = "/freeseek/search/1";

/// Largest number of entries in one page or result batch.
pub const PAGE: u32 = 500;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirInfo {
    pub id: u64,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileInfo {
    pub id: u64,
    pub name: String,
    pub size: u64,
    /// Unix seconds.
    pub mtime: u64,
}

/// One page of a folder: its subfolders, then its files, by name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirPage {
    pub dir: u64,
    /// The folder's path under the share's virtual name, `/`-separated ("Music/Artist").
    pub path: String,
    pub dirs: Vec<DirInfo>,
    pub files: Vec<FileInfo>,
    /// Offset of the next page, if there is one.
    pub next: Option<u32>,
}

/// A search hit: a file and the folder it's in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hit {
    pub dir: u64,
    pub path: String,
    pub file: FileInfo,
}

/// A file under a folder being downloaded whole: its path relative to that folder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalkEntry {
    pub path: String,
    pub file: FileInfo,
}

/// Browse channel: the client asks, the server answers each request in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BrowseRequest {
    /// A page of a folder (0: the shares).
    List { dir: u64, offset: u32 },
    /// Every file under a folder, a page at a time, for downloading it whole.
    Walk { dir: u64, offset: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BrowseResponse {
    Page(DirPage),
    Walk { entries: Vec<WalkEntry>, next: Option<u32> },
    /// No such folder, or not shared with the asker.
    NotFound,
}

/// What a search floods on [`SEARCH_TOPIC`]. Signed by the searcher's node (domain
/// [`crate::SEARCH_DOMAIN`]), so nobody can have peers answer to someone else.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub id: u64,
    pub text: String,
    /// The searcher's `PeerId` and hint: where results go.
    pub from: String,
    pub hint: String,
    /// Unix seconds; answers go only to recent queries.
    pub ts: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedQuery {
    pub query: Query,
    pub sig: Vec<u8>,
}

impl Query {
    pub fn signed_data(&self) -> Vec<u8> {
        postcard::to_allocvec(self).expect("query serializes")
    }
}

/// Results for a query, on a [`SEARCH_RESULTS`] channel the responder opens to the searcher.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Results {
    pub query: u64,
    pub nick: String,
    pub hits: Vec<Hit>,
    /// Upload slots free now, and how many wait: for picking whom to download from.
    pub free_slots: u32,
    pub queued: u32,
}

/// Transfer channel: the client asks for one file from an offset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Get {
    pub file: u64,
    pub offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferReply {
    /// Waiting for an upload slot: our place in the queue (0 is next). Sent again as it moves.
    Queued { position: u32 },
    /// The file's size; its bytes from the offset follow as messages, then the channel closes.
    Start { size: u64 },
    Error(TransferError),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferError {
    /// Not shared (any more), or not with the asker.
    NotFound,
    /// Changed on disk since it was indexed.
    Changed,
    /// The offset is past the end.
    BadOffset,
    /// The uploader couldn't read it.
    Unreadable,
}

/// Bytes per data message on a transfer channel.
pub const CHUNK: usize = 256 * 1024;

pub fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    postcard::to_allocvec(value).expect("wire messages serialize")
}

pub fn decode<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, postcard::Error> {
    postcard::from_bytes(bytes)
}

/// A path a peer gave for a file in a folder download, as safe components to join under the
/// download folder: no `..`, no roots or drives, nothing empty, no separators inside a name, no
/// names Windows can't hold. `None` if any component is unsafe.
pub fn safe_components(path: &str) -> Option<Vec<String>> {
    const RESERVED: [&str; 22] = [
        "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9", "LPT1", "LPT2",
        "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    ];
    let parts: Vec<String> = path.split('/').map(str::to_owned).collect();
    let ok = |p: &String| {
        let stem = p.split('.').next().unwrap_or_default().to_uppercase();
        !p.is_empty()
            && p != "."
            && p != ".."
            && !p.contains(['\\', ':', '*', '?', '"', '<', '>', '|'])
            && !p.chars().any(char::is_control)
            && !p.ends_with(['.', ' '])
            && !RESERVED.contains(&stem.as_str())
    };
    parts.iter().all(ok).then_some(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsafe_paths_are_refused() {
        assert_eq!(safe_components("Album/01 Song.flac"), Some(vec!["Album".into(), "01 Song.flac".into()]));
        for bad in ["../etc/passwd", "/abs", "a//b", "a\\..\\b", "C:x", "a/./b", "con.txt", "x/NUL", "trail.", "a\u{0}b", ""] {
            assert_eq!(safe_components(bad), None, "{bad:?}");
        }
    }
}
