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
