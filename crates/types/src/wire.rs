//! What peers send each other over libp2p-rtc channels (postcard, one message per frame).

use serde::{Deserialize, Serialize};

/// libp2p-rtc protocols (v3 scope `protocols: ["/freeseek/"]`).
pub const BROWSE: &str = "/freeseek/browse/1";
pub const SEARCH_RESULTS: &str = "/freeseek/results/1";
pub const TRANSFER: &str = "/freeseek/transfer/1";
pub const CHAT: &str = "/freeseek/chat/1";
/// Files by content, a block at a time, from whoever has them.
pub const BLOCKS: &str = "/freeseek/blocks/1";
/// Answers to [`WHO_TOPIC`].
pub const PROVIDERS: &str = "/freeseek/providers/1";
/// App topic for asking who has some content.
pub const WHO_TOPIC: &str = "/freeseek/who-has/1";
/// App topic searches are flooded on (v3 scope `topics: ["/freeseek/"]`).
pub const SEARCH_TOPIC: &str = "/freeseek/search/1";

/// What a content id points at: a raw block, or a dag-pb node (a larger file's root, or a folder).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Codec {
    Raw,
    DagPb,
}

/// A content id: a CIDv1 with a BLAKE3 multihash, reduced to what varies. The UnixFS profile
/// behind it, and its text form, are in `freeseek_core::dag`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Cid {
    pub codec: Codec,
    pub hash: [u8; 32],
}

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
    /// The content id, once the file has been hashed. Travels behind the message
    /// ([`encode_listing`]), where peers that don't know it don't look.
    #[serde(skip)]
    pub cid: Option<Cid>,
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
    /// Behind it ([`encode_with`]): whether only buddies may have the file.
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

/// Most ids in one [`Who`]: a topic message holds 64 KiB.
pub const MAX_WHO: usize = 500;
/// Most blocks one turn at an upload slot sends.
pub const TURN: usize = 16;
/// Most leaf hashes in one [`BlocksReply::Leaves`].
pub const LEAVES: usize = 32 * 1024;

/// Asks on [`WHO_TOPIC`] who has some content. Signed like a [`Query`], under
/// [`crate::WHO_DOMAIN`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Who {
    pub id: u64,
    pub cids: Vec<Cid>,
    /// The asker's `PeerId` and hint: where answers go.
    pub from: String,
    pub hint: String,
    /// Unix seconds.
    pub ts: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedWho {
    pub who: Who,
    pub sig: Vec<u8>,
}

impl Who {
    pub fn signed_data(&self) -> Vec<u8> {
        encode(self)
    }
}

/// On a [`PROVIDERS`] channel the responder opens: which of the [`Who`]'s ids it has, all or in
/// part, by position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Providers {
    pub who: u64,
    pub have: Vec<u32>,
}

/// Blocks channel: the client asks, the server answers in order. A client that wants blocks asks
/// for a `Turn`, waits for `Ready`, and only then says which: what it needs may have changed
/// while it queued.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BlocksRequest {
    /// Do you have this file, and which blocks of it? The requests below are about it. Asked
    /// again to hear what a peer that is still downloading got since.
    Have(Cid),
    /// Its leaf hashes from leaf `from`.
    Leaves { from: u32 },
    /// Wait for an upload slot.
    Turn,
    /// The answer to `Ready`: up to [`TURN`] blocks, by position. They follow as one message
    /// each, in this order, and the turn is over.
    Want(Vec<u32>),
    /// The nodes of linked folders, up to [`PAGE`] ids; needs no turn.
    Nodes(Vec<Cid>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BlocksReply {
    Have {
        size: u64,
        /// Shared with buddies only: not to be passed on.
        restricted: bool,
        blocks: Blocks,
    },
    NotFound,
    /// Up to [`LEAVES`] hashes of 32 bytes.
    Leaves(Vec<u8>),
    /// Our place in the queue for a slot (0 is next). Sent again as it moves.
    Queued { position: u32 },
    Ready,
    /// The first of the folder nodes asked for, as many as fit; `None` for those it has none of
    /// (files, that is, if it has their folder).
    Nodes { nodes: Vec<Option<Vec<u8>>>, restricted: bool },
}

/// The blocks of a file a peer has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Blocks {
    All,
    /// A bit each, lowest first.
    Some(Vec<u8>),
}

impl Blocks {
    pub fn has(&self, i: usize) -> bool {
        match self {
            Blocks::All => true,
            Blocks::Some(bits) => bits.get(i / 8).is_some_and(|b| b >> (i % 8) & 1 == 1),
        }
    }

    pub fn of(have: &[bool]) -> Blocks {
        if have.iter().all(|h| *h) {
            return Blocks::All;
        }
        Blocks::Some(have.chunks(8).map(|bits| bits.iter().enumerate().fold(0, |byte, (i, h)| byte | u8::from(*h) << i)).collect())
    }
}

/// Bytes per data message on a transfer channel.
pub const CHUNK: usize = 256 * 1024;

pub fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    postcard::to_allocvec(value).expect("wire messages serialize")
}

pub fn decode<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, postcard::Error> {
    postcard::from_bytes(bytes)
}

/// Encodes `value` with `extra` behind it. Decoding a postcard message ignores what follows it, so
/// peers from before `extra` still read `value`: how messages grow without a new protocol.
pub fn encode_with<T: Serialize, E: Serialize>(value: &T, extra: &E) -> Vec<u8> {
    let mut bytes = encode(value);
    bytes.extend(encode(extra));
    bytes
}

/// Decodes what [`encode_with`] made; `None` for the extra if the sender knew of none.
pub fn decode_with<'a, T: Deserialize<'a>, E: Deserialize<'a>>(bytes: &'a [u8]) -> Result<(T, Option<E>), postcard::Error> {
    let (value, rest) = postcard::take_from_bytes(bytes)?;
    Ok((value, if rest.is_empty() { None } else { Some(postcard::from_bytes(rest)?) }))
}

/// What listings carry behind them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListingExtra {
    /// The files' content ids, in order.
    pub cids: Vec<Option<Cid>>,
    /// Only the sharer's buddies see this.
    pub restricted: bool,
}

/// A message that lists files.
pub trait Listing {
    fn files_mut(&mut self) -> Vec<&mut FileInfo>;
}

impl Listing for BrowseResponse {
    fn files_mut(&mut self) -> Vec<&mut FileInfo> {
        match self {
            BrowseResponse::Page(page) => page.files.iter_mut().collect(),
            BrowseResponse::Walk { entries, .. } => entries.iter_mut().map(|e| &mut e.file).collect(),
            BrowseResponse::NotFound => Vec::new(),
        }
    }
}

impl Listing for Results {
    fn files_mut(&mut self) -> Vec<&mut FileInfo> {
        self.hits.iter_mut().map(|h| &mut h.file).collect()
    }
}

/// Encodes a listing with its files' content ids behind it.
pub fn encode_listing<T: Listing + Serialize>(mut listing: T, restricted: bool) -> Vec<u8> {
    let cids = listing.files_mut().iter().map(|f| f.cid).collect();
    encode_with(&listing, &ListingExtra { cids, restricted })
}

/// Decodes a listing, its files' content ids in place; and whether only buddies see it.
pub fn decode_listing<T: Listing + for<'a> Deserialize<'a>>(bytes: &[u8]) -> Result<(T, bool), postcard::Error> {
    let (mut listing, extra): (T, Option<ListingExtra>) = decode_with(bytes)?;
    let extra = extra.unwrap_or_default();
    for (file, cid) in listing.files_mut().into_iter().zip(extra.cids) {
        file.cid = cid;
    }
    Ok((listing, extra.restricted))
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
    fn content_ids_travel_behind_messages_older_peers_still_read() {
        let cid = Cid { codec: Codec::Raw, hash: [7; 32] };
        let file = |cid| FileInfo { id: 1, name: "a".into(), size: 2, mtime: 3, cid };
        let walk = |cid| BrowseResponse::Walk { entries: vec![WalkEntry { path: "x/a".into(), file: file(cid) }], next: Some(9) };
        let bytes = encode_listing(walk(Some(cid)), true);
        assert_eq!(decode_listing::<BrowseResponse>(&bytes).unwrap(), (walk(Some(cid)), true));
        // A peer that doesn't know the extra reads the message as before, and we read its.
        assert_eq!(decode::<BrowseResponse>(&bytes).unwrap(), walk(None));
        assert_eq!(decode_listing::<BrowseResponse>(&encode(&walk(None))).unwrap(), (walk(None), false));
    }

    #[test]
    fn block_maps_hold_what_they_were_made_of() {
        let have: Vec<bool> = (0..19).map(|i| i % 3 == 0).collect();
        let blocks = Blocks::of(&have);
        assert!((0..19).all(|i| blocks.has(i) == have[i]) && !blocks.has(400));
        assert_eq!(Blocks::of(&[true; 9]), Blocks::All);
    }

    #[test]
    fn unsafe_paths_are_refused() {
        assert_eq!(safe_components("Album/01 Song.flac"), Some(vec!["Album".into(), "01 Song.flac".into()]));
        for bad in ["../etc/passwd", "/abs", "a//b", "a\\..\\b", "C:x", "a/./b", "con.txt", "x/NUL", "trail.", "a\u{0}b", ""] {
            assert_eq!(safe_components(bad), None, "{bad:?}");
        }
    }
}
