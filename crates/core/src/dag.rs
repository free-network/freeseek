//! Content ids: files and folders as IPFS UnixFS, every block hashed with BLAKE3.
//!
//! One fixed profile, so the same bytes always get the same id: raw 1 MiB leaves under a
//! balanced tree of dag-pb nodes with up to 1024 links; a file of one block is that raw block.
//! It's what `ipfs add --cid-version=1 --raw-leaves --hash=blake3 --chunker=size-1048576
//! --max-file-links=1024` makes, for folders too (up to its sharding threshold). Changing
//! anything here changes every id.
//!
//! Since the profile is fixed, a file's leaf hashes and size are its whole tree: peers send
//! those, and [`Dag::new`] arriving at the wanted root proves them.

use std::io::Read;

use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use freeseek_types::wire::{Cid, Codec};
use ipld_dagpb::{PbLink, PbNode};

/// Bytes per leaf.
pub const BLOCK: usize = 1024 * 1024;
/// Largest file we deal in: its leaf hashes are held in memory (32 MB per TB).
pub const MAX_FILE: u64 = 16 << 40;
/// Links per node.
const WIDTH: usize = 1024;
/// Largest folder node we make or take (tens of thousands of entries).
// ponytail: folders are single nodes; HAMT sharding if someone links a bigger folder.
pub const MAX_NODE: usize = 4 * 1024 * 1024;

const BLAKE3: u64 = 0x1e;
const RAW: u64 = 0x55;
const DAG_PB: u64 = 0x70;

pub type Hash = [u8; 32];

pub fn hash(block: &[u8]) -> Hash {
    *blake3::hash(block).as_bytes()
}

fn to_cid(cid: &Cid) -> cid::Cid {
    let codec = match cid.codec {
        Codec::Raw => RAW,
        Codec::DagPb => DAG_PB,
    };
    cid::Cid::new_v1(codec, cid::multihash::Multihash::wrap(BLAKE3, &cid.hash).expect("32 bytes fit"))
}

fn from_cid(cid: &cid::Cid) -> Result<Cid> {
    let codec = match cid.codec() {
        RAW => Codec::Raw,
        DAG_PB => Codec::DagPb,
        other => bail!("{cid}: codec {other:#x} is neither raw nor dag-pb"),
    };
    if cid.version() != cid::Version::V1 || cid.hash().code() != BLAKE3 {
        bail!("{cid} isn't a CIDv1 with a BLAKE3 hash");
    }
    Ok(Cid { codec, hash: cid.hash().digest().try_into().map_err(|_| anyhow!("{cid}: not a 32 byte hash"))? })
}

/// The id as IPFS writes it (`bafk…`, `bafy…`).
pub fn format(cid: &Cid) -> String {
    to_cid(cid).to_string()
}

pub fn parse(text: &str) -> Result<Cid> {
    from_cid(&text.parse()?)
}

/// How many leaves a file of `size` bytes has.
pub fn leaf_count(size: u64) -> u64 {
    size.div_ceil(BLOCK as u64).max(1)
}

/// How long leaf `i` of a file of `size` bytes is.
pub fn leaf_len(size: u64, i: u64) -> usize {
    size.saturating_sub(i * BLOCK as u64).min(BLOCK as u64) as usize
}

/// A file's tree: its root, and the leaf hashes everything else follows from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dag {
    pub root: Cid,
    pub leaves: Vec<Hash>,
    /// Bytes of all blocks, as links to the file say.
    pub tsize: u64,
}

fn varint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

#[derive(Clone, Copy)]
struct Node {
    cid: Cid,
    tsize: u64,
    size: u64,
}

/// The node over `children`.
fn node(children: &[Node]) -> Node {
    let size = children.iter().map(|c| c.size).sum();
    // UnixFS's Data message: type = File, filesize, blocksizes.
    let mut data = vec![0x08, 2, 0x18];
    varint(size, &mut data);
    for child in children {
        data.push(0x20);
        varint(child.size, &mut data);
    }
    let links = children.iter().map(|c| PbLink { cid: to_cid(&c.cid), name: Some(String::new()), size: Some(c.tsize) }).collect();
    let block = PbNode { links, data: Some(data.into()) }.into_bytes();
    Node { cid: Cid { codec: Codec::DagPb, hash: hash(&block) }, tsize: block.len() as u64 + children.iter().map(|c| c.tsize).sum::<u64>(), size }
}

fn leaf(hash: Hash, len: u64) -> Node {
    Node { cid: Cid { codec: Codec::Raw, hash }, tsize: len, size: len }
}

impl Dag {
    /// The tree over `leaves` (one per [`BLOCK`]) of a file of `size` bytes.
    pub fn new(leaves: Vec<Hash>, size: u64) -> Dag {
        let mut level: Vec<Node> = leaves.iter().enumerate().map(|(i, hash)| leaf(*hash, leaf_len(size, i as u64) as u64)).collect();
        while level.len() > 1 {
            level = level.chunks(WIDTH).map(node).collect();
        }
        let root = level.pop().expect("a file has at least one leaf");
        Dag { root: root.cid, leaves, tsize: root.tsize }
    }

    /// Hashes a file read to its end; `each` runs after every block and stops it by returning
    /// false (`None` then). Returns the bytes read, too.
    pub fn read(mut from: impl Read, mut each: impl FnMut() -> bool) -> std::io::Result<Option<(Dag, u64)>> {
        let (mut leaves, mut size, mut block) = (Vec::new(), 0, Vec::with_capacity(BLOCK));
        loop {
            block.clear();
            let n = from.by_ref().take(BLOCK as u64).read_to_end(&mut block)?;
            if n > 0 || leaves.is_empty() {
                leaves.push(hash(&block));
                size += n as u64;
            }
            if n < BLOCK {
                return Ok(Some((Dag::new(leaves, size), size)));
            }
            if !each() {
                return Ok(None);
            }
        }
    }
}

/// Bytes of all blocks of a file of `size` bytes (at most [`MAX_FILE`]): what a link to it
/// carries, which depends on nothing else.
pub fn tsize(size: u64) -> u64 {
    // All nodes of a level are alike but the last, and a node's length doesn't depend on hashes.
    let mut count = leaf_count(size) as usize;
    let (mut full, mut last) = (leaf([0; 32], BLOCK as u64), leaf([0; 32], leaf_len(size, count as u64 - 1) as u64));
    while count > 1 {
        let mut children = vec![full; (count - 1) % WIDTH + 1];
        *children.last_mut().expect("not empty") = last;
        last = node(&children);
        if count > WIDTH {
            full = node(&vec![full; WIDTH]);
        }
        count = count.div_ceil(WIDTH);
    }
    last.tsize
}

/// An entry of a folder node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Link {
    pub name: String,
    pub cid: Cid,
    pub tsize: u64,
}

/// UnixFS's Data message for a folder: type = Directory.
const DIRECTORY: [u8; 2] = [0x08, 1];

/// A folder's node: its id, its block, and the bytes of all blocks under it.
pub fn folder(entries: Vec<Link>) -> Result<(Cid, Vec<u8>, u64)> {
    let below: u64 = entries.iter().map(|e| e.tsize).sum();
    let links = entries.into_iter().map(|e| PbLink { cid: to_cid(&e.cid), name: Some(e.name), size: Some(e.tsize) }).collect();
    let block = PbNode { links, data: Some(Bytes::from_static(&DIRECTORY)) }.into_bytes();
    if block.len() > MAX_NODE {
        bail!("too many files in one folder to link it");
    }
    let tsize = below + block.len() as u64;
    Ok((Cid { codec: Codec::DagPb, hash: hash(&block) }, block, tsize))
}

/// Reads the folder node `cid` from a block a peer sent, checking it is that.
pub fn read_folder(cid: &Cid, block: Vec<u8>) -> Result<Vec<Link>> {
    if cid.codec != Codec::DagPb || block.len() > MAX_NODE || hash(&block) != cid.hash {
        bail!("the peer sent something else than folder {}", format(cid));
    }
    let node = PbNode::from_bytes(block.into())?;
    if node.data.as_deref() != Some(&DIRECTORY) {
        bail!("{} isn't a plain folder", format(cid));
    }
    node.links
        .into_iter()
        .map(|l| Ok(Link { name: l.name.unwrap_or_default(), cid: from_cid(&l.cid)?, tsize: l.size.unwrap_or_default() }))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i % 251) as u8).collect()
    }

    fn dag(data: &[u8]) -> Dag {
        Dag::read(data, || true).unwrap().unwrap().0
    }

    /// The ids Kubo 0.43 gives the same bytes with the options in the module's docs.
    #[test]
    fn ids_are_those_ipfs_makes() {
        for (n, id) in [
            (0, "bafkr4ifpcne3t5pzugtkaqcn5i3nzskjtpfslsnnyejlpte2spfoihzsmi"),
            (5, "bafkr4ifubncn7wl6pkcktfvjdl4lqumiyzwbe2kaxj5k2lt242zykqbkui"),
            (BLOCK, "bafkr4iduzncb7uehozgktq3jjwtuf27dbs7lgbqkc4ajzkayexd2ruidim"),
            (BLOCK + 1, "bafyb4icils6plsswydxopwrpbejdiv5yuhdfxwe3yhfh7xjoeon332v6ru"),
            (3 * BLOCK + 123, "bafyb4ifnkirssghptapf3tibqo7m3cbt5ksjz57ibnlqqjqfr42yrd3ts4"),
        ] {
            let d = dag(&bytes(n));
            assert_eq!(format(&d.root), id, "{n} bytes");
            assert_eq!(parse(id).unwrap(), d.root);
            assert_eq!(d.leaves.len() as u64, leaf_count(n as u64));
            assert_eq!(d.tsize, tsize(n as u64));
        }
        for size in [1023, 1024, 1025, 2048, 2049, 5000].map(|n| n * BLOCK as u64 + 9) {
            assert_eq!(tsize(size), Dag::new(vec![[0; 32]; leaf_count(size) as usize], size).tsize, "{size} bytes");
        }
        // Two levels of nodes: 1025 blocks of zeros and a bit.
        let zeros = std::io::Read::take(std::io::repeat(0), 1025 * BLOCK as u64 + 7);
        assert_eq!(format(&Dag::read(zeros, || true).unwrap().unwrap().0.root), "bafyb4iggtnaido6lbeb7verrjmda46bi6my54lsu4ea3lxgij5fpueztmu");
    }

    #[test]
    fn folders_are_those_ipfs_makes_and_read_back() {
        let link = |name: &str, data: &[u8]| {
            let d = dag(data);
            Link { name: name.into(), cid: d.root, tsize: d.tsize }
        };
        let (sub, _, sub_size) = folder(vec![link("a b.txt", b"hi")]).unwrap();
        assert_eq!(format(&sub), "bafyb4iazqtzkuzfgr3gg5lvrqso6q7nixfqxkus65v4ez5hhpcjpbxot3y");
        let mut entries: Vec<Link> = [0, 5, BLOCK, BLOCK + 1, 3 * BLOCK + 123].map(|n| link(&n.to_string(), &bytes(n))).to_vec();
        entries.push(Link { name: "sub".into(), cid: sub, tsize: sub_size });
        let (root, block, _) = folder(entries.clone()).unwrap();
        assert_eq!(format(&root), "bafyb4ih4laps5p7arltwquh5clqxmdrzbt4zcsmat2fjcs6ijm7hrzd2bi");

        let mut read = read_folder(&root, block.clone()).unwrap();
        read.sort_by_key(|l| l.name.clone());
        entries.sort_by_key(|l| l.name.clone());
        assert_eq!(read, entries);
        let mut forged = block;
        *forged.last_mut().unwrap() ^= 1;
        assert!(read_folder(&root, forged).is_err());
        assert!(parse("bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku").is_err(), "SHA-256 isn't ours");
    }
}
