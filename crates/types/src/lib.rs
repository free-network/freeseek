//! Types shared by freeseek, its Freenet contract and its peers.
//!
//! Directory entries and room messages are signed by the author's libp2p-rtc node (its `sign`
//! op), so each is bound to the node's `PeerId`. Verification needs no libp2p: an ed25519
//! `PeerId` carries its public key, and [`signed_message`] rebuilds what the node signed.

pub mod directory;
pub mod room;
pub mod set;
pub mod ui;
pub mod wire;

use ed25519_dalek::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};

/// The network: contracts of different networks never mix.
pub const NETWORK: &str = "freeseek/1";

/// Signature domains (libp2p-rtc app signatures, v3 scope `sign: ["/freeseek/"]`).
pub const DIRECTORY_DOMAIN: &str = "/freeseek/directory/1";
pub const ROOM_DOMAIN: &str = "/freeseek/room/1";
pub const SEARCH_DOMAIN: &str = "/freeseek/search/1";
pub const WHO_DOMAIN: &str = "/freeseek/who-has/1";

/// A raw ed25519 public key: what an ed25519 `PeerId` inlines.
pub type PublicKey = [u8; 32];

/// What a libp2p-rtc node signs for an app (libp2p-rtc PROTOCOL.md, *App signatures*).
pub fn signed_message(domain: &str, data: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(25 + 4 + domain.len() + data.len());
    message.extend_from_slice(b"libp2p-rtc app signature\0");
    message.extend_from_slice(&(domain.len() as u32).to_be_bytes());
    message.extend_from_slice(domain.as_bytes());
    message.extend_from_slice(data);
    message
}

/// Whether `signature` is `key`'s app signature over `domain` and `data`.
pub fn verify(key: &PublicKey, domain: &str, data: &[u8], signature: &[u8]) -> bool {
    let (Ok(key), Ok(signature)) = (VerifyingKey::from_bytes(key), Signature::from_slice(signature)) else {
        return false;
    };
    key.verify_strict(&signed_message(domain, data), &signature).is_ok()
}

/// A `PeerId`'s bytes for an ed25519 key: identity multihash (0x00, length 36) over the
/// protobuf-encoded public key (type 1 = Ed25519, 32 bytes).
pub fn peer_id_bytes(key: &PublicKey) -> Vec<u8> {
    let mut bytes = vec![0x00, 36, 0x08, 0x01, 0x12, 0x20];
    bytes.extend_from_slice(key);
    bytes
}

/// The public key inside an ed25519 `PeerId`'s bytes, if that's what they are.
pub fn key_of_peer_id(bytes: &[u8]) -> Option<PublicKey> {
    match bytes {
        [0x00, 36, 0x08, 0x01, 0x12, 0x20, key @ ..] => key.try_into().ok(),
        _ => None,
    }
}

/// Which contract instance: the contract's parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Params {
    /// The users online in one week ([`week`]): a fresh contract each week bounds how long
    /// stale or flooded entries last.
    Directory { network: String, week: u64 },
    /// A chat room's messages of one day ([`day`]).
    Room { network: String, name: String, day: u64 },
}

impl Params {
    pub fn directory(week: u64) -> Self {
        Params::Directory { network: NETWORK.into(), week }
    }

    pub fn room(name: &str, day: u64) -> Self {
        Params::Room { network: NETWORK.into(), name: name.into(), day }
    }

    pub fn encode(&self) -> Vec<u8> {
        postcard::to_allocvec(self).expect("params serialize")
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

pub fn week(unix_secs: u64) -> u64 {
    unix_secs / (7 * 86400)
}

pub fn day(unix_secs: u64) -> u64 {
    unix_secs / 86400
}

#[cfg(test)]
pub(crate) mod test_keys {
    use ed25519_dalek::{Signer, SigningKey};

    pub fn key() -> SigningKey {
        SigningKey::generate(&mut rand::rngs::OsRng)
    }

    /// Signs as a libp2p-rtc node would.
    pub fn sign(key: &SigningKey, domain: &str, data: &[u8]) -> Vec<u8> {
        key.sign(&super::signed_message(domain, data)).to_bytes().to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_and_peer_ids() {
        let key = test_keys::key();
        let public = key.verifying_key().to_bytes();
        let sig = test_keys::sign(&key, DIRECTORY_DOMAIN, b"x");
        assert!(verify(&public, DIRECTORY_DOMAIN, b"x", &sig));
        assert!(!verify(&public, ROOM_DOMAIN, b"x", &sig));
        assert_eq!(key_of_peer_id(&peer_id_bytes(&public)), Some(public));
        assert_eq!(key_of_peer_id(b"short"), None);
        let p = Params::room("lobby", 3);
        assert_eq!(Params::decode(&p.encode()).unwrap(), p);
    }
}
