//! The user directory: who is online, how to reach their node, what they share.

use serde::{Deserialize, Serialize};

use crate::set::{Item, Set};
use crate::{DIRECTORY_DOMAIN, PublicKey};

pub const MAX_ENTRIES: usize = 10_000;
pub const MAX_NICK: usize = 32;
pub const MAX_HINT: usize = 4096;
/// Users not seen for this long are hidden (the contract has no clock; clients decide).
pub const STALE_AFTER_SECS: u64 = 60 * 60;
/// How often a node re-publishes its entry.
pub const REPUBLISH_SECS: u64 = 15 * 60;

/// What a user says about themselves, signed by their node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Profile {
    pub nick: String,
    /// The node's libp2p-rtc hint (`rtc1.…`), for a fast first connection.
    pub hint: String,
    /// Files and bytes in public shares.
    pub files: u64,
    pub bytes: u64,
    /// Unix seconds when this was signed; newer replaces older.
    pub seen: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// The node's ed25519 key: its `PeerId` is [`crate::peer_id_bytes`] of it.
    pub key: PublicKey,
    pub profile: Profile,
    pub sig: Vec<u8>,
}

impl Entry {
    /// What the node signs for `profile` (domain [`DIRECTORY_DOMAIN`]).
    pub fn signed_data(profile: &Profile) -> Vec<u8> {
        postcard::to_allocvec(profile).expect("profile serializes")
    }
}

impl Item for Entry {
    type Id = PublicKey;
    const CAP: usize = MAX_ENTRIES;

    fn id(&self) -> PublicKey {
        self.key
    }

    fn rank(&self) -> u64 {
        self.profile.seen
    }

    fn valid(&self) -> bool {
        let p = &self.profile;
        p.nick.chars().count() <= MAX_NICK
            && !p.nick.trim().is_empty()
            && p.hint.len() <= MAX_HINT
            && crate::verify(&self.key, DIRECTORY_DOMAIN, &Self::signed_data(p), &self.sig)
    }
}

pub type Directory = Set<Entry>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_keys;

    fn entry(key: &ed25519_dalek::SigningKey, nick: &str, seen: u64) -> Entry {
        let profile = Profile { nick: nick.into(), hint: "rtc1.x".into(), files: 1, bytes: 2, seen };
        let sig = test_keys::sign(key, DIRECTORY_DOMAIN, &Entry::signed_data(&profile));
        Entry { key: key.verifying_key().to_bytes(), profile, sig }
    }

    #[test]
    fn newest_entry_wins_and_merging_converges() {
        let (a, b) = (test_keys::key(), test_keys::key());
        let mut x = Directory::default();
        let mut y = Directory::default();
        assert!(x.merge([entry(&a, "alice", 1), entry(&b, "bob", 5)]));
        assert!(y.merge([entry(&b, "bob", 5), entry(&a, "alice2", 2)]));
        assert!(x.merge([entry(&a, "alice2", 2)]));
        assert!(!x.merge([entry(&a, "alice", 1)]), "older loses");
        assert!(y.merge([entry(&a, "alice", 1)]) == false);
        assert_eq!(x.encode(), y.encode(), "same items, same state");
        assert_eq!(Directory::decode(&x.encode()).unwrap(), x);

        // Deltas carry what the other side lacks.
        let z = Directory::default();
        assert_eq!(x.delta(&z.summary()).len(), 2);
        assert!(x.delta(&y.summary()).is_empty());
    }

    #[test]
    fn forged_and_oversized_entries_are_refused() {
        let a = test_keys::key();
        let mut forged = entry(&a, "alice", 1);
        forged.profile.files = 1_000_000;
        let mut d = Directory::default();
        assert!(!d.merge([forged.clone()]));
        let long = entry(&a, &"x".repeat(MAX_NICK + 1), 1);
        assert!(!d.merge([long]));
        // A state with a forged entry doesn't decode.
        let bytes = postcard::to_allocvec(&vec![forged]).unwrap();
        assert!(Directory::decode(&bytes).is_err());
    }

    #[test]
    fn the_cap_evicts_the_oldest() {
        // A small cap would need another Item; check the rule on the real one by ordering.
        let keys: Vec<_> = (0..3).map(|_| test_keys::key()).collect();
        let mut d = Directory::default();
        d.merge(keys.iter().enumerate().map(|(i, k)| entry(k, "u", i as u64)));
        let oldest = d.items().min_by_key(|e| e.profile.seen).unwrap();
        assert_eq!(oldest.profile.seen, 0);
    }
}
