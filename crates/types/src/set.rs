//! A capped set of signed items that merges by "newest wins": the state of the directory and
//! room contracts. Merging is commutative and idempotent, as Freenet needs: every node that has
//! seen the same items holds the same state.

use std::collections::BTreeMap;

use serde::{Serialize, de::DeserializeOwned};

pub trait Item: Clone + Serialize + DeserializeOwned {
    type Id: Ord + Clone + Serialize + DeserializeOwned;
    fn id(&self) -> Self::Id;
    /// Newer wins; the lowest are evicted past the cap.
    fn rank(&self) -> u64;
    /// Signature and field limits.
    fn valid(&self) -> bool;
    const CAP: usize;
}

#[derive(Debug, Clone, PartialEq)]
pub struct Set<T: Item> {
    items: BTreeMap<T::Id, T>,
}

impl<T: Item> Default for Set<T> {
    fn default() -> Self {
        Set { items: BTreeMap::new() }
    }
}

/// What a peer has: each item's id and rank.
pub type Summary<Id> = Vec<(Id, u64)>;

#[derive(Debug)]
pub enum Error {
    Decode(postcard::Error),
    /// Items out of order, duplicated, invalid, or too many: not a state any merge produces.
    NotCanonical,
}

impl<T: Item> Set<T> {
    /// Decodes and checks a state: canonical order, every item valid, within the cap.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.is_empty() {
            return Ok(Self::default());
        }
        let items: Vec<T> = postcard::from_bytes(bytes).map_err(Error::Decode)?;
        let sorted = items.windows(2).all(|w| w[0].id() < w[1].id());
        if !sorted || items.len() > T::CAP || !items.iter().all(T::valid) {
            return Err(Error::NotCanonical);
        }
        Ok(Set { items: items.into_iter().map(|i| (i.id(), i)).collect() })
    }

    pub fn encode(&self) -> Vec<u8> {
        postcard::to_allocvec(&self.items.values().collect::<Vec<_>>()).expect("items serialize")
    }

    pub fn items(&self) -> impl Iterator<Item = &T> {
        self.items.values()
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Adds valid items that are new or newer; returns whether anything changed.
    pub fn merge(&mut self, incoming: impl IntoIterator<Item = T>) -> bool {
        let mut changed = false;
        for item in incoming.into_iter().filter(T::valid) {
            let newer = self.items.get(&item.id()).is_none_or(|old| item.rank() > old.rank());
            if newer {
                self.items.insert(item.id(), item);
                changed = true;
            }
        }
        while self.items.len() > T::CAP {
            let oldest = self.items.iter().min_by(|a, b| (a.1.rank(), a.0).cmp(&(b.1.rank(), b.0))).map(|(id, _)| id.clone());
            self.items.remove(&oldest.expect("over the cap, so not empty"));
        }
        changed
    }

    pub fn summary(&self) -> Summary<T::Id> {
        self.items.iter().map(|(id, item)| (id.clone(), item.rank())).collect()
    }

    /// What `summary`'s holder lacks: items it doesn't have, or has older.
    pub fn delta(&self, summary: &Summary<T::Id>) -> Vec<T> {
        let theirs: BTreeMap<&T::Id, u64> = summary.iter().map(|(id, rank)| (id, *rank)).collect();
        self.items.iter().filter(|(id, item)| theirs.get(id).is_none_or(|r| item.rank() > *r)).map(|(_, i)| i.clone()).collect()
    }

    pub fn decode_summary(bytes: &[u8]) -> Result<Summary<T::Id>, Error> {
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        postcard::from_bytes(bytes).map_err(Error::Decode)
    }

    pub fn encode_summary(summary: &Summary<T::Id>) -> Vec<u8> {
        postcard::to_allocvec(summary).expect("summary serializes")
    }

    pub fn decode_delta(bytes: &[u8]) -> Result<Vec<T>, Error> {
        postcard::from_bytes(bytes).map_err(Error::Decode)
    }

    pub fn encode_delta(items: &[T]) -> Vec<u8> {
        postcard::to_allocvec(items).expect("items serialize")
    }
}
