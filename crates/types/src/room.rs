//! Chat rooms: one contract per room and day, holding its latest messages.

use serde::{Deserialize, Serialize};

use crate::set::{Item, Set};
use crate::{PublicKey, ROOM_DOMAIN};

pub const MAX_MESSAGES: usize = 500;
pub const MAX_TEXT: usize = 2000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Said {
    pub room: String,
    pub nick: String,
    pub text: String,
    /// Unix milliseconds.
    pub ts: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub key: PublicKey,
    pub said: Said,
    pub sig: Vec<u8>,
}

impl Message {
    pub fn signed_data(said: &Said) -> Vec<u8> {
        postcard::to_allocvec(said).expect("message serializes")
    }
}

impl Item for Message {
    /// Ordered by time, then author.
    type Id = (u64, PublicKey);
    const CAP: usize = MAX_MESSAGES;

    fn id(&self) -> (u64, PublicKey) {
        (self.said.ts, self.key)
    }

    fn rank(&self) -> u64 {
        self.said.ts
    }

    fn valid(&self) -> bool {
        let s = &self.said;
        s.text.chars().count() <= MAX_TEXT
            && !s.text.trim().is_empty()
            && s.nick.chars().count() <= crate::directory::MAX_NICK
            && crate::verify(&self.key, ROOM_DOMAIN, &Self::signed_data(s), &self.sig)
    }
}

/// A room's messages. A message names its room, so one signed for another room is refused.
pub type Room = Set<Message>;

pub fn for_room<'a>(room: &'a str) -> impl Fn(&Message) -> bool + 'a {
    move |m| m.said.room == room
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_keys;

    #[test]
    fn messages_merge_in_time_order() {
        let a = test_keys::key();
        let said = |ts, text: &str| {
            let said = Said { room: "lobby".into(), nick: "a".into(), text: text.into(), ts };
            let sig = test_keys::sign(&a, ROOM_DOMAIN, &Message::signed_data(&said));
            Message { key: a.verifying_key().to_bytes(), said, sig }
        };
        let mut r = Room::default();
        r.merge([said(2, "second"), said(1, "first")]);
        let texts: Vec<_> = r.items().map(|m| m.said.text.as_str()).collect();
        assert_eq!(texts, ["first", "second"]);
        assert!(!r.merge([said(1, "first")]), "idempotent");
        assert!(for_room("lobby")(&said(3, "x")) && !for_room("other")(&said(3, "x")));
    }
}
