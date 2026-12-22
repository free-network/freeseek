//! The rtc-node client against real nodes on loopback: v3 cookie auth, channels with credit
//! both ways, app topics, app signatures. Uses `FREESEEK_RTC_NODE` if set (e.g. a local
//! libp2p-rtc build), else downloads the nightly.

mod common;

use std::time::Duration;

use common::{node, T};
use freeseek_core::rtc::client::key_of_peer;
use tokio::time::timeout;

#[tokio::test(flavor = "multi_thread")]
async fn channels_topics_and_signatures_through_rtc_node() {
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let ((sa, a), (sb, b)) = (node(da.path()).await, node(db.path()).await);
    let mut incoming = b.register("/freeseek/test/1").await.unwrap();
    let hint = b.hint().borrow().clone();
    let ch_a = a.open(&b.peer_id(), "/freeseek/test/1", Some(&hint)).await.unwrap();
    let mut ch_b = timeout(T, incoming.next()).await.unwrap().unwrap();
    assert_eq!(ch_b.peer, a.peer_id());

    // Past the window both ways: credit has to come back for this to finish.
    let sending = tokio::spawn(async move {
        for i in 0..100u32 {
            ch_a.send(&i.to_be_bytes().repeat(1000)).await.unwrap();
        }
        ch_a.close().await.unwrap();
        ch_a
    });
    for i in 0..100u32 {
        let m = timeout(T, ch_b.recv()).await.unwrap().unwrap().unwrap();
        assert_eq!(m, i.to_be_bytes().repeat(1000));
    }
    assert_eq!(timeout(T, ch_b.recv()).await.unwrap().unwrap(), None, "A closed its side");
    let mut ch_a = sending.await.unwrap();
    ch_b.send(b"reply").await.unwrap();
    assert_eq!(timeout(T, ch_a.recv()).await.unwrap().unwrap().unwrap(), b"reply");

    // Topics: A and B are connected, so B hears A.
    let mut heard = b.topic_subscribe("/freeseek/search/1").await.unwrap();
    a.topic_subscribe("/freeseek/search/1").await.unwrap();
    timeout(T, async {
        loop {
            a.topic_publish("/freeseek/search/1", b"query").await.unwrap();
            if let Ok(Some(m)) = timeout(Duration::from_millis(500), heard.recv()).await {
                assert_eq!(m.data, b"query");
                break;
            }
        }
    })
    .await
    .expect("B never heard A's topic message");

    // Signatures check against the peer id alone.
    let sig = a.sign(freeseek_types::DIRECTORY_DOMAIN, b"entry").await.unwrap();
    let key = key_of_peer(&a.peer_id()).unwrap();
    assert!(freeseek_types::verify(&key, freeseek_types::DIRECTORY_DOMAIN, b"entry", &sig));
    assert!(!freeseek_types::verify(&key, freeseek_types::ROOM_DOMAIN, b"entry", &sig));

    sa.stop().await;
    timeout(T, a.closed()).await.expect("the session ends with the node");
    sb.stop().await;
}
