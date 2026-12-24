//! A client for rtc-node's WebSocket API, protocol v3 (libp2p-rtc PROTOCOL.md): requests and
//! their replies, message channels with credit both ways, app topics and app signatures.
//!
//! Native programs authenticate with the `fs` challenge (they can read the node's auth cookie);
//! for a node freeseek didn't start, the `ui` challenge asks the user on the node's page.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use hmac::{KeyInit, Mac};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, watch, Semaphore};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

const B64: data_encoding::Encoding = data_encoding::BASE64;
const HEX: data_encoding::Encoding = data_encoding::HEXLOWER;
/// Receive credit goes back once this many frames were read (at most the window, 16).
const CREDIT_BATCH: u32 = 8;

/// What freeseek asks the node for (v3 scopes).
pub fn freeseek_scopes() -> Value {
    json!({ "protocols": ["/freeseek/"], "status": true, "topics": ["/freeseek/"], "sign": ["/freeseek/"] })
}

#[derive(Debug, Clone, thiserror::Error)]
#[error("rtc-node: {code}: {message}")]
pub struct ApiError {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct TopicMessage {
    pub topic: String,
    pub from: Option<String>,
    pub data: Vec<u8>,
}

enum ChanEvent {
    Data(Vec<u8>),
    Eof,
    Closed(Option<ApiError>),
}

struct ChanState {
    credit: Arc<Semaphore>,
    tx: mpsc::UnboundedSender<ChanEvent>,
    rx: Option<mpsc::UnboundedReceiver<ChanEvent>>,
}

impl ChanState {
    fn new() -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        ChanState { credit: Arc::new(Semaphore::new(0)), tx, rx: Some(rx) }
    }
}

#[derive(Default)]
struct Shared {
    pending: HashMap<u64, oneshot::Sender<std::result::Result<Value, ApiError>>>,
    /// Channels by id: created by whichever comes first, the event or the reply naming it.
    channels: HashMap<u32, ChanState>,
    incoming: HashMap<String, mpsc::UnboundedSender<Channel>>,
    topics: HashMap<String, mpsc::Sender<TopicMessage>>,
    auth: Option<oneshot::Sender<Value>>,
}

struct Inner {
    out: mpsc::UnboundedSender<Message>,
    next_id: AtomicU64,
    shared: Mutex<Shared>,
    peer_id: Mutex<String>,
    hint: watch::Sender<String>,
    closed: watch::Sender<bool>,
}

/// A session with rtc-node. Cheap to clone; ends when the WebSocket closes (see [`Rtc::closed`]).
#[derive(Clone)]
pub struct Rtc(Arc<Inner>);

/// Channels peers open on one protocol we registered.
pub struct Incoming(mpsc::UnboundedReceiver<Channel>);

impl Incoming {
    pub async fn next(&mut self) -> Option<Channel> {
        self.0.recv().await
    }
}

/// A reliable, ordered message channel to a peer (messages up to 16 MiB).
pub struct Channel {
    pub ch: u32,
    pub peer: String,
    rtc: Rtc,
    credit: Arc<Semaphore>,
    rx: mpsc::UnboundedReceiver<ChanEvent>,
    unreturned: u32,
    done: bool,
    /// We closed or reset it.
    closed: AtomicBool,
}

/// A channel dropped without [`Channel::close`] (its task was cancelled, or failed) is reset, so
/// the peer doesn't wait for us.
impl Drop for Channel {
    fn drop(&mut self) {
        // The credit closes with the channel: its number may be another channel's by now.
        if !*self.closed.get_mut() && !self.credit.is_closed() {
            let id = self.rtc.0.next_id.fetch_add(1, Ordering::Relaxed);
            let _ = self.rtc.0.out.send(Message::Text(json!({ "id": id, "op": "reset", "ch": self.ch }).to_string().into()));
        }
    }
}

/// How a session authenticates.
pub enum Auth {
    /// Prove we can read the node's auth cookie (our own node).
    Cookie,
    /// A grant's token from an earlier approval.
    Token(String),
}

fn hmac(cookie: &[u8], label: &str, node: &[u8], client: &[u8]) -> String {
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(cookie).expect("any key length");
    mac.update(label.as_bytes());
    mac.update(node);
    mac.update(client);
    HEX.encode(&mac.finalize().into_bytes())
}

fn api_error(err: &Value) -> ApiError {
    ApiError { code: err["code"].as_str().unwrap_or("unknown").into(), message: err["message"].as_str().unwrap_or_default().into() }
}

impl Rtc {
    /// Connects to `url` (`ws://…/v3`) and authenticates as `app`. With [`Auth::Cookie`] that's
    /// immediate; otherwise, if the node asks the user, `on_ui` gets the page to open and the
    /// call waits for the decision. Returns the session and, after a `ui` approval, the token to
    /// keep for next time.
    pub async fn connect(url: &str, app: &str, auth: Auth, on_ui: impl FnOnce(&str)) -> Result<(Rtc, Option<String>)> {
        let mut request = url.into_client_request()?;
        request.headers_mut().insert("Sec-WebSocket-Protocol", "libp2p-rtc.v3".parse()?);
        let (ws, _) = tokio_tungstenite::connect_async(request).await.with_context(|| format!("connecting to rtc-node at {url}"))?;
        let (mut sink, mut stream) = ws.split();
        let (out, mut out_rx) = mpsc::unbounded_channel::<Message>();
        tokio::spawn(async move {
            while let Some(m) = out_rx.recv().await {
                if sink.send(m).await.is_err() {
                    break;
                }
            }
            let _ = sink.close().await;
        });
        let rtc = Rtc(Arc::new(Inner {
            out,
            next_id: AtomicU64::new(1),
            shared: Mutex::default(),
            peer_id: Mutex::default(),
            hint: watch::channel(String::new()).0,
            closed: watch::channel(false).0,
        }));
        let reader = rtc.clone();
        tokio::spawn(async move {
            while let Some(Ok(message)) = stream.next().await {
                match message {
                    Message::Text(text) => reader.on_text(&text),
                    Message::Binary(bytes) => reader.on_binary(&bytes),
                    Message::Close(frame) => {
                        tracing::info!(?frame, "rtc-node closed the session");
                        break;
                    }
                    _ => {}
                }
            }
            reader.on_closed();
        });

        let client_nonce: [u8; 32] = rand_bytes();
        let auth_field = match &auth {
            Auth::Cookie => json!({ "fsNonce": HEX.encode(&client_nonce) }),
            Auth::Token(token) => json!({ "token": token }),
        };
        let (auth_tx, auth_rx) = oneshot::channel();
        rtc.shared().auth = Some(auth_tx);
        let hello = rtc
            .request("hello", json!({ "version": 3, "recvCredit": true, "regular": { "tor": false }, "onionOnly": false, "app": app, "scopes": freeseek_scopes(), "auth": auth_field }))
            .await?;
        let (hello, token) = match hello.get("challenge") {
            None => (hello, None),
            Some(challenge) => match (&auth, challenge.get("fs")) {
                (Auth::Cookie, Some(fs)) => {
                    let path = fs["path"].as_str().ok_or_else(|| anyhow!("fs challenge without a path"))?;
                    let cookie = std::fs::read(path).with_context(|| format!("reading rtc-node's auth cookie at {path}"))?;
                    let node_nonce = HEX.decode(fs["nonce"].as_str().unwrap_or_default().as_bytes())?;
                    if fs["proof"].as_str() != Some(&hmac(&cookie, "libp2p-rtc node", &node_nonce, &client_nonce)) {
                        bail!("rtc-node failed to prove it knows its auth cookie");
                    }
                    let proof = hmac(&cookie, "libp2p-rtc client", &node_nonce, &client_nonce);
                    (rtc.request("auth", json!({ "fs": { "proof": proof } })).await?, None)
                }
                _ => {
                    let ui = challenge["ui"].as_str().ok_or_else(|| anyhow!("rtc-node offers no way to authorize: {challenge}"))?;
                    on_ui(ui);
                    let decision = auth_rx.await.map_err(|_| anyhow!("rtc-node closed the session before the user decided"))?;
                    if decision["granted"] != true {
                        bail!("the user didn't allow freeseek to use this rtc-node");
                    }
                    (decision["hello"].clone(), decision["token"].as_str().map(str::to_owned))
                }
            },
        };
        let regular = &hello["regular"];
        *rtc.0.peer_id.lock().expect("lock") = regular["peerId"].as_str().ok_or_else(|| anyhow!("no regular identity in {hello}"))?.into();
        rtc.0.hint.send_replace(regular["hint"].as_str().unwrap_or_default().into());
        Ok((rtc, token))
    }

    fn shared(&self) -> std::sync::MutexGuard<'_, Shared> {
        self.0.shared.lock().expect("rtc client lock poisoned")
    }

    pub fn peer_id(&self) -> String {
        self.0.peer_id.lock().expect("lock").clone()
    }

    /// Our node's hint; changes when its addresses do.
    pub fn hint(&self) -> watch::Receiver<String> {
        self.0.hint.subscribe()
    }

    /// Resolves once the session has ended.
    pub async fn closed(&self) {
        let mut closed = self.0.closed.subscribe();
        let _ = closed.wait_for(|c| *c).await;
    }

    pub async fn request(&self, op: &str, mut params: Value) -> Result<Value> {
        let id = self.0.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.shared().pending.insert(id, tx);
        params["id"] = id.into();
        params["op"] = op.into();
        self.0.out.send(Message::Text(params.to_string().into())).map_err(|_| anyhow!("rtc-node session closed"))?;
        Ok(rx.await.map_err(|_| anyhow!("rtc-node session closed"))??)
    }

    /// Accepts channels peers open on `protocol`.
    pub async fn register(&self, protocol: &str) -> Result<Incoming> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.shared().incoming.insert(protocol.into(), tx);
        self.request("register", json!({ "protocol": protocol, "purpose": "freeseek" })).await?;
        Ok(Incoming(rx))
    }

    /// Opens a channel to `peer` on `protocol`; `hint` speeds up the first connection.
    pub async fn open(&self, peer: &str, protocol: &str, hint: Option<&str>) -> Result<Channel> {
        let (rtc, peer) = (self.clone(), peer.to_owned());
        let params = json!({ "peer": peer, "protocol": protocol, "hint": hint, "purpose": "freeseek" });
        // In a task of its own: if the caller gives up meanwhile, the channel is still claimed,
        // and reset as it drops.
        tokio::spawn(async move {
            let ok = rtc.request("open", params).await?;
            let ch = ok["ch"].as_u64().ok_or_else(|| anyhow!("open replied without a channel: {ok}"))? as u32;
            Ok(rtc.channel(ch, peer))
        })
        .await?
    }

    fn channel(&self, ch: u32, peer: String) -> Channel {
        let mut shared = self.shared();
        let state = shared.channels.entry(ch).or_insert_with(ChanState::new);
        let rx = state.rx.take().expect("a channel is claimed once");
        Channel { ch, peer, rtc: self.clone(), credit: state.credit.clone(), rx, unreturned: 0, done: false, closed: AtomicBool::new(false) }
    }

    pub async fn topic_subscribe(&self, topic: &str) -> Result<mpsc::Receiver<TopicMessage>> {
        let (tx, rx) = mpsc::channel(256);
        self.shared().topics.insert(topic.into(), tx);
        self.request("topic_subscribe", json!({ "topic": topic })).await?;
        Ok(rx)
    }

    pub async fn topic_publish(&self, topic: &str, data: &[u8]) -> Result<()> {
        self.request("topic_publish", json!({ "topic": topic, "data": B64.encode(data) })).await?;
        Ok(())
    }

    /// The node's app signature over `data` under `domain`.
    pub async fn sign(&self, domain: &str, data: &[u8]) -> Result<Vec<u8>> {
        let ok = self.request("sign", json!({ "domain": domain, "data": B64.encode(data) })).await?;
        Ok(B64.decode(ok["signature"].as_str().unwrap_or_default().as_bytes())?)
    }

    pub async fn status(&self) -> Result<Value> {
        self.request("status", json!({})).await
    }

    fn on_text(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<Value>(text) else { return };
        if let Some(id) = v.get("id").and_then(Value::as_u64) {
            let result = match v.get("err") {
                Some(err) => Err(api_error(err)),
                None => Ok(v["ok"].clone()),
            };
            if let Some(tx) = self.shared().pending.remove(&id) {
                let _ = tx.send(result);
            }
            return;
        }
        let ch = v["ch"].as_u64().map(|c| c as u32);
        let mut shared = self.shared();
        match (v["ev"].as_str().unwrap_or_default(), ch) {
            ("incoming", Some(ch)) => {
                let protocol = v["protocol"].as_str().unwrap_or_default().to_owned();
                let peer = v["peer"].as_str().unwrap_or_default().to_owned();
                shared.channels.entry(ch).or_insert_with(ChanState::new);
                let acceptor = shared.incoming.get(&protocol).cloned();
                drop(shared);
                let channel = self.channel(ch, peer);
                if let Some(acceptor) = acceptor {
                    let _ = acceptor.send(channel);
                }
            }
            ("credit", Some(ch)) => {
                let n = v["messages"].as_u64().unwrap_or(0) as usize;
                shared.channels.entry(ch).or_insert_with(ChanState::new).credit.add_permits(n);
            }
            ("eof", Some(ch)) => {
                let _ = shared.channels.entry(ch).or_insert_with(ChanState::new).tx.send(ChanEvent::Eof);
            }
            ("closed", Some(ch)) => {
                let error = v.get("error").filter(|e| !e.is_null()).map(api_error);
                if let Some(state) = shared.channels.remove(&ch) {
                    let _ = state.tx.send(ChanEvent::Closed(error));
                    state.credit.close();
                }
            }
            ("topic", _) => {
                let topic = v["topic"].as_str().unwrap_or_default();
                if let Some(tx) = shared.topics.get(topic) {
                    let data = B64.decode(v["data"].as_str().unwrap_or_default().as_bytes()).unwrap_or_default();
                    let _ = tx.try_send(TopicMessage { topic: topic.into(), from: v["from"].as_str().map(str::to_owned), data });
                }
            }
            ("hint", _) => {
                if v["as"].as_str().is_none_or(|a| a == "regular") {
                    self.0.hint.send_replace(v["hint"].as_str().unwrap_or_default().into());
                }
            }
            ("auth", _) => {
                if let Some(tx) = shared.auth.take() {
                    let _ = tx.send(v);
                }
            }
            _ => {}
        }
    }

    fn on_binary(&self, bytes: &[u8]) {
        let Some((head, payload)) = bytes.split_first_chunk::<4>() else { return };
        let ch = u32::from_be_bytes(*head);
        let mut shared = self.shared();
        let _ = shared.channels.entry(ch).or_insert_with(ChanState::new).tx.send(ChanEvent::Data(payload.to_vec()));
    }

    fn on_closed(&self) {
        let mut shared = self.shared();
        shared.pending.clear(); // their callers see the session closed
        for (_, state) in shared.channels.drain() {
            let _ = state.tx.send(ChanEvent::Closed(Some(ApiError { code: "session_closed".into(), message: "rtc-node session ended".into() })));
            state.credit.close();
        }
        shared.incoming.clear();
        shared.topics.clear();
        shared.auth = None;
        drop(shared);
        self.0.closed.send_replace(true);
    }
}

/// The `PeerId` string of an ed25519 key (a directory entry's).
pub fn peer_of_key(key: &freeseek_types::PublicKey) -> String {
    bs58::encode(freeseek_types::peer_id_bytes(key)).into_string()
}

/// The ed25519 key inside a `PeerId` string (`12D3Koo…`), to check its app signatures.
pub fn key_of_peer(peer: &str) -> Option<freeseek_types::PublicKey> {
    freeseek_types::key_of_peer_id(&bs58::decode(peer).into_vec().ok()?)
}

fn rand_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).expect("OS randomness");
    bytes
}

impl Channel {
    /// Sends one message, waiting for credit (the peer's app reading earlier ones).
    pub async fn send(&self, message: &[u8]) -> Result<()> {
        self.credit.acquire().await.map_err(|_| anyhow!("channel {} closed", self.ch))?.forget();
        let mut frame = Vec::with_capacity(4 + message.len());
        frame.extend_from_slice(&self.ch.to_be_bytes());
        frame.extend_from_slice(message);
        self.rtc.0.out.send(Message::Binary(frame.into())).map_err(|_| anyhow!("rtc-node session closed"))
    }

    /// The next message; `None` once the peer has closed its side (or the channel closed
    /// cleanly), an error if it was reset or broke.
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>> {
        if self.done {
            return Ok(None);
        }
        match self.rx.recv().await {
            Some(ChanEvent::Data(data)) => {
                self.unreturned += 1;
                if self.unreturned >= CREDIT_BATCH {
                    let n = std::mem::take(&mut self.unreturned);
                    let rtc = self.rtc.clone();
                    let ch = self.ch;
                    tokio::spawn(async move { rtc.request("credit", json!({ "ch": ch, "messages": n })).await });
                }
                Ok(Some(data))
            }
            Some(ChanEvent::Eof) | Some(ChanEvent::Closed(None)) | None => {
                self.done = true;
                Ok(None)
            }
            Some(ChanEvent::Closed(Some(e))) => {
                self.done = true;
                Err(e.into())
            }
        }
    }

    /// Half-closes: we send nothing more.
    pub async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::Relaxed);
        self.rtc.request("close", json!({ "ch": self.ch })).await.map(drop)
    }

    pub async fn reset(&self) -> Result<()> {
        self.closed.store(true, Ordering::Relaxed);
        self.rtc.request("reset", json!({ "ch": self.ch })).await.map(drop)
    }
}
