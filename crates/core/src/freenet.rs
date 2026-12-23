//! Freenet: the user directory and chat rooms, through a Freenet node's WebSocket API.
//!
//! One task owns the connection to the node and reconnects when it drops; contracts being
//! watched are fetched (and created, if nobody has yet) and subscribed to again each time. Their
//! states and updates are all lists of signed items, which watchers merge into their own copy.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use freenet_stdlib::client_api::{ClientError, ClientRequest, ContractError, ContractRequest, ContractResponse, ErrorKind, HostResponse, RequestError, WebApi};
use freenet_stdlib::prelude::*;
use freeseek_types::directory::{Directory, Entry, Profile, REPUBLISH_SECS, STALE_AFTER_SECS};
use freeseek_types::room::{Message, Room, Said};
use freeseek_types::set::Set;
use freeseek_types::{Params, DIRECTORY_DOMAIN, ROOM_DOMAIN};
use tokio::sync::{mpsc, watch};

use crate::rtc::Rtc;

/// The contract every freeseek client runs (see `scripts/build-contract.sh`).
pub const CONTRACT: &[u8] = include_bytes!("../contract/freeseek_contract.wasm");
pub const DEFAULT_URL: &str = "ws://127.0.0.1:7509/v1/contract/command?encodingProtocol=native";
const RECONNECT: Duration = Duration::from_secs(10);
/// Watched contracts are fetched again this often: subscription notifications don't always
/// arrive, and merging what we already have changes nothing.
const REFRESH: Duration = Duration::from_secs(30);

pub fn container(params: &Params) -> ContractContainer {
    let code = ContractCode::from(CONTRACT.to_vec());
    ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(Arc::new(code), Parameters::from(params.encode()))))
}

pub fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

struct Watched {
    params: Params,
    /// The state to create the contract with, if nobody has.
    initial: Vec<u8>,
    tx: mpsc::UnboundedSender<Vec<u8>>,
}

enum Cmd {
    Watch(Watched),
    Update { params: Params, items: Vec<u8> },
}

/// A connection to a Freenet node, kept up in the background.
#[derive(Clone)]
pub struct Freenet {
    cmds: mpsc::UnboundedSender<Cmd>,
    connected: watch::Receiver<bool>,
}

impl Freenet {
    pub fn start(url: String) -> Freenet {
        let (cmds, rx) = mpsc::unbounded_channel();
        let (connected_tx, connected) = watch::channel(false);
        tokio::spawn(run(url, rx, connected_tx));
        Freenet { cmds, connected }
    }

    /// Whether the Freenet node is reachable.
    pub fn connected(&self) -> watch::Receiver<bool> {
        self.connected.clone()
    }

    /// The contract's items as they come: its state, then each update (all item lists).
    fn watch(&self, params: Params, initial: Vec<u8>) -> mpsc::UnboundedReceiver<Vec<u8>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let _ = self.cmds.send(Cmd::Watch(Watched { params, initial, tx }));
        rx
    }

    fn update(&self, params: Params, items: Vec<u8>) {
        let _ = self.cmds.send(Cmd::Update { params, items });
    }
}

async fn connect(url: &str) -> Result<WebApi> {
    // A node that accepts but never answers would hold us here forever.
    let (stream, _) = tokio::time::timeout(RECONNECT, tokio_tungstenite::connect_async(url)).await.map_err(|_| anyhow!("timed out"))??;
    Ok(WebApi::start(stream))
}

async fn fetch(api: &mut WebApi, w: &Watched) -> Result<()> {
    let key = container(&w.params).key();
    api.send(ClientRequest::ContractOp(ContractRequest::Get { key: *key.id(), return_contract_code: false, subscribe: true, blocking_subscribe: false })).await?;
    Ok(())
}

async fn run(url: String, mut cmds: mpsc::UnboundedReceiver<Cmd>, connected: watch::Sender<bool>) {
    let mut watched: HashMap<ContractInstanceId, Watched> = HashMap::new();
    // Updates sent while disconnected: the latest per contract, sent once we're back.
    let mut unsent: HashMap<ContractInstanceId, (Params, Vec<u8>)> = HashMap::new();
    loop {
        let mut api = match connect(&url).await {
            Ok(api) => api,
            Err(e) => {
                tracing::debug!(error = %e, "no Freenet node at {url}");
                connected.send_replace(false);
                // Keep taking commands while we wait.
                let deadline = tokio::time::sleep(RECONNECT);
                tokio::pin!(deadline);
                loop {
                    tokio::select! {
                        _ = &mut deadline => break,
                        cmd = cmds.recv() => match cmd {
                            Some(Cmd::Watch(w)) => drop(watched.insert(*container(&w.params).id(), w)),
                            Some(Cmd::Update { params, items }) => drop(unsent.insert(*container(&params).id(), (params, items))),
                            None => return,
                        },
                    }
                }
                continue;
            }
        };
        connected.send_replace(true);
        tracing::info!("connected to the Freenet node");
        // Contracts whose state we have this connection; updates for others wait for it (the node
        // refuses updates to contracts it doesn't hold yet).
        let mut ready: HashSet<ContractInstanceId> = HashSet::new();
        let mut waiting: HashMap<ContractInstanceId, Vec<(Params, Vec<u8>)>> = HashMap::new();
        for (id, update) in unsent.drain() {
            waiting.entry(id).or_default().push(update);
        }
        let mut ok = true;
        for w in watched.values() {
            ok &= fetch(&mut api, w).await.is_ok();
        }
        let mut refresh = tokio::time::interval(REFRESH);
        refresh.tick().await;
        while ok {
            tokio::select! {
                _ = refresh.tick() => {
                    for w in watched.values() {
                        ok &= fetch(&mut api, w).await.is_ok();
                    }
                }
                cmd = cmds.recv() => match cmd {
                    Some(Cmd::Watch(w)) => {
                        ok = fetch(&mut api, &w).await.is_ok();
                        watched.insert(*container(&w.params).id(), w);
                    }
                    Some(Cmd::Update { params, items }) => {
                        let id = *container(&params).id();
                        if ready.contains(&id) {
                            ok = send_update(&mut api, &params, items).await.is_ok();
                        } else {
                            waiting.entry(id).or_default().push((params, items));
                        }
                    }
                    None => return,
                },
                response = api.recv() => {
                    let became_ready = match response {
                        Ok(HostResponse::ContractResponse(response)) => match on_response(&mut api, &watched, response).await {
                            Ok(id) => id,
                            Err(e) => {
                                tracing::warn!(error = %e, "Freenet request failed");
                                None
                            }
                        },
                        Ok(_) => None,
                        Err(e) => match missing(&e) {
                            // Nobody has made it yet (local nodes say so with an error).
                            Some(id) => match create(&mut api, &watched, id).await {
                                Ok(()) => None, // ready once the put is answered
                                Err(e) => {
                                    tracing::warn!(error = %e, "creating a contract failed");
                                    None
                                }
                            },
                            None if lost(&e) => {
                                tracing::warn!(error = %e, "lost the Freenet node");
                                ok = false;
                                None
                            }
                            None => {
                                tracing::warn!(error = %e, "Freenet request failed");
                                None
                            }
                        },
                    };
                    if let Some(id) = became_ready.filter(|id| ready.insert(*id)) {
                        // The subscribe flag on get and put isn't always honoured: ask outright.
                        ok &= api.send(ClientRequest::ContractOp(ContractRequest::Subscribe { key: id, summary: None })).await.is_ok();
                        for (params, items) in waiting.remove(&id).unwrap_or_default() {
                            ok &= send_update(&mut api, &params, items).await.is_ok();
                        }
                    }
                }
            }
        }
        // What didn't go out waits for the next connection.
        for (id, updates) in waiting {
            if let Some(last) = updates.into_iter().last() {
                unsent.insert(id, last);
            }
        }
        connected.send_replace(false);
        tokio::time::sleep(RECONNECT).await;
    }
}

fn missing(e: &ClientError) -> Option<ContractInstanceId> {
    match e.kind() {
        ErrorKind::RequestError(RequestError::ContractError(ContractError::MissingContract { key })) => Some(*key),
        _ => None,
    }
}

fn lost(e: &ClientError) -> bool {
    matches!(e.kind(), ErrorKind::ChannelClosed | ErrorKind::Disconnect | ErrorKind::TransportProtocolDisconnect | ErrorKind::NodeUnavailable | ErrorKind::Shutdown)
}

/// Creates a watched contract nobody has made yet, with our own items.
async fn create(api: &mut WebApi, watched: &HashMap<ContractInstanceId, Watched>, id: ContractInstanceId) -> Result<()> {
    let w = watched.get(&id).ok_or_else(|| anyhow!("missing: a contract we don't watch"))?;
    tracing::info!(params = ?w.params, "creating the contract");
    api.send(ClientRequest::ContractOp(ContractRequest::Put {
        contract: container(&w.params),
        state: WrappedState::new(w.initial.clone()),
        related_contracts: RelatedContracts::new(),
        subscribe: true,
        blocking_subscribe: false,
    }))
    .await?;
    let _ = w.tx.send(w.initial.clone());
    Ok(())
}

async fn send_update(api: &mut WebApi, params: &Params, items: Vec<u8>) -> Result<()> {
    let key = container(params).key();
    api.send(ClientRequest::ContractOp(ContractRequest::Update { key, data: UpdateData::Delta(StateDelta::from(items)) })).await?;
    Ok(())
}

/// Handles a response; returns the contract that is now held by the node, if this says so.
async fn on_response(api: &mut WebApi, watched: &HashMap<ContractInstanceId, Watched>, response: ContractResponse) -> Result<Option<ContractInstanceId>> {
    tracing::debug!(response = %short(&response), "from the Freenet node");
    match response {
        ContractResponse::GetResponse { key, state, .. } => {
            if let Some(w) = watched.get(key.id()) {
                let _ = w.tx.send(state.as_ref().to_vec());
            }
            return Ok(Some(*key.id()));
        }
        ContractResponse::NotFound { instance_id } => {
            create(api, watched, instance_id).await?;
        }
        ContractResponse::PutResponse { key } => return Ok(Some(*key.id())),
        ContractResponse::UpdateNotification { key, update } => {
            if let Some(w) = watched.get(key.id()) {
                let items: Vec<Vec<u8>> = match update {
                    UpdateData::State(s) => vec![s.as_ref().to_vec()],
                    UpdateData::Delta(d) => vec![d.as_ref().to_vec()],
                    UpdateData::StateAndDelta { state, delta } => vec![state.as_ref().to_vec(), delta.as_ref().to_vec()],
                    _ => vec![],
                };
                for items in items {
                    let _ = w.tx.send(items);
                }
            }
        }
        _ => {}
    }
    Ok(None)
}

fn short(response: &ContractResponse) -> String {
    match response {
        ContractResponse::GetResponse { key, state, .. } => format!("get {key}: {} bytes", state.as_ref().len()),
        ContractResponse::PutResponse { key } => format!("put {key}"),
        ContractResponse::UpdateNotification { key, .. } => format!("update notification {key}"),
        ContractResponse::UpdateResponse { key, .. } => format!("updated {key}"),
        ContractResponse::SubscribeResponse { key, subscribed } => format!("subscribed {key}: {subscribed}"),
        ContractResponse::NotFound { instance_id } => format!("not found {instance_id}"),
        _ => "other".into(),
    }
}

/// What our directory entry says, besides the hint: changes are published at once.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Me {
    pub nick: String,
    pub files: u64,
    pub bytes: u64,
}

/// Signs our entry later than `after`, our last one: an entry only replaces one it's newer
/// than, to the second, so two changes within a second would otherwise lose the second.
async fn signed_entry(rtc: &Rtc, me: &Me, after: u64) -> Result<Entry> {
    let key = crate::rtc::client::key_of_peer(&rtc.peer_id()).ok_or_else(|| anyhow!("our node's id carries no ed25519 key"))?;
    let profile = Profile { nick: me.nick.clone(), hint: rtc.hint().borrow().clone(), files: me.files, bytes: me.bytes, seen: now().max(after + 1) };
    let sig = rtc.sign(DIRECTORY_DOMAIN, &Entry::signed_data(&profile)).await?;
    Ok(Entry { key, profile, sig })
}

/// Keeps our entry in this week's directory and the directory's users in `users` (those seen
/// within [`STALE_AFTER_SECS`], newest first).
pub async fn run_directory(freenet: Freenet, rtc: Rtc, mut me: watch::Receiver<Me>, users: watch::Sender<Vec<Entry>>) -> Result<()> {
    let mut last_seen = 0;
    loop {
        let week = freeseek_types::week(now());
        let params = Params::directory(week);
        let current = me.borrow_and_update().clone();
        let entry = signed_entry(&rtc, &current, last_seen).await?;
        last_seen = entry.profile.seen;
        let mut states = freenet.watch(params.clone(), Directory::encode_delta(std::slice::from_ref(&entry)));
        freenet.update(params.clone(), Directory::encode_delta(std::slice::from_ref(&entry)));
        let mut directory = Directory::default();
        directory.merge([entry]);
        let mut hint = rtc.hint();
        let mut republish = tokio::time::interval(Duration::from_secs(REPUBLISH_SECS));
        republish.tick().await;
        let mut stale_check = tokio::time::interval(Duration::from_secs(60));
        let publish = |directory: &Directory| {
            let cutoff = now().saturating_sub(STALE_AFTER_SECS);
            let mut fresh: Vec<Entry> = directory.items().filter(|e| e.profile.seen >= cutoff).cloned().collect();
            fresh.sort_by_key(|e| std::cmp::Reverse(e.profile.seen));
            users.send_replace(fresh);
        };
        publish(&directory);
        while freeseek_types::week(now()) == week {
            // Others' entries only refresh the list; our own is re-signed when something about us
            // moved, or on the republish tick, never in answer to theirs.
            let resign = tokio::select! {
                items = states.recv() => match items {
                    Some(items) => {
                        match Set::<Entry>::decode_delta(&items) {
                            Ok(items) => {
                                tracing::debug!(me = %rtc.peer_id(), n = items.len(), "directory items");
                                if directory.merge(items) {
                                    publish(&directory);
                                }
                            }
                            Err(e) => tracing::warn!(error = ?e, bytes = items.len(), "a directory update that doesn't decode"),
                        }
                        false
                    }
                    None => return Ok(()),
                },
                _ = me.changed() => true,
                _ = hint.changed() => true,
                _ = republish.tick() => true,
                _ = stale_check.tick() => {
                    publish(&directory);
                    false
                }
            };
            if resign {
                tracing::debug!(me = %rtc.peer_id(), "re-signing our directory entry");
                let current = me.borrow_and_update().clone();
                let entry = signed_entry(&rtc, &current, last_seen).await?;
                last_seen = entry.profile.seen;
                hint.borrow_and_update();
                freenet.update(params.clone(), Directory::encode_delta(std::slice::from_ref(&entry)));
                directory.merge([entry]);
                publish(&directory);
            }
        }
    }
}

/// Chat rooms: today's messages of the rooms we joined.
#[derive(Clone)]
pub struct Rooms {
    freenet: Freenet,
    rtc: Rtc,
    joined: Arc<Mutex<HashMap<String, watch::Sender<Vec<Message>>>>>,
}

impl Rooms {
    pub fn new(freenet: Freenet, rtc: Rtc) -> Rooms {
        Rooms { freenet, rtc, joined: Arc::default() }
    }

    /// Joins `room`: its messages, oldest first, kept up to date (across midnight too).
    pub fn join(&self, room: &str) -> watch::Receiver<Vec<Message>> {
        if let Some(tx) = self.joined.lock().expect("lock").get(room) {
            return tx.subscribe();
        }
        let (tx, rx) = watch::channel(Vec::new());
        self.joined.lock().expect("lock").insert(room.into(), tx.clone());
        let (freenet, name) = (self.freenet.clone(), room.to_owned());
        tokio::spawn(async move {
            loop {
                let day = freeseek_types::day(now());
                let mut states = freenet.watch(Params::room(&name, day), Room::encode_delta(&[]));
                let mut room = Room::default();
                let midnight = Duration::from_secs((day + 1) * 86400 - now()) + Duration::from_secs(1);
                let rollover = tokio::time::sleep(midnight);
                tokio::pin!(rollover);
                loop {
                    tokio::select! {
                        items = states.recv() => match items {
                            Some(items) => {
                                if Set::<Message>::decode_delta(&items).is_ok_and(|items| room.merge(items.into_iter().filter(freeseek_types::room::for_room(&name)))) {
                                    tx.send_replace(room.items().cloned().collect());
                                }
                            }
                            None => return,
                        },
                        _ = &mut rollover => break,
                        _ = tx.closed() => return,
                    }
                }
            }
        });
        rx
    }

    pub fn leave(&self, room: &str) {
        self.joined.lock().expect("lock").remove(room);
    }

    /// Says `text` in `room` as `nick`.
    pub async fn say(&self, room: &str, nick: &str, text: &str) -> Result<()> {
        let key = crate::rtc::client::key_of_peer(&self.rtc.peer_id()).ok_or_else(|| anyhow!("our node's id carries no ed25519 key"))?;
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64);
        let said = Said { room: room.into(), nick: nick.into(), text: text.into(), ts };
        let sig = self.rtc.sign(ROOM_DOMAIN, &Message::signed_data(&said)).await?;
        let message = Message { key, said, sig };
        if !freeseek_types::set::Item::valid(&message) {
            return Err(anyhow!("a message is 1 to {} characters", freeseek_types::room::MAX_TEXT));
        }
        let params = Params::room(room, freeseek_types::day(ts / 1000));
        self.freenet.update(params, Room::encode_delta(std::slice::from_ref(&message)));
        if let Some(tx) = self.joined.lock().expect("lock").get(room) {
            tx.send_modify(|messages| {
                messages.push(message);
                messages.sort_by_key(|m| (m.said.ts, m.key));
            });
        }
        Ok(())
    }
}
