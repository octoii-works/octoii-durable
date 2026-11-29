//! Runtime-agnostic transactional Durable Object primitives and optional native Tokio host.
//!
//! Core traits ([`DurableObject`], [`ObjectStore`], [`EffectRunner`], [`ObjectLocator`]) carry
//! zero dependency on `tokio` and compile cleanly to `wasm32-unknown-unknown` with
//! `--no-default-features`. Enabling the default `tokio` feature adds [`ObjectNamespace`],
//! [`ObjectStub`], and [`ObjectSubscription`] for native single-writer actor hosting.

use octara_durable_contract::{ContractError, Cursor, ObjectId, StreamFrame};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::RwLock;
use std::time::Duration;

/// Conditional `Send` bound: enforces `Send` on native targets while permitting single-threaded
/// `?Send` runtimes on `wasm32`.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSend: Send {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send> MaybeSend for T {}

#[cfg(target_arch = "wasm32")]
pub trait MaybeSend {}
#[cfg(target_arch = "wasm32")]
impl<T> MaybeSend for T {}

/// Conditional `Sync` bound: enforces `Sync` on native targets while permitting single-threaded
/// runtimes on `wasm32`.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSync: Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Sync> MaybeSync for T {}

#[cfg(target_arch = "wasm32")]
pub trait MaybeSync {}
#[cfg(target_arch = "wasm32")]
impl<T> MaybeSync for T {}

/// Boxed future helper for object-safe async seams.
#[cfg(not(target_arch = "wasm32"))]
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Boxed future helper for object-safe async seams (`wasm32` single-threaded).
#[cfg(target_arch = "wasm32")]
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Error returned by Durable Object lifecycle, storage, and command operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectError {
    Storage(String),
    Serialization(String),
    ActorStopped(ObjectId),
    RemoteUnavailable { id: ObjectId, endpoint: String },
    Handler(ContractError),
}

impl fmt::Display for ObjectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(msg) => write!(f, "storage error: {msg}"),
            Self::Serialization(msg) => write!(f, "serialization error: {msg}"),
            Self::ActorStopped(id) => write!(f, "durable object stopped: {id}"),
            Self::RemoteUnavailable { id, endpoint } => {
                write!(f, "remote durable object `{id}` at `{endpoint}` is not reachable locally")
            }
            Self::Handler(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ObjectError {}

impl From<ContractError> for ObjectError {
    fn from(err: ContractError) -> Self {
        Self::Handler(err)
    }
}

/// Unique identifier for a transactional outbox effect within an object instance.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EffectId(pub String);

impl EffectId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EffectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Declarative external side effect scheduled transactionally by a [`DurableObject`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectRequest {
    pub id: EffectId,
    pub kind: String,
    pub payload: Vec<u8>,
}

/// Directive recorded in a [`TurnCommit`] for the host's [`EffectRunner`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectDirective {
    Schedule(EffectRequest),
    Cancel(EffectId),
}

/// Outcome delivered back to [`DurableObject::on_effect_finished`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectOutcome {
    /// The effect completed and returned serialized output bytes.
    Completed(Vec<u8>),
    /// The effect failed with an error message.
    Failed(String),
    /// The host crashed or ownership changed while this effect was in flight.
    ///
    /// Hosts never blindly replay in-flight effects; the object decides explicitly
    /// whether to retry, compensate, or escalate.
    Interrupted,
}

impl EffectOutcome {
    /// Decode a [`Self::Completed`] JSON payload.
    pub fn decode_json<T: DeserializeOwned>(&self) -> Result<Option<T>, ObjectError> {
        match self {
            Self::Completed(bytes) => serde_json::from_slice(bytes)
                .map(Some)
                .map_err(|err| ObjectError::Serialization(err.to_string())),
            Self::Failed(_) | Self::Interrupted => Ok(None),
        }
    }
}

/// Single key-value mutation staged inside a [`TurnCommit`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvOp {
    Put { key: String, value: Vec<u8> },
    Delete { key: String },
}

/// Serialized event frame persisted atomically alongside KV state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedEvent {
    pub cursor: Cursor,
    pub payload: Vec<u8>,
}

/// Alarm state change staged inside a [`TurnCommit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum AlarmUpdate {
    #[default]
    Unchanged,
    Set {
        after_ms: u64,
    },
    Clear,
}

/// Atomic commit bundle produced by one [`DurableObject`] turn.
///
/// Storage backends MUST apply all KV operations, persisted events, alarm updates,
/// and in-flight effect tracking atomically so crashes cannot leave state, event history,
/// alarms, or outbox effects out of sync.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnCommit {
    pub kv_ops: Vec<KvOp>,
    pub events: Vec<PersistedEvent>,
    pub alarm: AlarmUpdate,
    pub effects: Vec<EffectDirective>,
    pub resolved_effects: Vec<EffectId>,
}

impl TurnCommit {
    pub fn is_empty(&self) -> bool {
        self.kv_ops.is_empty()
            && self.events.is_empty()
            && matches!(self.alarm, AlarmUpdate::Unchanged)
            && self.effects.is_empty()
            && self.resolved_effects.is_empty()
    }
}

/// Full durable state loaded when activating or recovering an object instance.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectSnapshot {
    pub kv: BTreeMap<String, Vec<u8>>,
    pub last_cursor: Cursor,
    pub events: Vec<PersistedEvent>,
    pub pending_alarm_ms: Option<u64>,
    pub in_flight_effects: Vec<EffectRequest>,
}

/// Read-only view of an object's persisted KV state passed to [`DurableObject::on_start`].
#[derive(Debug, Clone)]
pub struct ObjectState {
    id: ObjectId,
    kv: BTreeMap<String, Vec<u8>>,
}

impl ObjectState {
    pub fn new(id: ObjectId, kv: BTreeMap<String, Vec<u8>>) -> Self {
        Self { id, kv }
    }

    pub fn id(&self) -> &ObjectId {
        &self.id
    }

    pub fn get_bytes(&self, key: &str) -> Option<&[u8]> {
        self.kv.get(key).map(Vec::as_slice)
    }

    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, ObjectError> {
        let Some(bytes) = self.kv.get(key) else {
            return Ok(None);
        };
        serde_json::from_slice(bytes)
            .map(Some)
            .map_err(|err| ObjectError::Serialization(err.to_string()))
    }
}

/// Transactional turn context passed to [`DurableObject`] handlers.
///
/// Mutations staged on `ObjectTx` are isolated until the handler returns `Ok(...)` and the
/// host commits the resulting [`TurnCommit`] via [`ObjectStore::commit_turn`]. If a handler
/// returns `Err(...)`, all staged writes, events, alarms, and effects are discarded.
pub struct ObjectTx<'a, E: Serialize + Clone> {
    id: &'a ObjectId,
    base_kv: &'a BTreeMap<String, Vec<u8>>,
    overlay: BTreeMap<String, Option<Vec<u8>>>,
    kv_ops: Vec<KvOp>,
    cursor: Cursor,
    typed_events: Vec<StreamFrame<E>>,
    persisted_events: Vec<PersistedEvent>,
    alarm: AlarmUpdate,
    effects: Vec<EffectDirective>,
}

impl<'a, E: Serialize + Clone> ObjectTx<'a, E> {
    pub fn new(id: &'a ObjectId, base_kv: &'a BTreeMap<String, Vec<u8>>, last_cursor: Cursor) -> Self {
        Self {
            id,
            base_kv,
            overlay: BTreeMap::new(),
            kv_ops: Vec::new(),
            cursor: last_cursor,
            typed_events: Vec::new(),
            persisted_events: Vec::new(),
            alarm: AlarmUpdate::Unchanged,
            effects: Vec::new(),
        }
    }

    pub fn id(&self) -> &ObjectId {
        self.id
    }

    /// Read raw bytes from the staged overlay, falling back to committed state.
    pub fn get_bytes(&self, key: &str) -> Option<&[u8]> {
        if let Some(staged) = self.overlay.get(key) {
            return staged.as_deref();
        }
        self.base_kv.get(key).map(Vec::as_slice)
    }

    /// Read and deserialize a JSON value from the staged overlay or committed state.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, ObjectError> {
        let Some(bytes) = self.get_bytes(key) else {
            return Ok(None);
        };
        serde_json::from_slice(bytes)
            .map(Some)
            .map_err(|err| ObjectError::Serialization(err.to_string()))
    }

    /// Stage a raw byte write.
    pub fn put_bytes(&mut self, key: impl Into<String>, value: Vec<u8>) {
        let key = key.into();
        self.overlay.insert(key.clone(), Some(value.clone()));
        self.kv_ops.push(KvOp::Put { key, value });
    }

    /// Stage a JSON-serialized write.
    pub fn put<T: Serialize>(&mut self, key: impl Into<String>, value: &T) -> Result<(), ObjectError> {
        let bytes = serde_json::to_vec(value)
            .map_err(|err| ObjectError::Serialization(err.to_string()))?;
        self.put_bytes(key, bytes);
        Ok(())
    }

    /// Stage a key deletion.
    pub fn delete(&mut self, key: impl Into<String>) {
        let key = key.into();
        self.overlay.insert(key.clone(), None);
        self.kv_ops.push(KvOp::Delete { key });
    }

    /// Stage a typed event frame for atomic persistence and post-commit live fan-out.
    pub fn emit(&mut self, event: E) -> Result<Cursor, ObjectError> {
        let payload = serde_json::to_vec(&event)
            .map_err(|err| ObjectError::Serialization(err.to_string()))?;
        self.cursor = self.cursor.next();
        let cursor = self.cursor;
        self.persisted_events.push(PersistedEvent { cursor, payload });
        self.typed_events.push(StreamFrame { cursor, event });
        Ok(cursor)
    }

    /// Schedule (or replace) a one-shot durable alarm.
    pub fn schedule_alarm(&mut self, after: Duration) {
        let after_ms = u64::try_from(after.as_millis()).unwrap_or(u64::MAX);
        self.alarm = AlarmUpdate::Set { after_ms };
    }

    /// Clear any pending durable alarm.
    pub fn clear_alarm(&mut self) {
        self.alarm = AlarmUpdate::Clear;
    }

    /// Schedule a transactional outbox effect with raw bytes payload.
    pub fn schedule_effect_bytes(
        &mut self,
        id: impl Into<EffectId>,
        kind: impl Into<String>,
        payload: Vec<u8>,
    ) {
        self.effects.push(EffectDirective::Schedule(EffectRequest {
            id: id.into(),
            kind: kind.into(),
            payload,
        }));
    }

    /// Schedule a transactional outbox effect with a JSON-serialized payload.
    pub fn schedule_effect<P: Serialize>(
        &mut self,
        id: impl Into<EffectId>,
        kind: impl Into<String>,
        payload: &P,
    ) -> Result<(), ObjectError> {
        let bytes = serde_json::to_vec(payload)
            .map_err(|err| ObjectError::Serialization(err.to_string()))?;
        self.schedule_effect_bytes(id, kind, bytes);
        Ok(())
    }

    /// Cancel an in-flight transactional outbox effect.
    pub fn cancel_effect(&mut self, id: impl Into<EffectId>) {
        self.effects.push(EffectDirective::Cancel(id.into()));
    }

    /// Finalize this transaction into a [`TurnCommit`] and post-commit typed event frames.
    pub fn into_commit(self, resolved_effects: Vec<EffectId>) -> (TurnCommit, Vec<StreamFrame<E>>, Cursor) {
        let commit = TurnCommit {
            kv_ops: self.kv_ops,
            events: self.persisted_events,
            alarm: self.alarm,
            effects: self.effects,
            resolved_effects,
        };
        (commit, self.typed_events, self.cursor)
    }
}

/// Extension Seam 1: Atomic storage & state-engine backend for [`DurableObject`] instances.
pub trait ObjectStore: MaybeSend + MaybeSync + 'static {
    fn load_snapshot<'a>(
        &'a self,
        id: &'a ObjectId,
    ) -> BoxFuture<'a, Result<ObjectSnapshot, ObjectError>>;

    fn commit_turn<'a>(
        &'a self,
        id: &'a ObjectId,
        commit: TurnCommit,
    ) -> BoxFuture<'a, Result<(), ObjectError>>;

    fn read_events_since<'a>(
        &'a self,
        id: &'a ObjectId,
        since: Cursor,
    ) -> BoxFuture<'a, Result<Vec<PersistedEvent>, ObjectError>>;
}

/// Extension Seam 2: External side-effect executor for transactional outbox directives.
pub trait EffectRunner: MaybeSend + MaybeSync + 'static {
    fn run<'a>(&'a self, request: EffectRequest) -> BoxFuture<'a, Result<Vec<u8>, String>>;
}

/// Default [`EffectRunner`] that rejects effect execution when no runner is configured.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopEffectRunner;

impl EffectRunner for NoopEffectRunner {
    fn run<'a>(&'a self, request: EffectRequest) -> BoxFuture<'a, Result<Vec<u8>, String>> {
        Box::pin(async move {
            Err(format!(
                "no effect runner configured for effect `{}` (kind `{}`)",
                request.id, request.kind
            ))
        })
    }
}

/// Resolved placement of a [`DurableObject`] instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObjectLocation {
    Local,
    Remote { endpoint: String },
}

/// Extension Seam 3: Location-transparent placement resolver for [`ObjectId`].
pub trait ObjectLocator: MaybeSend + MaybeSync + 'static {
    fn locate<'a>(&'a self, id: &'a ObjectId) -> BoxFuture<'a, Result<ObjectLocation, ObjectError>>;
}

/// Default [`ObjectLocator`] resolving all objects to the local host.
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalObjectLocator;

impl ObjectLocator for LocalObjectLocator {
    fn locate<'a>(&'a self, _id: &'a ObjectId) -> BoxFuture<'a, Result<ObjectLocation, ObjectError>> {
        Box::pin(async { Ok(ObjectLocation::Local) })
    }
}

/// Runtime-agnostic single-writer transactional Durable Object contract.
///
/// Handlers are pure, deterministic transitions over [`ObjectState`] and [`ObjectTx`].
/// External async side effects are declared via [`ObjectTx::schedule_effect`] and resolved
/// via [`DurableObject::on_effect_finished`].
pub trait DurableObject: Sized + MaybeSend + 'static {
    const NAMESPACE: &'static str;
    const DESCRIPTION: &'static str = "";
    type Command: Serialize + DeserializeOwned + MaybeSend + 'static;
    type Reply: Serialize + DeserializeOwned + MaybeSend + 'static;
    type Event: Serialize + DeserializeOwned + Clone + MaybeSend + 'static;

    /// Restore or initialize in-memory state from the persisted [`ObjectState`].
    fn on_start(id: ObjectId, state: &ObjectState) -> Result<Self, ObjectError>;

    /// Process one strongly typed command serially (single-writer guarantee).
    fn on_command(
        &mut self,
        cmd: Self::Command,
        tx: &mut ObjectTx<'_, Self::Event>,
    ) -> Result<Self::Reply, ObjectError>;

    /// Optional scheduled alarm handler.
    fn on_alarm(&mut self, _tx: &mut ObjectTx<'_, Self::Event>) -> Result<(), ObjectError> {
        Ok(())
    }

    /// Optional callback invoked when a scheduled outbox effect completes, fails, or is
    /// interrupted by a crash/restart.
    fn on_effect_finished(
        &mut self,
        _id: EffectId,
        _outcome: EffectOutcome,
        _tx: &mut ObjectTx<'_, Self::Event>,
    ) -> Result<(), ObjectError> {
        Ok(())
    }
}

#[derive(Default)]
struct StoredObjectRecord {
    kv: BTreeMap<String, Vec<u8>>,
    last_cursor: Cursor,
    events: VecDeque<PersistedEvent>,
    pending_alarm_ms: Option<u64>,
    in_flight_effects: BTreeMap<EffectId, EffectRequest>,
}

/// Thread-safe in-memory [`ObjectStore`] with atomic turn commits for development and tests.
pub struct MemoryStore {
    max_history: usize,
    objects: RwLock<BTreeMap<ObjectId, StoredObjectRecord>>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            max_history: 256,
            objects: RwLock::new(BTreeMap::new()),
        }
    }

    pub fn with_max_history(mut self, max_history: usize) -> Self {
        self.max_history = max_history;
        self
    }
}

impl ObjectStore for MemoryStore {
    fn load_snapshot<'a>(
        &'a self,
        id: &'a ObjectId,
    ) -> BoxFuture<'a, Result<ObjectSnapshot, ObjectError>> {
        let result = self
            .objects
            .read()
            .map_err(|_| ObjectError::Storage("memory store lock poisoned".to_owned()))
            .map(|map| {
                map.get(id)
                    .map(|rec| ObjectSnapshot {
                        kv: rec.kv.clone(),
                        last_cursor: rec.last_cursor,
                        events: rec.events.iter().cloned().collect(),
                        pending_alarm_ms: rec.pending_alarm_ms,
                        in_flight_effects: rec.in_flight_effects.values().cloned().collect(),
                    })
                    .unwrap_or_default()
            });
        Box::pin(async move { result })
    }

    fn commit_turn<'a>(
        &'a self,
        id: &'a ObjectId,
        commit: TurnCommit,
    ) -> BoxFuture<'a, Result<(), ObjectError>> {
        let max_history = self.max_history;
        let result = self
            .objects
            .write()
            .map_err(|_| ObjectError::Storage("memory store lock poisoned".to_owned()))
            .map(|mut map| {
                let rec = map.entry(id.clone()).or_default();
                for op in commit.kv_ops {
                    match op {
                        KvOp::Put { key, value } => {
                            rec.kv.insert(key, value);
                        }
                        KvOp::Delete { key } => {
                            rec.kv.remove(&key);
                        }
                    }
                }
                for event in commit.events {
                    if event.cursor > rec.last_cursor {
                        rec.last_cursor = event.cursor;
                    }
                    if max_history > 0 {
                        if rec.events.len() >= max_history {
                            rec.events.pop_front();
                        }
                        rec.events.push_back(event);
                    }
                }
                match commit.alarm {
                    AlarmUpdate::Unchanged => {}
                    AlarmUpdate::Set { after_ms } => {
                        rec.pending_alarm_ms = Some(after_ms);
                    }
                    AlarmUpdate::Clear => {
                        rec.pending_alarm_ms = None;
                    }
                }
                for resolved in commit.resolved_effects {
                    rec.in_flight_effects.remove(&resolved);
                }
                for directive in commit.effects {
                    match directive {
                        EffectDirective::Schedule(req) => {
                            rec.in_flight_effects.insert(req.id.clone(), req);
                        }
                        EffectDirective::Cancel(effect_id) => {
                            rec.in_flight_effects.remove(&effect_id);
                        }
                    }
                }
            });
        Box::pin(async move { result })
    }

    fn read_events_since<'a>(
        &'a self,
        id: &'a ObjectId,
        since: Cursor,
    ) -> BoxFuture<'a, Result<Vec<PersistedEvent>, ObjectError>> {
        let result = self
            .objects
            .read()
            .map_err(|_| ObjectError::Storage("memory store lock poisoned".to_owned()))
            .map(|map| {
                map.get(id)
                    .map(|rec| {
                        rec.events
                            .iter()
                            .filter(|event| event.cursor > since)
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default()
            });
        Box::pin(async move { result })
    }
}

/// Optional native Tokio single-writer actor host.
#[cfg(feature = "tokio")]
mod tokio_host {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::{broadcast, mpsc, oneshot};

    /// Live resumable subscription to a Durable Object's event stream.
    pub struct ObjectSubscription<E> {
        backlog: VecDeque<StreamFrame<E>>,
        rx: broadcast::Receiver<StreamFrame<E>>,
        last_cursor: Cursor,
    }

    impl<E: Clone> ObjectSubscription<E> {
        /// Receive the next event frame strictly after the initial resume cursor.
        pub async fn next(&mut self) -> Option<StreamFrame<E>> {
            if let Some(frame) = self.backlog.pop_front() {
                self.last_cursor = frame.cursor;
                return Some(frame);
            }
            loop {
                match self.rx.recv().await {
                    Ok(frame) if frame.cursor > self.last_cursor => {
                        self.last_cursor = frame.cursor;
                        return Some(frame);
                    }
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        }
    }

    type SubscribeReply<E> = Result<(Vec<StreamFrame<E>>, broadcast::Receiver<StreamFrame<E>>), ObjectError>;

    enum ActorMessage<T: DurableObject> {
        Command {
            cmd: T::Command,
            reply: oneshot::Sender<Result<T::Reply, ObjectError>>,
        },
        Subscribe {
            since: Cursor,
            reply: oneshot::Sender<SubscribeReply<T::Event>>,
        },
        Alarm,
        EffectFinished {
            id: EffectId,
            outcome: EffectOutcome,
        },
    }

    /// Strongly typed handle to a single [`DurableObject`] instance.
    pub struct ObjectStub<T: DurableObject> {
        id: ObjectId,
        tx: mpsc::Sender<ActorMessage<T>>,
    }

    impl<T: DurableObject> Clone for ObjectStub<T> {
        fn clone(&self) -> Self {
            Self {
                id: self.id.clone(),
                tx: self.tx.clone(),
            }
        }
    }

    impl<T: DurableObject> ObjectStub<T> {
        pub fn id(&self) -> &ObjectId {
            &self.id
        }

        pub async fn call(&self, cmd: T::Command) -> Result<T::Reply, ObjectError> {
            let (reply_tx, reply_rx) = oneshot::channel();
            self.tx
                .send(ActorMessage::Command { cmd, reply: reply_tx })
                .await
                .map_err(|_| ObjectError::ActorStopped(self.id.clone()))?;
            reply_rx
                .await
                .map_err(|_| ObjectError::ActorStopped(self.id.clone()))?
        }

        pub async fn subscribe(&self, since: Cursor) -> Result<ObjectSubscription<T::Event>, ObjectError> {
            let (reply_tx, reply_rx) = oneshot::channel();
            self.tx
                .send(ActorMessage::Subscribe {
                    since,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| ObjectError::ActorStopped(self.id.clone()))?;
            let (backlog, rx) = reply_rx
                .await
                .map_err(|_| ObjectError::ActorStopped(self.id.clone()))??;
            Ok(ObjectSubscription {
                backlog: backlog.into(),
                rx,
                last_cursor: since,
            })
        }
    }

    /// Native in-process Tokio runtime for a [`DurableObject`] namespace.
    ///
    /// Guarantees that at most one single-writer actor task runs per [`ObjectId`].
    pub struct ObjectNamespace<T: DurableObject> {
        store: Arc<dyn ObjectStore>,
        effect_runner: Arc<dyn EffectRunner>,
        locator: Arc<dyn ObjectLocator>,
        actors: RwLock<HashMap<ObjectId, mpsc::Sender<ActorMessage<T>>>>,
    }

    impl<T: DurableObject> ObjectNamespace<T> {
        pub fn new(store: Arc<dyn ObjectStore>) -> Self {
            Self {
                store,
                effect_runner: Arc::new(NoopEffectRunner),
                locator: Arc::new(LocalObjectLocator),
                actors: RwLock::new(HashMap::new()),
            }
        }

        pub fn with_effect_runner(mut self, runner: Arc<dyn EffectRunner>) -> Self {
            self.effect_runner = runner;
            self
        }

        pub fn with_locator(mut self, locator: Arc<dyn ObjectLocator>) -> Self {
            self.locator = locator;
            self
        }

        /// Resolve (and lazily activate) the single-writer actor for `key`.
        pub async fn get(&self, key: impl Into<String>) -> Result<ObjectStub<T>, ObjectError> {
            let id = ObjectId::new(T::NAMESPACE, key);

            match self.locator.locate(&id).await? {
                ObjectLocation::Local => {}
                ObjectLocation::Remote { endpoint } => {
                    return Err(ObjectError::RemoteUnavailable { id, endpoint });
                }
            }

            if let Some(tx) = self
                .actors
                .read()
                .map_err(|_| ObjectError::Storage("actor registry lock poisoned".to_owned()))?
                .get(&id)
                .filter(|tx| !tx.is_closed())
                .cloned()
            {
                return Ok(ObjectStub { id, tx });
            }

            let snapshot = self.store.load_snapshot(&id).await?;
            let state = ObjectState::new(id.clone(), snapshot.kv.clone());
            let object = T::on_start(id.clone(), &state)?;

            let mut guard = self
                .actors
                .write()
                .map_err(|_| ObjectError::Storage("actor registry lock poisoned".to_owned()))?;
            if let Some(tx) = guard.get(&id).filter(|tx| !tx.is_closed()).cloned() {
                return Ok(ObjectStub { id, tx });
            }

            let (tx, rx) = mpsc::channel(128);
            guard.insert(id.clone(), tx.clone());
            drop(guard);

            let host = ActorHost {
                id: id.clone(),
                object,
                kv: snapshot.kv,
                last_cursor: snapshot.last_cursor,
                store: Arc::clone(&self.store),
                effect_runner: Arc::clone(&self.effect_runner),
                broadcast: broadcast::channel(256).0,
                mailbox_tx: tx.clone(),
                alarm_task: None,
                effect_tasks: HashMap::new(),
            };
            tokio::spawn(host.run(rx, snapshot.pending_alarm_ms, snapshot.in_flight_effects));

            Ok(ObjectStub { id, tx })
        }
    }

    struct ActorHost<T: DurableObject> {
        id: ObjectId,
        object: T,
        kv: BTreeMap<String, Vec<u8>>,
        last_cursor: Cursor,
        store: Arc<dyn ObjectStore>,
        effect_runner: Arc<dyn EffectRunner>,
        broadcast: broadcast::Sender<StreamFrame<T::Event>>,
        mailbox_tx: mpsc::Sender<ActorMessage<T>>,
        alarm_task: Option<tokio::task::JoinHandle<()>>,
        effect_tasks: HashMap<EffectId, tokio::task::JoinHandle<()>>,
    }

    impl<T: DurableObject> ActorHost<T> {
        async fn run(
            mut self,
            mut rx: mpsc::Receiver<ActorMessage<T>>,
            initial_alarm_ms: Option<u64>,
            interrupted_effects: Vec<EffectRequest>,
        ) {
            if let Some(ms) = initial_alarm_ms {
                self.schedule_alarm_task(ms);
            }

            // Deliver explicit `Interrupted` outcomes for any effects that were in flight
            // before a crash or eviction, rather than blindly replaying them.
            for effect in interrupted_effects {
                let _ = self
                    .handle_effect_finished(effect.id, EffectOutcome::Interrupted)
                    .await;
            }

            while let Some(msg) = rx.recv().await {
                match msg {
                    ActorMessage::Command { cmd, reply } => {
                        let res = self.handle_command(cmd).await;
                        let _ = reply.send(res);
                    }
                    ActorMessage::Subscribe { since, reply } => {
                        let res = self.handle_subscribe(since).await;
                        let _ = reply.send(res);
                    }
                    ActorMessage::Alarm => {
                        let _ = self.handle_alarm().await;
                    }
                    ActorMessage::EffectFinished { id, outcome } => {
                        let _ = self.handle_effect_finished(id, outcome).await;
                    }
                }
            }

            if let Some(task) = self.alarm_task.take() {
                task.abort();
            }
            for (_, task) in self.effect_tasks.drain() {
                task.abort();
            }
        }

        async fn handle_command(&mut self, cmd: T::Command) -> Result<T::Reply, ObjectError> {
            let mut tx = ObjectTx::new(&self.id, &self.kv, self.last_cursor);
            let reply = self.object.on_command(cmd, &mut tx)?;
            let (commit, events, next_cursor) = tx.into_commit(Vec::new());
            self.apply_commit(commit, events, next_cursor).await?;
            Ok(reply)
        }

        async fn handle_alarm(&mut self) -> Result<(), ObjectError> {
            let mut tx = ObjectTx::new(&self.id, &self.kv, self.last_cursor);
            tx.clear_alarm();
            self.object.on_alarm(&mut tx)?;
            let (commit, events, next_cursor) = tx.into_commit(Vec::new());
            self.apply_commit(commit, events, next_cursor).await
        }

        async fn handle_effect_finished(
            &mut self,
            id: EffectId,
            outcome: EffectOutcome,
        ) -> Result<(), ObjectError> {
            self.effect_tasks.remove(&id);
            let mut tx = ObjectTx::new(&self.id, &self.kv, self.last_cursor);
            self.object.on_effect_finished(id.clone(), outcome, &mut tx)?;
            let (commit, events, next_cursor) = tx.into_commit(vec![id]);
            self.apply_commit(commit, events, next_cursor).await
        }

        async fn handle_subscribe(&mut self, since: Cursor) -> SubscribeReply<T::Event> {
            let rx = self.broadcast.subscribe();
            let raw_events = self.store.read_events_since(&self.id, since).await?;
            let mut frames = Vec::with_capacity(raw_events.len());
            for item in raw_events {
                let event: T::Event = serde_json::from_slice(&item.payload)
                    .map_err(|err| ObjectError::Serialization(err.to_string()))?;
                frames.push(StreamFrame {
                    cursor: item.cursor,
                    event,
                });
            }
            Ok((frames, rx))
        }

        async fn apply_commit(
            &mut self,
            commit: TurnCommit,
            events: Vec<StreamFrame<T::Event>>,
            next_cursor: Cursor,
        ) -> Result<(), ObjectError> {
            if !commit.is_empty() {
                self.store.commit_turn(&self.id, commit.clone()).await?;
            }

            // Apply committed mutations to local actor memory only after durable commit succeeds.
            for op in commit.kv_ops {
                match op {
                    KvOp::Put { key, value } => {
                        self.kv.insert(key, value);
                    }
                    KvOp::Delete { key } => {
                        self.kv.remove(&key);
                    }
                }
            }
            self.last_cursor = next_cursor;

            for frame in events {
                let _ = self.broadcast.send(frame);
            }

            match commit.alarm {
                AlarmUpdate::Unchanged => {}
                AlarmUpdate::Set { after_ms } => self.schedule_alarm_task(after_ms),
                AlarmUpdate::Clear => {
                    if let Some(prev) = self.alarm_task.take() {
                        prev.abort();
                    }
                }
            }

            for directive in commit.effects {
                match directive {
                    EffectDirective::Schedule(request) => {
                        let effect_id = request.id.clone();
                        if let Some(prev) = self.effect_tasks.remove(&effect_id) {
                            prev.abort();
                        }
                        let runner = Arc::clone(&self.effect_runner);
                        let mailbox = self.mailbox_tx.clone();
                        let task_id = effect_id.clone();
                        let handle = tokio::spawn(async move {
                            let outcome = match runner.run(request).await {
                                Ok(bytes) => EffectOutcome::Completed(bytes),
                                Err(msg) => EffectOutcome::Failed(msg),
                            };
                            let _ = mailbox
                                .send(ActorMessage::EffectFinished {
                                    id: task_id,
                                    outcome,
                                })
                                .await;
                        });
                        self.effect_tasks.insert(effect_id, handle);
                    }
                    EffectDirective::Cancel(effect_id) => {
                        if let Some(prev) = self.effect_tasks.remove(&effect_id) {
                            prev.abort();
                        }
                    }
                }
            }

            Ok(())
        }

        fn schedule_alarm_task(&mut self, after_ms: u64) {
            if let Some(prev) = self.alarm_task.take() {
                prev.abort();
            }
            let tx = self.mailbox_tx.clone();
            self.alarm_task = Some(tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(after_ms)).await;
                let _ = tx.send(ActorMessage::Alarm).await;
            }));
        }
    }
}

#[cfg(feature = "tokio")]
pub use tokio_host::{ObjectNamespace, ObjectStub, ObjectSubscription};

#[cfg(all(test, feature = "tokio"))]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[derive(Debug, Serialize, Deserialize)]
    enum CounterCmd {
        Add(i64),
        FailAfterMutation,
        Get,
        ScheduleReset(u64),
        RunEffect { id: String, input: String },
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    enum CounterEvent {
        Updated(i64),
        Reset,
        EffectDone(String),
        EffectInterrupted(String),
    }

    struct CounterObject {
        value: i64,
    }

    impl DurableObject for CounterObject {
        const NAMESPACE: &'static str = "counter";
        type Command = CounterCmd;
        type Reply = i64;
        type Event = CounterEvent;

        fn on_start(_id: ObjectId, state: &ObjectState) -> Result<Self, ObjectError> {
            let value = state.get("value")?.unwrap_or(0);
            Ok(Self { value })
        }

        fn on_command(
            &mut self,
            cmd: Self::Command,
            tx: &mut ObjectTx<'_, Self::Event>,
        ) -> Result<Self::Reply, ObjectError> {
            match cmd {
                CounterCmd::Add(delta) => {
                    let next = self.value + delta;
                    tx.put("value", &next)?;
                    tx.emit(CounterEvent::Updated(next))?;
                    self.value = next;
                    Ok(self.value)
                }
                CounterCmd::FailAfterMutation => {
                    tx.put("value", &999_i64)?;
                    tx.emit(CounterEvent::Updated(999))?;
                    Err(ObjectError::Handler(ContractError::bad_request(
                        "rollback staged turn",
                    )))
                }
                CounterCmd::Get => Ok(self.value),
                CounterCmd::ScheduleReset(ms) => {
                    tx.schedule_alarm(Duration::from_millis(ms));
                    Ok(self.value)
                }
                CounterCmd::RunEffect { id, input } => {
                    tx.schedule_effect(EffectId::new(id), "echo", &input)?;
                    Ok(self.value)
                }
            }
        }

        fn on_alarm(&mut self, tx: &mut ObjectTx<'_, Self::Event>) -> Result<(), ObjectError> {
            self.value = 0;
            tx.put("value", &self.value)?;
            tx.emit(CounterEvent::Reset)?;
            Ok(())
        }

        fn on_effect_finished(
            &mut self,
            id: EffectId,
            outcome: EffectOutcome,
            tx: &mut ObjectTx<'_, Self::Event>,
        ) -> Result<(), ObjectError> {
            match outcome {
                EffectOutcome::Completed(bytes) => {
                    let text: String = serde_json::from_slice(&bytes)
                        .map_err(|e| ObjectError::Serialization(e.to_string()))?;
                    tx.emit(CounterEvent::EffectDone(text))?;
                }
                EffectOutcome::Interrupted => {
                    tx.emit(CounterEvent::EffectInterrupted(id.0))?;
                }
                EffectOutcome::Failed(_) => {}
            }
            Ok(())
        }
    }

    struct EchoRunner;
    impl EffectRunner for EchoRunner {
        fn run<'a>(&'a self, request: EffectRequest) -> BoxFuture<'a, Result<Vec<u8>, String>> {
            Box::pin(async move { Ok(request.payload) })
        }
    }

    #[tokio::test]
    async fn atomic_commit_rollback_replay_and_alarm() {
        let store = Arc::new(MemoryStore::new());
        let ns = ObjectNamespace::<CounterObject>::new(store.clone())
            .with_effect_runner(Arc::new(EchoRunner));
        let stub = ns.get("room-1").await.unwrap();

        assert_eq!(stub.call(CounterCmd::Add(3)).await.unwrap(), 3);
        assert_eq!(stub.call(CounterCmd::Add(4)).await.unwrap(), 7);

        // Failed turn discards staged KV writes and staged events atomically.
        assert!(stub.call(CounterCmd::FailAfterMutation).await.is_err());
        assert_eq!(stub.call(CounterCmd::Get).await.unwrap(), 7);

        // Resumable subscription replays persisted frames after Cursor::ZERO.
        let mut sub = stub.subscribe(Cursor::ZERO).await.unwrap();
        let first = sub.next().await.unwrap();
        let second = sub.next().await.unwrap();
        assert_eq!(first.cursor, Cursor(1));
        assert_eq!(first.event, CounterEvent::Updated(3));
        assert_eq!(second.cursor, Cursor(2));
        assert_eq!(second.event, CounterEvent::Updated(7));

        // Transactional outbox effect executes asynchronously and delivers result.
        stub.call(CounterCmd::RunEffect {
            id: "eff-1".to_owned(),
            input: "ping".to_owned(),
        })
        .await
        .unwrap();
        let eff_event = sub.next().await.unwrap();
        assert_eq!(eff_event.event, CounterEvent::EffectDone("ping".to_owned()));

        // Alarm resets persisted state and emits an event.
        stub.call(CounterCmd::ScheduleReset(15)).await.unwrap();
        let reset = sub.next().await.unwrap();
        assert_eq!(reset.event, CounterEvent::Reset);
        assert_eq!(stub.call(CounterCmd::Get).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn restart_delivers_interrupted_for_persisted_in_flight_effect() {
        let store = Arc::new(MemoryStore::new());
        let id = ObjectId::new(CounterObject::NAMESPACE, "recover-1");

        // Simulate a persisted turn that crashed before its scheduled effect completed.
        store
            .commit_turn(
                &id,
                TurnCommit {
                    effects: vec![EffectDirective::Schedule(EffectRequest {
                        id: EffectId::new("eff-crash"),
                        kind: "webhook".to_owned(),
                        payload: b"\"hello\"".to_vec(),
                    })],
                    ..TurnCommit::default()
                },
            )
            .await
            .unwrap();

        // A fresh namespace activating the same object receives `EffectOutcome::Interrupted`.
        let ns = ObjectNamespace::<CounterObject>::new(store.clone());
        let stub = ns.get("recover-1").await.unwrap();
        let mut sub = stub.subscribe(Cursor::ZERO).await.unwrap();
        let frame = sub.next().await.unwrap();
        assert_eq!(
            frame.event,
            CounterEvent::EffectInterrupted("eff-crash".to_owned())
        );
    }
}
