//! Platform-agnostic Durable Object abstraction and native single-writer Tokio runtime.

use octara_durable_contract::{ContractError, Cursor, ObjectId, StreamFrame};
use serde::{Serialize, de::DeserializeOwned};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot};

/// Boxed future helper for object-safe async traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Error returned by Durable Object lifecycle and command operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectError {
    Storage(String),
    Serialization(String),
    ActorStopped(ObjectId),
    Handler(ContractError),
}

impl std::fmt::Display for ObjectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(msg) => write!(f, "storage error: {msg}"),
            Self::Serialization(msg) => write!(f, "serialization error: {msg}"),
            Self::ActorStopped(id) => write!(f, "durable object stopped: {id}"),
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

/// Pluggable key-value storage scoped to a single [`ObjectId`].
///
/// The default [`MemoryStorage`] enables zero-dependency tests and development.
/// Production backends (such as SQLite WAL or Cloudflare Durable Object Storage)
/// implement this same trait.
pub trait ObjectStorage: Send + Sync + 'static {
    fn get_bytes<'a>(&'a self, id: &'a ObjectId, key: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, ObjectError>>;
    fn put_bytes<'a>(
        &'a self,
        id: &'a ObjectId,
        key: &'a str,
        value: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), ObjectError>>;
    fn delete<'a>(&'a self, id: &'a ObjectId, key: &'a str) -> BoxFuture<'a, Result<(), ObjectError>>;
}

/// Scoped storage view passed to a single Durable Object instance.
#[derive(Clone)]
pub struct ScopedStorage {
    id: ObjectId,
    backend: Arc<dyn ObjectStorage>,
}

impl ScopedStorage {
    pub fn new(id: ObjectId, backend: Arc<dyn ObjectStorage>) -> Self {
        Self { id, backend }
    }

    pub fn id(&self) -> &ObjectId {
        &self.id
    }

    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, ObjectError> {
        let Some(bytes) = self.backend.get_bytes(&self.id, key).await? else {
            return Ok(None);
        };
        let value = serde_json::from_slice(&bytes)
            .map_err(|err| ObjectError::Serialization(err.to_string()))?;
        Ok(Some(value))
    }

    pub async fn put<T: Serialize>(&self, key: &str, value: &T) -> Result<(), ObjectError> {
        let bytes = serde_json::to_vec(value)
            .map_err(|err| ObjectError::Serialization(err.to_string()))?;
        self.backend.put_bytes(&self.id, key, bytes).await
    }

    pub async fn delete(&self, key: &str) -> Result<(), ObjectError> {
        self.backend.delete(&self.id, key).await
    }
}

/// Thread-safe in-memory [`ObjectStorage`] for local development and deterministic tests.
#[derive(Default)]
pub struct MemoryStorage {
    data: RwLock<HashMap<(ObjectId, String), Vec<u8>>>,
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ObjectStorage for MemoryStorage {
    fn get_bytes<'a>(
        &'a self,
        id: &'a ObjectId,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, ObjectError>> {
        let result = self
            .data
            .read()
            .map_err(|_| ObjectError::Storage("memory storage lock poisoned".to_owned()))
            .map(|map| map.get(&(id.clone(), key.to_owned())).cloned());
        Box::pin(async move { result })
    }

    fn put_bytes<'a>(
        &'a self,
        id: &'a ObjectId,
        key: &'a str,
        value: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), ObjectError>> {
        let result = self
            .data
            .write()
            .map_err(|_| ObjectError::Storage("memory storage lock poisoned".to_owned()))
            .map(|mut map| {
                map.insert((id.clone(), key.to_owned()), value);
            });
        Box::pin(async move { result })
    }

    fn delete<'a>(&'a self, id: &'a ObjectId, key: &'a str) -> BoxFuture<'a, Result<(), ObjectError>> {
        let result = self
            .data
            .write()
            .map_err(|_| ObjectError::Storage("memory storage lock poisoned".to_owned()))
            .map(|mut map| {
                map.remove(&(id.clone(), key.to_owned()));
            });
        Box::pin(async move { result })
    }
}

/// Execution context passed to [`DurableObject::on_command`] and [`DurableObject::on_alarm`].
pub struct ObjectCtx<E: Clone + Send + 'static> {
    id: ObjectId,
    storage: ScopedStorage,
    cursor: Cursor,
    history: VecDeque<StreamFrame<E>>,
    max_history: usize,
    tx: broadcast::Sender<StreamFrame<E>>,
    pending_alarm: Option<Duration>,
}

impl<E: Clone + Send + 'static> ObjectCtx<E> {
    fn new(id: ObjectId, storage: ScopedStorage, max_history: usize) -> Self {
        let (tx, _) = broadcast::channel(256);
        Self {
            id,
            storage,
            cursor: Cursor::ZERO,
            history: VecDeque::with_capacity(max_history.min(256)),
            max_history,
            tx,
            pending_alarm: None,
        }
    }

    pub fn id(&self) -> &ObjectId {
        &self.id
    }

    pub fn storage(&self) -> &ScopedStorage {
        &self.storage
    }

    /// Broadcast a typed event to all live subscribers and retain it for resumable replay.
    pub fn emit(&mut self, event: E) -> Cursor {
        self.cursor = self.cursor.next();
        let frame = StreamFrame {
            cursor: self.cursor,
            event,
        };
        if self.max_history > 0 {
            if self.history.len() >= self.max_history {
                self.history.pop_front();
            }
            self.history.push_back(frame.clone());
        }
        let _ = self.tx.send(frame);
        self.cursor
    }

    /// Schedule (or replace) a one-shot alarm for this object instance.
    pub fn schedule_alarm(&mut self, after: Duration) {
        self.pending_alarm = Some(after);
    }

    fn take_pending_alarm(&mut self) -> Option<Duration> {
        self.pending_alarm.take()
    }

    fn subscribe_since(&self, since: Cursor) -> (Vec<StreamFrame<E>>, broadcast::Receiver<StreamFrame<E>>) {
        let backlog = self
            .history
            .iter()
            .filter(|frame| frame.cursor > since)
            .cloned()
            .collect();
        (backlog, self.tx.subscribe())
    }
}

/// Platform-agnostic single-writer Durable Object contract.
pub trait DurableObject: Sized + Send + 'static {
    const NAMESPACE: &'static str;
    type Command: Serialize + DeserializeOwned + Send + 'static;
    type Reply: Serialize + DeserializeOwned + Send + 'static;
    type Event: Serialize + DeserializeOwned + Clone + Send + 'static;

    /// Restore or initialize state when this object instance is activated.
    fn on_start(
        id: ObjectId,
        storage: ScopedStorage,
    ) -> impl Future<Output = Result<Self, ObjectError>> + Send;

    /// Process one strongly typed command serially (single-writer guarantee).
    fn on_command(
        &mut self,
        cmd: Self::Command,
        ctx: &mut ObjectCtx<Self::Event>,
    ) -> impl Future<Output = Result<Self::Reply, ObjectError>> + Send;

    /// Optional scheduled alarm handler.
    fn on_alarm(
        &mut self,
        _ctx: &mut ObjectCtx<Self::Event>,
    ) -> impl Future<Output = Result<(), ObjectError>> + Send {
        async { Ok(()) }
    }
}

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

type SubscribeReply<E> = (Vec<StreamFrame<E>>, broadcast::Receiver<StreamFrame<E>>);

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
            .map_err(|_| ObjectError::ActorStopped(self.id.clone()))?;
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
    storage: Arc<dyn ObjectStorage>,
    max_history: usize,
    actors: RwLock<HashMap<ObjectId, mpsc::Sender<ActorMessage<T>>>>,
}

impl<T: DurableObject> ObjectNamespace<T> {
    pub fn new(storage: Arc<dyn ObjectStorage>) -> Self {
        Self {
            storage,
            max_history: 256,
            actors: RwLock::new(HashMap::new()),
        }
    }

    pub fn with_max_history(mut self, max_history: usize) -> Self {
        self.max_history = max_history;
        self
    }

    /// Resolve (and lazily activate) the single-writer actor for `key`.
    pub async fn get(&self, key: impl Into<String>) -> Result<ObjectStub<T>, ObjectError> {
        let id = ObjectId::new(T::NAMESPACE, key);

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

        let scoped = ScopedStorage::new(id.clone(), Arc::clone(&self.storage));
        let object = T::on_start(id.clone(), scoped.clone()).await?;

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

        let ctx = ObjectCtx::new(id.clone(), scoped, self.max_history);
        let alarm_tx = tx.clone();
        tokio::spawn(run_actor_loop(object, ctx, rx, alarm_tx));

        Ok(ObjectStub { id, tx })
    }
}

async fn run_actor_loop<T: DurableObject>(
    mut object: T,
    mut ctx: ObjectCtx<T::Event>,
    mut rx: mpsc::Receiver<ActorMessage<T>>,
    alarm_tx: mpsc::Sender<ActorMessage<T>>,
) {
    let mut alarm_task: Option<tokio::task::JoinHandle<()>> = None;

    while let Some(msg) = rx.recv().await {
        match msg {
            ActorMessage::Command { cmd, reply } => {
                let result = object.on_command(cmd, &mut ctx).await;
                let _ = reply.send(result);
            }
            ActorMessage::Subscribe { since, reply } => {
                let _ = reply.send(ctx.subscribe_since(since));
            }
            ActorMessage::Alarm => {
                let _ = object.on_alarm(&mut ctx).await;
            }
        }

        if let Some(delay) = ctx.take_pending_alarm() {
            if let Some(prev) = alarm_task.take() {
                prev.abort();
            }
            let tx = alarm_tx.clone();
            alarm_task = Some(tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let _ = tx.send(ActorMessage::Alarm).await;
            }));
        }
    }

    if let Some(prev) = alarm_task.take() {
        prev.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Serialize, Deserialize)]
    enum CounterCmd {
        Add(i64),
        Get,
        ScheduleReset(u64),
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    enum CounterEvent {
        Updated(i64),
        Reset,
    }

    struct CounterObject {
        value: i64,
    }

    impl DurableObject for CounterObject {
        const NAMESPACE: &'static str = "counter";
        type Command = CounterCmd;
        type Reply = i64;
        type Event = CounterEvent;

        async fn on_start(_id: ObjectId, storage: ScopedStorage) -> Result<Self, ObjectError> {
            let value = storage.get("value").await?.unwrap_or(0);
            Ok(Self { value })
        }

        async fn on_command(
            &mut self,
            cmd: Self::Command,
            ctx: &mut ObjectCtx<Self::Event>,
        ) -> Result<Self::Reply, ObjectError> {
            match cmd {
                CounterCmd::Add(delta) => {
                    self.value += delta;
                    ctx.storage().put("value", &self.value).await?;
                    ctx.emit(CounterEvent::Updated(self.value));
                    Ok(self.value)
                }
                CounterCmd::Get => Ok(self.value),
                CounterCmd::ScheduleReset(ms) => {
                    ctx.schedule_alarm(Duration::from_millis(ms));
                    Ok(self.value)
                }
            }
        }

        async fn on_alarm(&mut self, ctx: &mut ObjectCtx<Self::Event>) -> Result<(), ObjectError> {
            self.value = 0;
            ctx.storage().put("value", &self.value).await?;
            ctx.emit(CounterEvent::Reset);
            Ok(())
        }
    }

    #[tokio::test]
    async fn single_writer_persistence_replay_and_alarm() {
        let storage = Arc::new(MemoryStorage::new());
        let ns = ObjectNamespace::<CounterObject>::new(storage.clone());
        let stub = ns.get("room-1").await.unwrap();

        assert_eq!(stub.call(CounterCmd::Add(3)).await.unwrap(), 3);
        assert_eq!(stub.call(CounterCmd::Add(4)).await.unwrap(), 7);

        // Resumable subscription replays missed frames after Cursor::ZERO.
        let mut sub = stub.subscribe(Cursor::ZERO).await.unwrap();
        let first = sub.next().await.unwrap();
        let second = sub.next().await.unwrap();
        assert_eq!(first.cursor, Cursor(1));
        assert_eq!(first.event, CounterEvent::Updated(3));
        assert_eq!(second.cursor, Cursor(2));
        assert_eq!(second.event, CounterEvent::Updated(7));

        // Alarm resets persisted state and emits an event.
        stub.call(CounterCmd::ScheduleReset(15)).await.unwrap();
        let reset = sub.next().await.unwrap();
        assert_eq!(reset.event, CounterEvent::Reset);
        assert_eq!(stub.call(CounterCmd::Get).await.unwrap(), 0);
    }
}
