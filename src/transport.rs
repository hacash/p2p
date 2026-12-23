use std::collections::HashMap;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, TryLockError};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};

use crate::budget::{Budget, Credit};
use crate::frame::{checksum, Frame, Header, FRAME_HEADER_SIZE, MAX_FRAME_BYTES};

/// The allocation limits of an independently mounted transport.
#[derive(Clone, Debug)]
pub struct TransportConfig {
    /// Active registrations plus closed registrations whose events are still queued.
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub inbound_frames: usize,
    pub inbound_bytes: usize,
    pub peer_inbound_frames: usize,
    pub peer_inbound_bytes: usize,
    pub outbound_frames: usize,
    pub outbound_bytes: usize,
    pub peer_outbound_frames: usize,
    pub peer_outbound_bytes: usize,
    /// Time to finish a started header or body, excluding time spent waiting
    /// for local ingress capacity.
    pub read_timeout: Duration,
    /// Time to write a frame header and body after the writer takes it from its queue.
    pub write_timeout: Duration,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            max_connections: 64,
            max_frame_bytes: MAX_FRAME_BYTES,
            inbound_frames: 128,
            inbound_bytes: 64 * 1024 * 1024,
            peer_inbound_frames: 16,
            peer_inbound_bytes: 64 * 1024 * 1024,
            outbound_frames: 256,
            outbound_bytes: 128 * 1024 * 1024,
            peer_outbound_frames: 16,
            peer_outbound_bytes: 64 * 1024 * 1024,
            read_timeout: Duration::from_secs(60),
            write_timeout: Duration::from_secs(10),
        }
    }
}

impl TransportConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.max_frame_bytes > MAX_FRAME_BYTES {
            return Err(ConfigError("max_frame_bytes"));
        }
        if self.read_timeout.is_zero() {
            return Err(ConfigError("read_timeout"));
        }
        if self.write_timeout.is_zero() {
            return Err(ConfigError("write_timeout"));
        }
        for (name, limit) in [
            ("max_connections", self.max_connections),
            ("inbound_frames", self.inbound_frames),
            ("inbound_bytes", self.inbound_bytes),
            ("peer_inbound_frames", self.peer_inbound_frames),
            ("peer_inbound_bytes", self.peer_inbound_bytes),
            ("outbound_frames", self.outbound_frames),
            ("outbound_bytes", self.outbound_bytes),
            ("peer_outbound_frames", self.peer_outbound_frames),
            ("peer_outbound_bytes", self.peer_outbound_bytes),
        ] {
            if limit == 0 || limit > Semaphore::MAX_PERMITS {
                return Err(ConfigError(name));
            }
        }
        for (name, bytes) in [
            ("inbound_bytes", self.inbound_bytes),
            ("peer_inbound_bytes", self.peer_inbound_bytes),
            ("outbound_bytes", self.outbound_bytes),
            ("peer_outbound_bytes", self.peer_outbound_bytes),
        ] {
            if bytes < self.max_frame_bytes + FRAME_HEADER_SIZE {
                return Err(ConfigError(name));
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct ConfigError(pub &'static str);

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid transport limit {}", self.0)
    }
}

impl std::error::Error for ConfigError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegisterError {
    Closed,
    AtCapacity,
    IdExhausted,
}

impl fmt::Display for RegisterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Closed => "transport ingress is closed",
            Self::AtCapacity => "transport connection capacity is exhausted",
            Self::IdExhausted => "connection ID range is exhausted",
        })
    }
}

impl std::error::Error for RegisterError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    Full,
    Closed,
    TooLarge,
    UnknownConnection,
}

impl fmt::Display for SendError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Full => "transport send capacity is exhausted",
            Self::Closed => "transport or connection is closing",
            Self::TooLarge => "outbound frame exceeds the configured frame size",
            Self::UnknownConnection => "connection is not registered on this transport",
        })
    }
}

impl std::error::Error for SendError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseReason {
    Disconnected,
    Shutdown,
    RemoteEof,
    InboundClosed,
    InvalidFrameLength,
    InvalidChecksum,
    ReadError(io::ErrorKind),
    ReadTimeout,
    WriteError(io::ErrorKind),
    WriteTimeout,
    InvalidOutboundBody,
    TaskAborted,
}

/// A process-wide identifier for a specific connection instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConnectionId(u64);

impl ConnectionId {
    /// Convert a routing identifier previously issued by this library.
    pub const fn from_raw(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    fn allocate() -> Result<Self, RegisterError> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map(Self)
            .map_err(|_| RegisterError::IdExhausted)
    }
}

/// A connection registration with optional direct observation of its exit.
pub struct Connection {
    id: ConnectionId,
    closed: watch::Receiver<Option<CloseReason>>,
}

impl Connection {
    pub fn id(&self) -> ConnectionId {
        self.id
    }

    /// Ingress consumers should use the ordered event stream for lifecycle events.
    pub async fn closed(&self) -> CloseReason {
        let mut closed = self.closed.clone();
        let result = closed.wait_for(Option::is_some).await;
        match result {
            Ok(reason) => reason.expect("matching close reason"),
            Err(_) => CloseReason::TaskAborted,
        }
    }
}

#[derive(Debug)]
pub enum InboundEvent {
    Registered {
        id: ConnectionId,
    },
    Message(InboundFrame),
    Closed {
        id: ConnectionId,
        reason: CloseReason,
    },
}

/// Holds the transport's frame and byte budget until dropped or consumed.
#[derive(Debug)]
pub struct InboundFrame {
    id: ConnectionId,
    frame: Frame,
    credit: InboundCredit,
}

/// Owns the budget for an admitted incoming frame.
#[derive(Debug)]
pub struct InboundCredit {
    _mount: Credit,
    _peer: Credit,
}

impl InboundFrame {
    pub fn connection_id(&self) -> ConnectionId {
        self.id
    }

    pub fn frame(&self) -> &Frame {
        &self.frame
    }

    /// Transfer the body allocation to the consumer and release transport credit.
    pub fn into_frame(self) -> Frame {
        self.frame
    }

    /// Move the allocation while retaining its transport budget independently.
    pub fn into_parts(self) -> (Frame, InboundCredit) {
        (self.frame, self.credit)
    }
}

/// One FIFO stream for connection events and incoming frames.
pub struct Inbound {
    receiver: mpsc::UnboundedReceiver<QueuedInbound>,
}

impl Inbound {
    pub async fn recv(&mut self) -> Option<InboundEvent> {
        self.receiver.recv().await.map(|queued| queued.event)
    }
}

struct QueuedInbound {
    event: InboundEvent,
    _connection_slot: Option<OwnedSemaphorePermit>,
}

#[derive(Clone)]
struct Ingress {
    events: mpsc::UnboundedSender<QueuedInbound>,
    budget: Budget,
    control: Budget,
}

/// A mount of the transport on a runtime managed by its caller.
pub struct Transport {
    runtime: Handle,
    state: Arc<Shared>,
    ingress: Ingress,
    slots: Arc<Semaphore>,
    tasks: Mutex<SessionTasks>,
}

struct Shared {
    config: TransportConfig,
    connections: RwLock<HashMap<ConnectionId, Peer>>,
    outbound: Budget,
    control: ControlBudget,
    stopping: watch::Sender<bool>,
}

struct Peer {
    send: mpsc::UnboundedSender<QueuedOutbound>,
    stop: watch::Sender<bool>,
    budget: Budget,
    control: Budget,
}

struct ControlBudget {
    kinds: &'static [u8],
    max_body_bytes: usize,
    outbound: Budget,
}

impl ControlBudget {
    const FRAMES_PER_PEER: usize = 4;

    fn contains(&self, kind: u8, bytes: usize) -> bool {
        bytes <= self.max_body_bytes && self.kinds.contains(&kind)
    }

    fn peer(&self) -> Budget {
        Budget::new(
            Self::FRAMES_PER_PEER,
            Self::FRAMES_PER_PEER * (self.max_body_bytes + FRAME_HEADER_SIZE),
        )
    }
}

struct QueuedOutbound {
    kind: u8,
    length: usize,
    body: Box<dyn AsRef<[u8]> + Send + Sync>,
    _mount_credit: Credit,
    _peer_credit: Credit,
}

#[derive(Default)]
struct SessionTasks {
    tasks: JoinSet<()>,
    first_error: Option<JoinError>,
}

impl SessionTasks {
    fn record(&mut self, result: Result<(), JoinError>) {
        if self.first_error.is_none() {
            self.first_error = result.err();
        }
    }
}

impl Transport {
    pub fn new(runtime: Handle, config: TransportConfig) -> Result<(Self, Inbound), ConfigError> {
        Self::with_control_frames(runtime, config, &[], 0)
    }

    /// Reserve a small independent budget for application-selected frame kinds.
    /// Frame delivery and writes remain FIFO. A control frame above the given
    /// size uses the ordinary budget.
    pub fn with_control_frames(
        runtime: Handle,
        config: TransportConfig,
        kinds: &'static [u8],
        max_body_bytes: usize,
    ) -> Result<(Self, Inbound), ConfigError> {
        config.validate()?;
        let control_frames = if kinds.is_empty() {
            0
        } else {
            config
                .max_connections
                .checked_mul(ControlBudget::FRAMES_PER_PEER)
                .ok_or(ConfigError("control_frames"))?
        };
        let control_bytes = max_body_bytes
            .checked_add(FRAME_HEADER_SIZE)
            .and_then(|bytes| control_frames.checked_mul(bytes))
            .filter(|&bytes| bytes <= Semaphore::MAX_PERMITS && max_body_bytes <= MAX_FRAME_BYTES)
            .ok_or(ConfigError("control_bytes"))?;
        let (events, receiver) = mpsc::unbounded_channel();
        let ingress = Ingress {
            events,
            budget: Budget::new(config.inbound_frames, config.inbound_bytes),
            control: Budget::new(control_frames, control_bytes),
        };
        let slots = Arc::new(Semaphore::new(config.max_connections));
        let state = Arc::new(Shared {
            outbound: Budget::new(config.outbound_frames, config.outbound_bytes),
            control: ControlBudget {
                kinds,
                max_body_bytes,
                outbound: Budget::new(control_frames, control_bytes),
            },
            config,
            connections: RwLock::new(HashMap::new()),
            stopping: watch::channel(false).0,
        });
        Ok((
            Self {
                runtime,
                state,
                ingress,
                slots,
                tasks: Mutex::new(SessionTasks::default()),
            },
            Inbound { receiver },
        ))
    }

    pub fn sender(&self) -> TransportSender {
        TransportSender {
            state: self.state.clone(),
        }
    }

    /// Hand over an already-handshaken stream registered on the mount's runtime.
    pub fn register(&self, stream: TcpStream) -> Result<Connection, RegisterError> {
        self.register_with(stream, |_| {})
    }

    /// Bind application state to the connection ID before publishing Registered
    /// and before starting socket I/O. The callback runs synchronously.
    pub fn register_with(
        &self,
        stream: TcpStream,
        bind: impl FnOnce(ConnectionId),
    ) -> Result<Connection, RegisterError> {
        if self.ingress.events.is_closed() {
            return Err(RegisterError::Closed);
        }
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| RegisterError::AtCapacity)?;
        let id = ConnectionId::allocate()?;
        let (send, outbound) = mpsc::unbounded_channel();
        let (stop, disconnected) = watch::channel(false);
        let (status, closed) = watch::channel(None);
        let peer = Peer {
            send,
            stop,
            budget: Budget::new(
                self.state.config.peer_outbound_frames,
                self.state.config.peer_outbound_bytes,
            ),
            control: self.state.control.peer(),
        };
        bind(id);
        self.state
            .connections
            .write()
            .expect("transport connections")
            .insert(id, peer);
        if self
            .ingress
            .events
            .send(QueuedInbound {
                event: InboundEvent::Registered { id },
                _connection_slot: None,
            })
            .is_err()
        {
            self.state
                .connections
                .write()
                .expect("transport connections")
                .remove(&id);
            return Err(RegisterError::Closed);
        }
        let session = Session {
            id,
            state: self.state.clone(),
            ingress: self.ingress.clone(),
            slot: Some(slot),
            status,
            reason: CloseReason::TaskAborted,
        };
        let stopping = self.state.stopping.subscribe();
        let mut tasks = self.tasks.lock().expect("transport tasks");
        while let Some(result) = tasks.tasks.try_join_next() {
            tasks.record(result);
        }
        tasks.tasks.spawn_on(
            session.run(stream, outbound, disconnected, stopping),
            &self.runtime,
        );
        Ok(Connection { id, closed })
    }

    /// Stop and join every session belonging to this mount.
    pub async fn shutdown(mut self) -> Result<(), JoinError> {
        self.state.stopping.send_replace(true);
        let tasks = self.tasks.get_mut().expect("transport tasks");
        while let Some(result) = tasks.tasks.join_next().await {
            tasks.record(result);
        }
        tasks.first_error.take().map_or(Ok(()), Err)
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        self.state.stopping.send_replace(true);
        // JoinSet aborts outstanding tasks when a mount is dropped without joining.
    }
}

/// Cloneable capability to enqueue messages or disconnect a connection.
#[derive(Clone)]
pub struct TransportSender {
    state: Arc<Shared>,
}

impl TransportSender {
    /// Enqueue an owned frame without waiting for capacity or a socket write.
    pub fn try_send(&self, id: ConnectionId, frame: Frame) -> Result<(), SendError> {
        self.try_send_body(id, frame.kind, frame.body)
    }

    /// Enqueue an immutable body without copying it. Pass a cheaply cloned
    /// owning byte buffer to share a broadcast payload across connections.
    pub fn try_send_body(
        &self,
        id: ConnectionId,
        kind: u8,
        body: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> Result<(), SendError> {
        let length = body.as_ref().len();
        if length > self.state.config.max_frame_bytes {
            return Err(SendError::TooLarge);
        }
        if *self.state.stopping.borrow() {
            return Err(SendError::Closed);
        }
        let (send, budget) = {
            let connections = match self.state.connections.try_read() {
                Ok(connections) => connections,
                Err(TryLockError::WouldBlock) => return Err(SendError::Full),
                Err(TryLockError::Poisoned(_)) => return Err(SendError::Closed),
            };
            let peer = connections.get(&id).ok_or(SendError::UnknownConnection)?;
            if *peer.stop.borrow() || *self.state.stopping.borrow() {
                return Err(SendError::Closed);
            }
            let budget = if self.state.control.contains(kind, length) {
                &peer.control
            } else {
                &peer.budget
            };
            (peer.send.clone(), budget.clone())
        };
        let bytes = (length + FRAME_HEADER_SIZE) as u32;
        let peer_credit = budget.try_acquire(bytes).ok_or(SendError::Full)?;
        let budget = if self.state.control.contains(kind, length) {
            &self.state.control.outbound
        } else {
            &self.state.outbound
        };
        let mount_credit = budget.try_acquire(bytes).ok_or(SendError::Full)?;
        send.send(QueuedOutbound {
            kind,
            length,
            body: Box::new(body),
            _mount_credit: mount_credit,
            _peer_credit: peer_credit,
        })
        .map_err(|_| SendError::Closed)
    }

    /// Request connection-local cancellation. The ordered Closed event follows.
    pub fn disconnect(&self, id: ConnectionId) -> bool {
        let connections = self
            .state
            .connections
            .read()
            .expect("transport connections");
        if let Some(peer) = connections.get(&id) {
            return peer.stop.send_if_modified(|stopping| {
                let changed = !*stopping;
                *stopping = true;
                changed
            });
        }
        false
    }
}

struct Session {
    id: ConnectionId,
    state: Arc<Shared>,
    ingress: Ingress,
    slot: Option<OwnedSemaphorePermit>,
    status: watch::Sender<Option<CloseReason>>,
    reason: CloseReason,
}

impl Session {
    async fn run(
        mut self,
        stream: TcpStream,
        outbound: mpsc::UnboundedReceiver<QueuedOutbound>,
        mut disconnected: watch::Receiver<bool>,
        mut stopping: watch::Receiver<bool>,
    ) {
        let (mut reader, mut writer) = stream.into_split();
        let config = &self.state.config;
        self.reason = tokio::select! {
            _ = stopping.wait_for(|value| *value) => CloseReason::Shutdown,
            _ = disconnected.wait_for(|value| *value) => CloseReason::Disconnected,
            _ = self.ingress.events.closed() => CloseReason::InboundClosed,
            reason = read_frames(&mut reader, &self.ingress, self.id, config, &self.state.control) => reason,
            reason = write_frames(&mut writer, outbound, config.write_timeout) => reason,
        };
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.state
            .connections
            .write()
            .expect("transport connections")
            .remove(&self.id);
        self.status.send_replace(Some(self.reason));
        // Each connection holds one slot until its final event is polled.
        // Thus close can always enqueue even when frame permits are exhausted.
        let _ = self.ingress.events.send(QueuedInbound {
            event: InboundEvent::Closed {
                id: self.id,
                reason: self.reason,
            },
            _connection_slot: self.slot.take(),
        });
    }
}

async fn read_frames(
    reader: &mut (impl AsyncRead + Unpin),
    ingress: &Ingress,
    id: ConnectionId,
    config: &TransportConfig,
    control: &ControlBudget,
) -> CloseReason {
    let peer = Budget::new(config.peer_inbound_frames, config.peer_inbound_bytes);
    let peer_control = control.peer();
    loop {
        let mut wire_header = [0; FRAME_HEADER_SIZE];
        match reader.read(&mut wire_header[..1]).await {
            Ok(0) => return CloseReason::RemoteEof,
            Ok(_) => {}
            Err(error) => return CloseReason::ReadError(error.kind()),
        }
        if let Err(reason) = read_fragment(reader, &mut wire_header[1..], config.read_timeout).await
        {
            return reason;
        }
        let header = Header::decode(wire_header);
        if header.length > config.max_frame_bytes {
            return CloseReason::InvalidFrameLength;
        }
        let (peer, mount) = if control.contains(header.kind, header.length) {
            (&peer_control, &ingress.control)
        } else {
            (&peer, &ingress.budget)
        };
        let bytes = (header.length + FRAME_HEADER_SIZE) as u32;
        let credit = InboundCredit {
            _peer: peer.acquire(bytes).await,
            _mount: mount.acquire(bytes).await,
        };
        let mut body = vec![0; header.length];
        if let Err(reason) = read_fragment(reader, &mut body, config.read_timeout).await {
            return reason;
        }
        if checksum(header.kind, &body).await != header.checksum {
            return CloseReason::InvalidChecksum;
        }
        let frame = Frame {
            kind: header.kind,
            body,
        };
        if ingress
            .events
            .send(QueuedInbound {
                event: InboundEvent::Message(InboundFrame { id, frame, credit }),
                _connection_slot: None,
            })
            .is_err()
        {
            return CloseReason::InboundClosed;
        }
    }
}

async fn read_fragment(
    reader: &mut (impl AsyncRead + Unpin),
    bytes: &mut [u8],
    deadline: Duration,
) -> Result<(), CloseReason> {
    if bytes.is_empty() {
        return Ok(());
    }
    match tokio::time::timeout(deadline, reader.read_exact(bytes)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(CloseReason::ReadError(error.kind())),
        Err(_) => Err(CloseReason::ReadTimeout),
    }
}

async fn write_frames(
    writer: &mut (impl AsyncWrite + Unpin),
    mut outbound: mpsc::UnboundedReceiver<QueuedOutbound>,
    deadline: Duration,
) -> CloseReason {
    while let Some(frame) = outbound.recv().await {
        let body: &[u8] = frame.body.as_ref().as_ref();
        if body.len() != frame.length {
            return CloseReason::InvalidOutboundBody;
        }
        let header = Header::encode(frame.kind, body.len(), checksum(frame.kind, body).await);
        let result = tokio::time::timeout(deadline, async {
            writer.write_all(&header).await?;
            writer.write_all(body).await
        })
        .await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return CloseReason::WriteError(error.kind()),
            Err(_) => return CloseReason::WriteTimeout,
        }
    }
    CloseReason::Disconnected
}

#[cfg(test)]
mod tests;
