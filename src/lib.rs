//! A scoped transport for established TCP connections on an injected Tokio runtime.

#![forbid(unsafe_code)]

mod budget;
mod frame;
mod transport;

pub use frame::{read_frame, write_frame, Frame, FRAME_HEADER_SIZE, MAX_FRAME_BYTES};
pub use transport::{
    CloseReason, ConfigError, Connection, ConnectionId, Inbound, InboundCredit, InboundEvent,
    InboundFrame, RegisterError, SendError, Transport, TransportConfig, TransportSender,
};
