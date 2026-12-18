//! State synchronization and runtime control

mod channel;
mod interrupt;
mod rwlock;

pub use interrupt::Interrupt;

pub(crate) use channel::{channel, Sender, WithAck};
pub(crate) use rwlock::{rw_lock, Reader, Writer};
