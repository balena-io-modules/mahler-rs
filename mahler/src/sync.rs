//! Channel with acknowledged message delivery

use std::fmt;
use tokio::sync::{mpsc, oneshot};

/// A message that requires reception acknowledgement
pub struct WithAck<T> {
    pub data: T,
    ack: Option<oneshot::Sender<()>>,
}

impl<T> WithAck<T> {
    /// Acknowledge the message, releasing the sender.
    ///
    /// Equivalent to dropping the message; use it to release the sender
    /// before the end of the current scope.
    pub fn ack(self) {
        // the acknowledgement is sent on drop
    }
}

impl<T> Drop for WithAck<T> {
    fn drop(&mut self) {
        if let Some(ack) = self.ack.take() {
            // Ack if the message is dropped to avoid
            // blocking the sender
            let _ = ack.send(());
        }
    }
}

/// An acknowledged sender
pub struct Sender<T> {
    inner: mpsc::Sender<WithAck<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Sender<T> {
    /// Sends a message and waits for acknowledgment
    pub async fn send(&self, data: T) -> Result<(), SendError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.inner
            .send(WithAck {
                data,
                ack: Some(ack_tx),
            })
            .await
            .map_err(|_| SendError)?;
        ack_rx.await.map_err(|_| SendError)?;
        Ok(())
    }
}

/// Possible errors when sending
#[derive(Debug)]
pub struct SendError;

impl fmt::Display for SendError {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "send error")
    }
}

impl std::error::Error for SendError {}

/// A receiver of acknowledged messages
pub type Receiver<T> = mpsc::Receiver<WithAck<T>>;

/// Create a new acknowledged channel with the specified capacity
///
/// A sender in an acknowledged channel will wait for the sent message
/// to be acknowledged before releasing the sender
pub fn channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let (tx, rx) = mpsc::channel(capacity);
    (Sender { inner: tx }, rx)
}
