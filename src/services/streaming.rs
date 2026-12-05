//! Relays an upstream Server-Sent Events response to the client as chunks arrive.
//!
//! ```text
//! upstream ──chunk()──► pump task ──channel──► ChunkStream ──► Axum body ──► client
//! ```
//!
//! When the client disconnects, Axum drops the body, which drops the channel
//! receiver. The pump task sees the channel close, releases the admission permit,
//! and drops the upstream response, cancelling upstream work immediately.

use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use axum::body::{Body, Bytes};
use futures_core::Stream;
use tokio::sync::mpsc;

use super::admission::ActivePermit;

/// Chunks buffered between the upstream and the client before back-pressure applies.
const CHANNEL_CAPACITY: usize = 16;

type Chunk = Result<Bytes, io::Error>;

/// Turns an upstream response into a body that forwards each chunk as soon as it arrives,
/// keeping `permit` alive until both the upstream pump and downstream body stream finish.
pub(crate) fn relay(
    upstream: reqwest::Response,
    chunk_timeout: Duration,
    permit: ActivePermit,
) -> Body {
    let shared_permit = Arc::new(permit);
    let (sender, receiver) = mpsc::channel(CHANNEL_CAPACITY);
    tokio::spawn(pump_chunks(
        upstream,
        sender,
        chunk_timeout,
        Arc::clone(&shared_permit),
    ));
    Body::from_stream(ChunkStream {
        receiver,
        _permit: shared_permit,
    })
}

/// Moves chunks from the upstream into the channel until the stream ends, fails,
/// or the client goes away.
async fn pump_chunks(
    mut upstream: reqwest::Response,
    sender: mpsc::Sender<Chunk>,
    chunk_timeout: Duration,
    permit: Arc<ActivePermit>,
) {
    loop {
        let next = tokio::select! {
            () = sender.closed() => break, // client disconnected
            next = tokio::time::timeout(chunk_timeout, upstream.chunk()) => next,
        };

        let chunk = match next {
            Ok(Ok(Some(bytes))) => Ok(bytes),
            Ok(Ok(None)) => break, // upstream finished normally
            Ok(Err(err)) => Err(io::Error::other(err)),
            Err(_elapsed) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "upstream stream chunk timed out",
            )),
        };

        let is_last = chunk.is_err();
        if sender.send(chunk).await.is_err() || is_last {
            break;
        }
    }

    // Release our strong reference to the permit before dropping `upstream`, so
    // once the client's `ChunkStream` is already gone (disconnect), the slot is
    // free before the upstream socket observes EOF.
    drop(permit);
    drop(upstream);
}

/// Adapts the channel receiver into the `Stream` that `Body::from_stream` expects.
struct ChunkStream {
    receiver: mpsc::Receiver<Chunk>,
    _permit: Arc<ActivePermit>,
}

impl Stream for ChunkStream {
    type Item = Chunk;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(cx)
    }
}
