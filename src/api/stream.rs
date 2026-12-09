//! Bounded Server-Sent Events (SSE) stream using `futures-core::Stream` directly
//! (avoiding `futures` or `tokio-stream` crate bloat) with RAII subscriber cap guard.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::response::sse::{Event, KeepAlive, KeepAliveStream, Sse};
use futures_core::Stream;
use tokio::sync::broadcast;

use crate::api::metrics::MetricsRegistry;
use crate::poller::MarketStreamEvent;

/// Zero-bloat SSE stream backed by a broadcast receiver with RAII active-client decrement.
#[derive(Debug)]
pub struct MarketSseStream {
    rx: broadcast::Receiver<MarketStreamEvent>,
    metrics: Arc<MetricsRegistry>,
    pending_initial: Option<MarketStreamEvent>,
}

impl Drop for MarketSseStream {
    fn drop(&mut self) {
        self.metrics
            .sse_active_clients
            .fetch_sub(1, Ordering::Relaxed);
    }
}

impl Stream for MarketSseStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        if let Some(init) = this.pending_initial.take() {
            let payload = serde_json::to_string(&init).unwrap_or_else(|_| "{}".to_owned());
            return Poll::Ready(Some(Ok(Event::default()
                .id(init.version.to_string())
                .event("snapshot")
                .data(payload))));
        }

        match this.rx.try_recv() {
            Ok(ev) => {
                let payload = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_owned());
                Poll::Ready(Some(Ok(Event::default()
                    .id(ev.version.to_string())
                    .event(ev.event)
                    .data(payload))))
            }
            Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                Poll::Ready(Some(Ok(Event::default()
                    .event("lagged")
                    .data(format!(r#"{{"skipped":{skipped}}}"#)))))
            }
            Err(broadcast::error::TryRecvError::Closed) => Poll::Ready(None),
            Err(broadcast::error::TryRecvError::Empty) => {
                let waker = cx.waker().clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    waker.wake();
                });
                Poll::Pending
            }
        }
    }
}

/// Build an Axum [`Sse`] stream if active subscribers are below `max_clients`.
pub fn subscribe_sse(
    event_tx: &broadcast::Sender<MarketStreamEvent>,
    metrics: Arc<MetricsRegistry>,
    max_clients: usize,
    initial: Option<MarketStreamEvent>,
) -> Option<Sse<KeepAliveStream<MarketSseStream>>> {
    let prev = metrics.sse_active_clients.fetch_add(1, Ordering::AcqRel);
    if (prev as usize) >= max_clients {
        metrics.sse_active_clients.fetch_sub(1, Ordering::Release);
        return None;
    }

    let stream = MarketSseStream {
        rx: event_tx.subscribe(),
        metrics,
        pending_initial: initial,
    };

    Some(
        Sse::new(stream).keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keep-alive"),
        ),
    )
}
