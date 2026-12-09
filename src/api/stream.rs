//! Bounded, zero-spawn Server-Sent Events (SSE) stream using a single pinned future
//! over `broadcast::Receiver::recv()` + `shutdown_rx` (eliminating timer-chain task-spawn
//! amplification `CR-C1` and graceful shutdown deadlocks `CR-H2`).

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::response::sse::{Event, KeepAlive, KeepAliveStream, Sse};
use futures_core::Stream;
use tokio::sync::{broadcast, watch};

use crate::api::metrics::MetricsRegistry;
use crate::poller::MarketStreamEvent;

type NextEventFuture = Pin<
    Box<
        dyn Future<
                Output = (
                    Option<Result<MarketStreamEvent, broadcast::error::RecvError>>,
                    broadcast::Receiver<MarketStreamEvent>,
                    watch::Receiver<bool>,
                ),
            > + Send,
    >,
>;

fn make_next_future(
    mut rx: broadcast::Receiver<MarketStreamEvent>,
    mut shutdown: watch::Receiver<bool>,
) -> NextEventFuture {
    Box::pin(async move {
        if *shutdown.borrow() {
            return (None, rx, shutdown);
        }
        let outcome = tokio::select! {
            biased;
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    None
                } else {
                    Some(rx.recv().await)
                }
            }
            msg = rx.recv() => Some(msg),
        };
        (outcome, rx, shutdown)
    })
}

/// Zero-spawn SSE stream with RAII active-client decrement and graceful shutdown termination.
pub struct MarketSseStream {
    pending_initial: Option<MarketStreamEvent>,
    inflight: Option<NextEventFuture>,
    metrics: Arc<MetricsRegistry>,
}

impl fmt::Debug for MarketSseStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MarketSseStream")
            .field("has_initial", &self.pending_initial.is_some())
            .field("active", &self.inflight.is_some())
            .finish_non_exhaustive()
    }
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

        let Some(fut) = this.inflight.as_mut() else {
            return Poll::Ready(None);
        };

        match fut.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready((
                None | Some(Err(broadcast::error::RecvError::Closed)),
                _rx,
                _shutdown,
            )) => {
                this.inflight = None;
                Poll::Ready(None)
            }
            Poll::Ready((Some(Ok(ev)), rx, shutdown)) => {
                this.inflight = Some(make_next_future(rx, shutdown));
                let payload = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_owned());
                Poll::Ready(Some(Ok(Event::default()
                    .id(ev.version.to_string())
                    .event(ev.event)
                    .data(payload))))
            }
            Poll::Ready((
                Some(Err(broadcast::error::RecvError::Lagged(skipped))),
                rx,
                shutdown,
            )) => {
                this.inflight = Some(make_next_future(rx, shutdown));
                Poll::Ready(Some(Ok(Event::default()
                    .event("lagged")
                    .data(format!(r#"{{"skipped":{skipped}}}"#)))))
            }
        }
    }
}

/// Build an Axum [`Sse`] stream if active subscribers are below `max_clients`.
pub fn subscribe_sse(
    event_tx: &broadcast::Sender<MarketStreamEvent>,
    shutdown_rx: watch::Receiver<bool>,
    metrics: Arc<MetricsRegistry>,
    max_clients: usize,
    initial: Option<MarketStreamEvent>,
) -> Option<Sse<KeepAliveStream<MarketSseStream>>> {
    if *shutdown_rx.borrow() {
        return None;
    }

    let prev = metrics.sse_active_clients.fetch_add(1, Ordering::AcqRel);
    if (prev as usize) >= max_clients {
        metrics.sse_active_clients.fetch_sub(1, Ordering::Release);
        return None;
    }

    let rx = event_tx.subscribe();
    let stream = MarketSseStream {
        pending_initial: initial,
        inflight: Some(make_next_future(rx, shutdown_rx)),
        metrics,
    };

    Some(
        Sse::new(stream).keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keep-alive"),
        ),
    )
}
