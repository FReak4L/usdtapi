//! Bounded, zero-spawn Server-Sent Events (SSE) stream using a single pinned future
//! over `broadcast::Receiver::recv()` + `shutdown_rx`, upgraded with:
//! - Bounded `Last-Event-ID` replay queue (`<= 64` missed events)
//! - Event type filtering (`?events=snapshot,market_update`)
//! - Logarithmic price delta threshold (`?min_delta_bps=...`) suppressing noisy flat ticks

use std::collections::VecDeque;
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

/// Client-configurable SSE stream filter (`?events=...&min_delta_bps=...`).
#[derive(Debug, Clone, Default)]
pub struct SseFilter {
    /// Optional allowlist of event names (`snapshot`, `market_update`, ...).
    pub allowed_events: Option<Vec<String>>,
    /// Minimum absolute log price change (bps) from the last emitted median before forwarding.
    pub min_delta_bps: f64,
}

impl SseFilter {
    fn allows(&self, ev: &MarketStreamEvent, last_emitted_median: Option<i64>) -> bool {
        if let Some(ref allowed) = self.allowed_events
            && !allowed.iter().any(|name| name == &ev.event)
        {
            return false;
        }
        if self.min_delta_bps > 0.0
            && ev.event != "snapshot"
            && let (Some(prev), Some(curr)) = (last_emitted_median, ev.median_toman)
            && prev > 0
            && curr > 0
        {
            let bps = (((curr as f64) / (prev as f64)).ln() * 10_000.0).abs();
            if bps < self.min_delta_bps {
                return false;
            }
        }
        true
    }
}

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

/// Zero-spawn SSE stream with RAII active-client decrement, replay queue, and delta filtering.
pub struct MarketSseStream {
    pending_queue: VecDeque<MarketStreamEvent>,
    inflight: Option<NextEventFuture>,
    filter: SseFilter,
    last_emitted_median: Option<i64>,
    metrics: Arc<MetricsRegistry>,
}

impl fmt::Debug for MarketSseStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MarketSseStream")
            .field("pending_len", &self.pending_queue.len())
            .field("active", &self.inflight.is_some())
            .field("min_delta_bps", &self.filter.min_delta_bps)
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

        while let Some(queued) = this.pending_queue.pop_front() {
            if !this.filter.allows(&queued, this.last_emitted_median) {
                continue;
            }
            if let Some(m) = queued.median_toman {
                this.last_emitted_median = Some(m);
            }
            let payload = serde_json::to_string(&queued).unwrap_or_else(|_| "{}".to_owned());
            return Poll::Ready(Some(Ok(Event::default()
                .id(queued.version.to_string())
                .event(queued.event)
                .data(payload))));
        }

        loop {
            let Some(fut) = this.inflight.as_mut() else {
                return Poll::Ready(None);
            };

            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready((
                    None | Some(Err(broadcast::error::RecvError::Closed)),
                    _rx,
                    _shutdown,
                )) => {
                    this.inflight = None;
                    return Poll::Ready(None);
                }
                Poll::Ready((Some(Ok(ev)), rx, shutdown)) => {
                    this.inflight = Some(make_next_future(rx, shutdown));
                    if !this.filter.allows(&ev, this.last_emitted_median) {
                        continue;
                    }
                    if let Some(m) = ev.median_toman {
                        this.last_emitted_median = Some(m);
                    }
                    let payload = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_owned());
                    return Poll::Ready(Some(Ok(Event::default()
                        .id(ev.version.to_string())
                        .event(ev.event)
                        .data(payload))));
                }
                Poll::Ready((
                    Some(Err(broadcast::error::RecvError::Lagged(skipped))),
                    rx,
                    shutdown,
                )) => {
                    this.inflight = Some(make_next_future(rx, shutdown));
                    return Poll::Ready(Some(Ok(Event::default()
                        .event("lagged")
                        .data(format!(r#"{{"skipped":{skipped}}}"#)))));
                }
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
    initial_events: Vec<MarketStreamEvent>,
    filter: SseFilter,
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
        pending_queue: VecDeque::from(initial_events),
        inflight: Some(make_next_future(rx, shutdown_rx)),
        filter,
        last_emitted_median: None,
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
