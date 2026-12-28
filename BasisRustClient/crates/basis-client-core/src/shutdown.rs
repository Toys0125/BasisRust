//! One cancellation signal per run. Tokio tasks can park without polling and
//! the Linux epoll threads and synchronous parsers retain a cheap atomic read.
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::{sync::watch, time};

#[derive(Debug, Clone)]
pub(crate) struct Shutdown {
    requested: Arc<AtomicBool>,
    signal: watch::Sender<bool>,
}

impl Shutdown {
    pub(crate) fn new() -> Self {
        Self {
            requested: Arc::new(AtomicBool::new(false)),
            signal: watch::Sender::new(false),
        }
    }

    pub(crate) fn request(&self) {
        if !self.requested.swap(true, Ordering::SeqCst) {
            // Retain the value even when no task has subscribed yet.
            self.signal.send_replace(true);
        }
    }

    #[inline]
    pub(crate) fn is_requested(&self) -> bool {
        self.requested.load(Ordering::Acquire)
    }

    pub(crate) fn flag(&self) -> &Arc<AtomicBool> {
        &self.requested
    }

    pub(crate) async fn cancelled(&self) {
        let mut receiver = self.signal.subscribe();
        let _ = receiver.wait_for(|requested| *requested).await;
    }

    pub(crate) async fn sleep_or_shutdown(&self, duration: Duration) {
        tokio::select! {
            _ = self.cancelled() => {}
            _ = time::sleep(duration) => {}
        }
    }

    /// Only the external marker needs polling. Cancellation wakes immediately.
    pub(crate) async fn wait_for_marker(&self, path: &Path, period: Duration) -> bool {
        let cancelled = self.cancelled();
        tokio::pin!(cancelled);
        while !self.is_requested() {
            if path.exists() {
                return true;
            }
            tokio::select! {
                _ = &mut cancelled => break,
                _ = time::sleep(period) => {}
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shutdown_wakes_concurrent_and_late_waiters_without_a_timer_tick() {
        let shutdown = Shutdown::new();
        let flag = shutdown.flag().clone();
        let missing = tempfile::tempdir().unwrap().path().join("start");
        let marker = shutdown.wait_for_marker(&missing, Duration::from_secs(3600));
        let delay = shutdown.sleep_or_shutdown(Duration::from_secs(3600));
        tokio::pin!(marker, delay);
        // Poll each future before shutdown to exercise already parked tasks too.
        tokio::select! {
            biased;
            _ = &mut marker => panic!("missing marker became ready"),
            _ = &mut delay => panic!("hour-long delay expired"),
            _ = std::future::ready(()) => {}
        }
        shutdown.clone().request();
        shutdown.request();
        assert!(flag.load(Ordering::Acquire));
        tokio::select! {
            biased;
            _ = async {
                assert!(!marker.await);
                delay.await;
                shutdown.cancelled().await;
            } => {}
            _ = std::future::ready(()) => panic!("missed shutdown"),
        }
    }

    #[tokio::test]
    async fn shutdown_is_latched_even_before_first_subscription() {
        let shutdown = Shutdown::new();
        shutdown.request();
        time::timeout(Duration::from_secs(1), shutdown.cancelled())
            .await
            .unwrap();
    }
}
