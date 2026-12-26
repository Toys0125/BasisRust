//! Optional counters shared by server workers and the transport callback.
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};

#[derive(Debug, Clone)]
pub struct Statistics(Arc<Counters>);

macro_rules! statistics {
    ($( $(#[$attr:meta])* $name:ident => $record:ident, )+) => {
        #[derive(Debug, Clone, Copy, Default)]
        pub struct StatisticsSnapshot {
            $( $(#[$attr])* pub $name: u64, )+
        }

        #[derive(Debug, Default)]
        struct Counters {
            enabled: AtomicBool,
            $( $name: AtomicU64, )+
        }

        impl Statistics {
            pub(super) fn new(enabled: bool) -> Self {
                Self(Arc::new(Counters {
                    enabled: AtomicBool::new(enabled),
                    ..Counters::default()
                }))
            }

            #[inline]
            pub fn enabled(&self) -> bool {
                self.0.enabled.load(Ordering::Relaxed)
            }

            pub(super) fn set_enabled(&self, enabled: bool) {
                if enabled && !self.enabled() {
                    $( self.0.$name.store(0, Ordering::Relaxed); )+
                }
                self.0.enabled.store(enabled, Ordering::Relaxed);
            }

            $(
                #[inline]
                pub(super) fn $record(&self, count: u64) {
                    if self.enabled() {
                        self.0.$name.fetch_add(count, Ordering::Relaxed);
                    }
                }
            )+

            pub fn snapshot(&self) -> StatisticsSnapshot {
                if !self.enabled() {
                    return StatisticsSnapshot::default();
                }
                StatisticsSnapshot {
                    $( $name: self.0.$name.load(Ordering::Relaxed), )+
                }
            }
        }
    };
}

statistics! {
    inbound_packets => record_inbound_packets,
    outbound_packets => record_outbound_packets,
    protocol_errors => record_protocol_errors,
    /// Avatar input packets intercepted by the realtime handler.
    avatar_received => record_avatar_received,
    /// Voice rejected at admission for authentication, empty, or oversize payload.
    voice_rejected => record_voice_rejected,
    /// Received avatar packets superseded by per-peer coalescing.
    avatar_coalesced => record_avatar_coalesced,
    /// Avatar packets discarded for authentication, session, registration, or protocol reasons.
    avatar_rejected => record_avatar_rejected,
    /// Avatar packets accepted by avatar input processing.
    avatar_processed => record_avatar_processed,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extended_statistics_do_not_count_until_enabled() {
        let statistics = Statistics::new(false);
        statistics.record_inbound_packets(1);
        statistics.record_outbound_packets(1);
        statistics.record_protocol_errors(1);
        statistics.record_avatar_received(1);
        statistics.record_avatar_coalesced(1);
        statistics.record_avatar_rejected(1);
        statistics.record_avatar_processed(1);
        assert_eq!(statistics.snapshot().inbound_packets, 0);
        assert_eq!(statistics.snapshot().outbound_packets, 0);
        assert_eq!(statistics.snapshot().protocol_errors, 0);
        assert_eq!(statistics.snapshot().avatar_received, 0);

        let callback = statistics.clone();
        statistics.set_enabled(true);
        callback.record_voice_rejected(3);
        assert_eq!(statistics.snapshot().voice_rejected, 3);
        statistics.record_inbound_packets(2);
        statistics.record_outbound_packets(3);
        statistics.record_protocol_errors(4);
        statistics.record_avatar_received(5);
        statistics.record_avatar_coalesced(2);
        statistics.record_avatar_rejected(1);
        statistics.record_avatar_processed(2);
        let snapshot = statistics.snapshot();
        assert_eq!(snapshot.inbound_packets, 2);
        assert_eq!(snapshot.outbound_packets, 3);
        assert_eq!(snapshot.protocol_errors, 4);
        assert_eq!(snapshot.avatar_received, 5);
        assert_eq!(snapshot.avatar_coalesced, 2);
        assert_eq!(snapshot.avatar_rejected, 1);
        assert_eq!(snapshot.avatar_processed, 2);

        statistics.set_enabled(false);
        statistics.record_inbound_packets(10);
        statistics.set_enabled(true);
        let reset = statistics.snapshot();
        assert_eq!(reset.inbound_packets, 0);
        assert_eq!(callback.snapshot().voice_rejected, 0);
        assert_eq!(reset.avatar_received, 0);
        assert_eq!(reset.avatar_coalesced, 0);
        assert_eq!(reset.avatar_rejected, 0);
        assert_eq!(reset.avatar_processed, 0);
    }
}
