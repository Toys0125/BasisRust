//! Shared avatar reduction policy and optional asynchronous GPU distance worker.

#[cfg(feature = "gpu")]
mod backend;
#[cfg(not(feature = "gpu"))]
mod disabled;
#[cfg(feature = "gpu")]
mod enabled;
mod policy;
mod types;

#[cfg(not(feature = "gpu"))]
pub(crate) use disabled::{DistanceOffload, DistanceRow};
#[cfg(all(test, feature = "gpu"))]
pub(crate) use enabled::DistanceBucket;
#[cfg(feature = "gpu")]
pub(crate) use enabled::{DistanceOffload, DistanceRow};
pub(crate) use policy::{distance_sq_position, ReductionDecision, ReductionPolicy};
pub use types::GpuDistanceStats;
pub(crate) use types::{DistancePeer, OffloadSettings};
