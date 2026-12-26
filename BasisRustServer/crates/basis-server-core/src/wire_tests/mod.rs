//! Server scenarios that need private state, handler injection or explicit
//! scheduling. Public UDP contracts live in tests/wire.
mod admission;
mod departures;
mod lifecycle;
mod realtime;
mod rest_api;
