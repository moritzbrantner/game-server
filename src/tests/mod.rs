//! Tests that cross module boundaries but need crate internals, and helpers they share with
//! the modules' own tests. Tests of the public API alone live in the top-level `tests/`.

pub(crate) mod checkpoint_tests;
mod command_lane_acceptance;
mod host_input_tests;
mod persistence_tests;
pub(crate) mod test_support;
mod welcome_handshake_acceptance;
