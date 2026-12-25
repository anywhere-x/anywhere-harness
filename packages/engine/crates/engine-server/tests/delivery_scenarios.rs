//! Cross-agent delivery scenarios through a real Engine process (W14).
//! Scenario tests live in `delivery_scenarios/`; this is the crate root.

#[path = "engine_fixture_support/dispatch_responses.rs"]
mod dispatch_responses;

#[path = "support/delivery_engine.rs"]
mod delivery_engine;

/// The shared model peer reads its wait budget from the crate root.
use delivery_engine::BUDGET;

#[path = "delivery_scenarios/immediate_resume.rs"]
mod immediate_resume;

#[path = "delivery_scenarios/delivery_backoff.rs"]
mod delivery_backoff;
#[path = "delivery_scenarios/delivery_crash_points.rs"]
mod delivery_crash_points;
#[path = "delivery_scenarios/delivery_pump_stop_recovery.rs"]
mod delivery_pump_stop_recovery;
