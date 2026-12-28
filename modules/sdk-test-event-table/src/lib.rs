use spacetimedb::{ReducerContext, Table};

#[spacetimedb::table(accessor = test_event, public, event)]
pub struct TestEvent {
    pub name: String,
    pub value: u64,
}

#[spacetimedb::reducer]
pub fn emit_test_event(ctx: &ReducerContext, name: String, value: u64) {
    ctx.db.test_event().insert(TestEvent { name, value });
}

#[spacetimedb::reducer]
pub fn emit_multiple_test_events(ctx: &ReducerContext) {
    ctx.db.test_event().insert(TestEvent {
        name: "a".to_string(),
        value: 1,
    });
    ctx.db.test_event().insert(TestEvent {
        name: "b".to_string(),
        value: 2,
    });
    ctx.db.test_event().insert(TestEvent {
        name: "c".to_string(),
        value: 3,
    });
}

/// A no-op reducer that lets us observe a subsequent transaction.
#[spacetimedb::reducer]
pub fn noop(_ctx: &ReducerContext) {}

/// Each iteration costs at least one Wasm instruction.
/// This exceeds the standalone host's 120 billion fuel budget even after optimization.
#[spacetimedb::reducer]
pub fn exhaust_energy(_ctx: &ReducerContext, nonce: u32) {
    for i in 0..=120_000_000_000_u64 {
        std::hint::black_box(i ^ u64::from(nonce));
    }
}
