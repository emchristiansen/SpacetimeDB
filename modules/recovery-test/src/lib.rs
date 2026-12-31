use spacetimedb::{ProcedureContext, ReducerContext, ScheduleAt, Table, Timestamp};
use std::cell::Cell;

#[spacetimedb::env]
pub struct Env {
    pub FAIL_RECOVERY: Option<String>,
}

#[spacetimedb::table(accessor = event)]
pub struct Event {
    #[primary_key]
    position: u64,
    label: String,
}

fn record(ctx: &ReducerContext, label: String) {
    ctx.db.event().insert(Event {
        position: ctx.db.event().count(),
        label,
    });
}

#[spacetimedb::procedure]
fn events(ctx: &mut ProcedureContext) -> String {
    ctx.with_tx(|tx| {
        let mut entries: Vec<_> = tx.db.event().iter().collect();
        entries.sort_by_key(|entry| entry.position);
        entries
            .into_iter()
            .map(|entry| entry.label)
            .collect::<Vec<_>>()
            .join(",")
    })
}

#[spacetimedb::reducer]
fn trap(_ctx: &ReducerContext) {
    panic!("replace the instance");
}

#[spacetimedb::reducer(reopened)]
fn recover(ctx: &ReducerContext, generation: u64) -> Result<(), String> {
    // Fail the first transaction with a user error so the instance survives the rollback.
    thread_local! {
        static ATTEMPT: Cell<Option<(u64, Timestamp)>> = const { Cell::new(None) };
    }
    record(ctx, format!("reopen-{generation}"));
    if ctx.env.FAIL_RECOVERY().is_some() {
        return Err("recovery remains broken until republished".into());
    }
    let sample = (generation, ctx.timestamp);
    if let Some(previous) = ATTEMPT.with(|attempt| attempt.replace(Some(sample))) {
        assert_eq!(previous, sample);
        Ok(())
    } else {
        Err("roll back the first attempt".into())
    }
}

#[spacetimedb::reducer(client_disconnected)]
fn disconnected(ctx: &ReducerContext) {
    record(ctx, "disconnect".into());
}

#[spacetimedb::table(accessor = pending, scheduled(run))]
pub struct Pending {
    #[primary_key]
    #[auto_inc]
    scheduled_id: u64,
    scheduled_at: ScheduleAt,
}

#[spacetimedb::reducer]
fn run(ctx: &ReducerContext, _pending: Pending) {
    record(ctx, "scheduled".into());
}
