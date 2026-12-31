//! Panic isolation for the optional standalone startup sweep.
//! The marker follows each poll and only the blocking operations owned by that sweep.
tokio::task_local! {
    static STARTUP_SWEEP: ();
}

pub fn in_startup_sweep() -> bool {
    STARTUP_SWEEP.try_with(|_| ()).is_ok()
}

pub async fn run_startup_sweep(sweep: impl Future<Output = ()> + Send + 'static) {
    if let Err(error) = tokio::spawn(STARTUP_SWEEP.scope((), sweep)).await {
        log::warn!("startup program collection failed: {error}");
    }
}

pub async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    let startup = in_startup_sweep();
    tokio::task::spawn_blocking(move || {
        if startup {
            STARTUP_SWEEP.sync_scope((), work)
        } else {
            work()
        }
    })
    .await
}
