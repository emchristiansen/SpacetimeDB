use clap::Command;

use spacetimedb::startup;
use spacetimedb::util::jobs::JobCores;
use tokio::runtime::Builder;

use spacetimedb_standalone::*;
use std::panic;
use std::process;

async fn async_main(db_cores: JobCores) -> anyhow::Result<()> {
    let matches = get_command().get_matches();
    let (cmd, subcommand_args) = matches.subcommand().unwrap();
    exec_subcommand(cmd, subcommand_args, db_cores).await?;
    Ok(())
}

fn get_command() -> Command {
    Command::new("spacetimedb")
        .args_conflicts_with_subcommands(true)
        .arg_required_else_help(true)
        .version(version::CLI_VERSION)
        .long_version(version::long_version())
        .subcommand_required(true)
        .subcommands(get_subcommands())
        .help_expected(true)
        .help_template(
            r#"
┌──────────────────────────────────────────────────────────┐
│ spacetimedb                                              │
│ Run a standalone SpacetimeDB instance                    │
│                                                          │
│ Please give us feedback at:                              │
│ https://github.com/clockworklabs/SpacetimeDB/issues      │
└──────────────────────────────────────────────────────────┘
Example usage:
┌──────────────────────────────────────────────────────────┐
│ machine# spacetimedb start                               │
└──────────────────────────────────────────────────────────┘
"#,
        )
}

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

// Defaults our jemalloc configuration to allow for profiling, but have it disabled initially.
// It can be enabled with an internal endpoint.
// When enabled, it will sample once per 2^19 bytes (512 KB) of memory allocated.

// This can be overridden by setting the `_RJEM_MALLOC_CONF` environment variable.
// We export this symbol so that the jemalloc library can find it.
// See https://github.com/polarsignals/rust-jemalloc-pprof?tab=readme-ov-file#usage
#[allow(non_upper_case_globals)]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static _rjem_malloc_conf: &[u8] = b"prof:true,prof_active:false,lg_prof_sample:19\0";

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn enable_background_purging() {
    // After Wasm compilation, idle worker arenas may never see the allocations that drive page decay.
    // Enable purging dynamically to avoid spawning workers during jemalloc initialization.
    if let Err(err) = tikv_jemalloc_ctl::background_thread::write(true) {
        // Tracing starts later, and neither this optimization nor an unavailable stderr should prevent startup.
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "warning: could not enable jemalloc background_thread: {err}"
        );
    }
}

fn main() -> anyhow::Result<()> {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    enable_background_purging();

    install_panic_hook();

    let cores = startup::pin_threads();

    // Create a multi-threaded run loop
    let mut builder = Builder::new_multi_thread();
    builder.enable_all();
    cores.tokio.configure(&mut builder);
    let rt = builder.build().unwrap();
    cores.rayon.configure(rt.handle());
    let database_cores = cores.databases.make_database_runners();

    // Keep a handle on the `database_cores` alive outside of `async_main`
    // and explicitly drop it to avoid dropping it from an `async` context -
    // Tokio gets angry when you drop a runtime within another runtime.
    let res = rt.block_on(async_main(database_cores.clone()));
    drop(database_cores);

    res
}

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
#[test]
fn idle_arenas_have_background_purging() {
    enable_background_purging();
    assert!(tikv_jemalloc_ctl::background_thread::read().unwrap());
}

fn install_panic_hook() {
    // take_hook() returns the default hook in case when a custom one is not set
    let orig_hook = panic::take_hook();
    panic::set_hook(Box::new(move |panic_info| {
        orig_hook(panic_info);
        if !spacetimedb::host::program_inspection::in_startup_sweep() {
            process::exit(1);
        }
    }));
}

#[cfg(test)]
mod tests {
    use spacetimedb::host::program_inspection;
    use spacetimedb_standalone::subcommands::start::serve_http;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[test]
    fn startup_sweep_panics() {
        const CASE: &str = "SPACETIMEDB_TEST_SWEEP_PANIC";
        let Ok(case) = std::env::var(CASE) else {
            // The real hook exits the process, so never install it in the parent test harness.
            for (case, expected) in [("async", 0), ("blocking", 0), ("unrelated", 1)] {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "tests::startup_sweep_panics", "--nocapture"])
                    .env(CASE, case)
                    .output()
                    .unwrap();
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert_eq!(output.status.code(), Some(expected), "{case}: {stderr}");
                assert!(stderr.contains(&format!("panic in {case}")), "{case}: {stderr}");
            }
            return;
        };

        super::install_panic_hook();
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
                let addr = (std::net::Ipv4Addr::LOCALHOST, listener.local_addr().unwrap().port());
                let app = axum::Router::new().route("/v1/ping", axum::routing::get(|| async {}));
                let (stop, shutdown) = tokio::sync::oneshot::channel();
                let (started, failed) = tokio::sync::oneshot::channel::<()>();
                let server = tokio::spawn(serve_http(
                    listener,
                    app,
                    async move {
                        let _ = shutdown.await;
                    },
                    async move {
                        let _signal = started;
                        if case == "blocking" {
                            let result = program_inspection::blocking(|| panic!("panic in blocking")).await;
                            assert!(result.unwrap_err().is_panic());
                        } else if case == "unrelated" {
                            let _ = tokio::spawn(async { panic!("panic in unrelated") }).await;
                        } else {
                            panic!("panic in async");
                        }
                    },
                ));
                assert!(failed.await.is_err());
                let mut client = TcpStream::connect(addr).await.unwrap();
                client
                    .write_all(b"GET /v1/ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                let mut response = String::new();
                client.read_to_string(&mut response).await.unwrap();
                assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
                stop.send(()).unwrap();
                server.await.unwrap().unwrap();
            });
    }
}
