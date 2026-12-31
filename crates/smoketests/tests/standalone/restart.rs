//! Tests for server restart behavior.
//! Translated from smoketests/tests/zz_docker.py

use spacetimedb_smoketests::{require_local_server, Smoketest};

/// Test data persistence across server restart.
///
/// This tests to see if SpacetimeDB can be queried after a restart.
#[test]
fn test_restart_module() {
    require_local_server!();
    let mut test = Smoketest::builder().precompiled_module("restart-person").build();

    test.call("add", &["Robert"]).unwrap();

    // Wait for data to be durable before restarting.
    // The --confirmed flag ensures we only see durable data.
    let output = test
        .sql_confirmed("SELECT * FROM person WHERE name = 'Robert'")
        .unwrap();
    assert!(
        output.contains("Robert"),
        "Data not confirmed before restart: {}",
        output
    );

    test.restart_server();

    test.call("add", &["Julie"]).unwrap();
    test.call("add", &["Samantha"]).unwrap();
    test.call("say_hello", &[]).unwrap();

    let logs = test.logs(100).unwrap();
    assert!(
        logs.iter().any(|l| l.contains("Hello, Robert!")),
        "Missing 'Hello, Robert!' in logs"
    );
    assert!(
        logs.iter().any(|l| l.contains("Hello, Julie!")),
        "Missing 'Hello, Julie!' in logs"
    );
    assert!(
        logs.iter().any(|l| l.contains("Hello, Samantha!")),
        "Missing 'Hello, Samantha!' in logs"
    );
    assert!(
        logs.iter().any(|l| l.contains("Hello, World!")),
        "Missing 'Hello, World!' in logs"
    );
}

/// Test SQL queries work after restart.
#[test]
fn test_restart_sql() {
    require_local_server!();
    let mut test = Smoketest::builder().precompiled_module("restart-person").build();

    test.call("add", &["Robert"]).unwrap();
    test.call("add", &["Julie"]).unwrap();
    test.call("add", &["Samantha"]).unwrap();

    // Wait for all data to be durable before restarting.
    // Query the last inserted row to ensure all data is confirmed.
    let output = test
        .sql_confirmed("SELECT * FROM person WHERE name = 'Samantha'")
        .unwrap();
    assert!(
        output.contains("Samantha"),
        "Data not confirmed before restart: {}",
        output
    );

    test.restart_server();

    let output = test.sql("SELECT name FROM person WHERE id = 3").unwrap();
    assert!(
        output.contains("Samantha"),
        "Expected 'Samantha' in SQL output: {}",
        output
    );
}

/// Test clients are auto-disconnected on restart.
#[test]
fn test_restart_auto_disconnect() {
    require_local_server!();
    let mut test = Smoketest::builder()
        .precompiled_module("restart-connected-client")
        .build();

    // Start two subscribers in the background
    let sub1 = test
        .subscribe(&["SELECT * FROM connected_client"])
        .expect_rows(2)
        .background()
        .unwrap();
    let sub2 = test
        .subscribe(&["SELECT * FROM connected_client"])
        .expect_rows(2)
        .background()
        .unwrap();

    // Call print_num_connected and check we have 3 clients (2 subscribers + the call)
    test.call("print_num_connected", &[]).unwrap();
    let logs = test.logs(10).unwrap();
    assert!(
        logs.iter().any(|l| l.contains("CONNECTED CLIENTS: 3")),
        "Expected 3 connected clients before restart, logs: {:?}",
        logs
    );

    // Restart the server - this should disconnect all clients
    test.restart_server();

    // The subscriptions should fail/complete since the server restarted
    // We don't wait for them, just drop the handles
    drop(sub1);
    drop(sub2);

    // After restart, only the current call should be connected
    test.call("print_num_connected", &[]).unwrap();
    let logs = test.logs(10).unwrap();
    assert!(
        logs.iter().any(|l| l.contains("CONNECTED CLIENTS: 1")),
        "Expected 1 connected client after restart, logs: {:?}",
        logs
    );
}

const JOIN_QUERY: &str = "select t1.* from t1 join t2 on t1.id = t2.id where t2.id = 1001";

/// Test autoinc sequences work correctly after restart.
///
/// This is the `AddRemoveIndex` test from add_remove_index.py,
/// but restarts the server between each publish.
///
/// This detects a bug we once had where the system autoinc sequences
/// were borked after restart, leading newly-created database objects
/// to re-use IDs.
#[test]
fn test_add_remove_index_after_restart() {
    require_local_server!();
    let mut test = Smoketest::builder()
        .precompiled_module("add-remove-index")
        .autopublish(false)
        .build();

    let name = format!("restart-add-remove-index-{}", std::process::id());

    // Publish and attempt subscribing to a join query.
    // There are no indices, resulting in an unsupported unindexed join.
    test.publish().name(&name).run().unwrap();
    let result = test.subscribe(&[JOIN_QUERY]).expect_rows(0).run();
    assert!(result.is_err(), "Expected subscription to fail without indices");

    // Restart before adding indices
    test.restart_server();

    // Publish the indexed version.
    // Now we have indices, so the query should be accepted.
    test.use_precompiled_module("add-remove-index-indexed");
    test.publish().name(&name).run().unwrap();

    // Subscription should work now
    let result = test.subscribe(&[JOIN_QUERY]).expect_rows(0).run();
    assert!(
        result.is_ok(),
        "Expected subscription to succeed with indices, got: {:?}",
        result.err()
    );

    // Verify call works too
    let sub = test.subscribe(&[JOIN_QUERY]).expect_rows(1).background().unwrap();
    test.call_anon("add", &[]).unwrap();
    let results = sub.collect().unwrap();
    assert_eq!(results.len(), 1, "Expected 1 update from subscription");

    // Restart before removing indices
    test.restart_server();

    // Publish the unindexed version again, removing the index.
    // The initial subscription should be rejected again.
    test.use_precompiled_module("add-remove-index");
    test.publish().name(&name).run().unwrap();
    let result = test.subscribe(&[JOIN_QUERY]).expect_rows(0).run();
    assert!(result.is_err(), "Expected subscription to fail after removing indices");
}

#[test]
fn cold_publish_repairs_a_failing_reopened_reducer() {
    require_local_server!();
    const BROKEN: &str = r#"
use spacetimedb::{ReducerContext, Table};

#[spacetimedb::table(accessor = history, public)]
pub struct History {
    #[primary_key]
    generation: u64,
    event: String,
}

#[spacetimedb::reducer(init)]
fn init(ctx: &ReducerContext) {
    ctx.db.history().insert(History { generation: 0, event: "original".into() });
}

#[spacetimedb::reducer(reopened)]
fn recover(ctx: &ReducerContext, generation: u64) -> Result<(), String> {
    ctx.db.history().insert(History { generation, event: "recovered".into() });
    Err("persistent failure".into())
}
"#;
    let mut test = Smoketest::builder().module_code(BROKEN).build();
    assert!(test
        .sql_confirmed("SELECT * FROM history")
        .unwrap()
        .contains("original"));
    test.restart_server();

    // Use the CLI's data-preserving pre_publish and PUT, with no intervening lookup.
    test.write_module_code(&BROKEN.replace(r#"Err("persistent failure".into())"#, "Ok(())"))
        .unwrap();
    test.publish().current_database().unwrap().run().unwrap();
    let rows = test.sql("SELECT * FROM history").unwrap();
    assert!(rows.contains("original"), "{rows}");
    assert_eq!(rows.matches("recovered").count(), 1, "{rows}");
    assert!(test
        .sql("SELECT * FROM history WHERE generation = 1")
        .unwrap()
        .contains("recovered"));
}

#[test]
fn cold_publish_without_reopened_disconnects_with_the_stored_module() {
    require_local_server!();
    const STORED: &str = r#"
use spacetimedb::{ReducerContext, Table};

#[spacetimedb::table(accessor = cleanup, public)]
pub struct Cleanup {
    #[primary_key]
    connection: spacetimedb::ConnectionId,
    callback: String,
}

#[spacetimedb::reducer(client_disconnected)]
fn disconnected(ctx: &ReducerContext) {
    ctx.db.cleanup().insert(Cleanup { connection: ctx.connection_id().unwrap(), callback: "stored".into() });
}
"#;
    let mut test = Smoketest::builder().module_code(STORED).build();
    test.write_module_code(&STORED.replace("stored", "replacement"))
        .unwrap();
    let replacement = std::fs::read(test.build_rust_module().unwrap()).unwrap();
    let subscribe = |test: &Smoketest| {
        test.subscribe(&["SELECT * FROM cleanup"])
            .confirmed(true)
            .background()
            .unwrap()
    };
    let clients = [subscribe(&test), subscribe(&test)];
    test.restart_server();
    drop(clients);

    // Bypass preflight so it cannot accidentally do the old module's cleanup for the PUT.
    let identity = test.database_identity.as_ref().unwrap();
    let result = test
        .api_call_with_body("PUT", &format!("/v1/database/{identity}"), Some(&replacement))
        .unwrap();
    assert_eq!(result.status_code, 200, "{}", String::from_utf8_lossy(&result.body));
    let rows = test.sql_confirmed("SELECT * FROM cleanup").unwrap();
    assert_eq!(rows.matches("stored").count(), 2, "{rows}");
    assert!(!rows.contains("replacement"), "{rows}");

    let client = subscribe(&test);
    test.restart_server();
    drop(client);
    let rows = test.sql("SELECT * FROM cleanup").unwrap();
    assert_eq!(rows.matches("stored").count(), 2, "{rows}");
    assert!(rows.contains("replacement"), "{rows}");
}
