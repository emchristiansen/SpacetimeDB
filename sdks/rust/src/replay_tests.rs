use super::*;
use spacetimedb_client_api_messages::websocket::{common::RowSizeHint, v2};

fn rows(bytes: Vec<u8>) -> v2::QueryRows {
    v2::QueryRows {
        tables: Box::new([v2::SingleTableRows {
            table: "person_2".into(),
            rows: v2::BsatnRowList::new(RowSizeHint::FixedSize(bytes.len().try_into().unwrap()), bytes.into()),
        }]),
    }
}

#[test]
fn overlapping_snapshots_keep_wire_ids_even_for_unreadable_keys() {
    let mut replay = crate::event::Replay::default();
    let ids = [QuerySetId { id: 12 }, QuerySetId { id: 33 }];
    let unreadable = [0xff];
    assert!(bsatn::from_slice::<u32>(&unreadable).is_err());
    for id in ids {
        let update = replay.snapshot(id, rows(unreadable.to_vec()));
        assert_eq!(update.query_set_id, id);
        let v2::TableUpdateRows::PersistentTable(table) = &update.tables[0].rows[0] else {
            panic!()
        };
        assert_eq!(&table.inserts.into_iter().next().unwrap()[..], &unreadable);
        assert_eq!(table.deletes.into_iter().count(), 0);
    }
    assert_eq!(replay.query_sets("person_2", &unreadable), ids);
    assert!(replay.query_sets("other", &unreadable).is_empty());
}

#[cfg(not(feature = "browser"))]
mod native {
    use super::*;
    use crate::module_bindings::{
        DbConnection, DbUpdate, Person2, Person2TableAccess, Person3Info, RemoteModule, SubscriptionEventContext,
    };
    use crate::spacetime_module::{DbConnection as _, DbUpdate as _};
    use crate::subscription::{SubscriptionHandleImpl, SubscriptionState};
    use crate::Table;
    use futures_channel::mpsc;

    #[test]
    fn reducer_energy_is_a_wire_status_not_a_diagnostic() {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        runtime.block_on(async {
            let (raw_tx, raw_rx) = mpsc::unbounded();
            let (parsed_tx, mut parsed_rx) = mpsc::unbounded();
            for result in [
                v2::ReducerOutcome::OutOfEnergy,
                v2::ReducerOutcome::InternalError("reducer ran out of energy".into()),
            ] {
                let wire = v2::ServerMessage::ReducerResult(v2::ReducerResult {
                    request_id: 42,
                    timestamp: Timestamp::UNIX_EPOCH,
                    result,
                });
                let bytes = bsatn::to_vec(&wire).unwrap();
                raw_tx.unbounded_send(Ok(bsatn::from_slice(&bytes).unwrap())).unwrap();
            }
            drop(raw_tx);
            parse_loop::<RemoteModule>(raw_rx, parsed_tx, None).await;
            for expected in [true, false] {
                let Some(ParsedMessage::ReducerResult {
                    request_id: 42,
                    result: Err(error),
                    ..
                }) = parsed_rx.next().await
                else {
                    panic!("expected a reducer failure");
                };
                assert_eq!(error.is_out_of_energy(), expected);
                assert!(!error.is_unknown_result());
            }
        });
    }

    fn person(id: u32) -> Vec<u8> {
        bsatn::to_vec(&Person2 {
            person_2_id: id,
            first_name: String::new(),
            player_ref: 0,
            person_info: Person3Info {
                age_value_1: 0,
                score_total: 0,
            },
        })
        .unwrap()
    }

    #[test]
    fn replay_reconciles_once_and_distinguishes_transaction_deletes() {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let (send, recv) = mpsc::unbounded();
        let (pings, _driver, _requests) = crate::ping::new(PingConfig::default());
        let db = build_db_ctx::<RemoteModule>(
            runtime.handle().clone(),
            build_db_ctx_inner(None, None, None, None, None),
            mpsc::unbounded().0,
            Arc::new(mpsc::unbounded().1.into()),
            send.clone(),
            Arc::new(recv.into()),
            None,
            crate::Files::new(&"http://localhost".parse().unwrap(), "test", None).unwrap(),
            pings,
            None,
            DbConnection::builder()
                .with_uri("http://localhost")
                .with_database_name("test")
                .reconnect_state(),
        );
        let conn = DbConnection::new(db.clone());
        db.apply_update(DbUpdate::parse_initial_rows(rows(person(1))).unwrap(), |_| {
            Event::SubscribeApplied
        });
        let ctx: SubscriptionEventContext = db.make_event_ctx(());
        let add = || {
            let id = next_query_set_id();
            let handle = SubscriptionHandleImpl::new(SubscriptionState::new(
                id,
                Box::new(["SELECT * FROM person_2".into()]),
                send.clone(),
                None,
                None,
            ));
            db.inner
                .lock()
                .unwrap()
                .subscriptions
                .register_subscription(id, handle.clone());
            handle.start().unwrap();
            handle
        };
        let live = add();
        let cancelled = add();
        let rejected = add();
        let original = live.query_set_id();
        let ids: Vec<_> = {
            let mut inner = db.inner.lock().unwrap();
            inner.subscriptions.suspend(&ctx);
            inner
                .subscriptions
                .replay(&ctx)
                .iter()
                .map(|set| set.query_set_id)
                .collect()
        };
        assert_ne!(live.query_set_id(), original);
        db.inner.lock().unwrap().replay = Some((42, ids.clone()));
        cancelled.clone().unsubscribe_then(None).unwrap();
        assert!(
            matches!(get_lock_sync(&db.pending_mutations_recv).try_next().unwrap(), Some(PendingMutation::Unsubscribe { query_set_id }) if query_set_id == cancelled.query_set_id())
        );

        let expected: Vec<_> = ids
            .iter()
            .copied()
            .filter(|id| *id != rejected.query_set_id())
            .collect();
        let (insert, inserts) = std::sync::mpsc::channel();
        let (delete, deletes) = std::sync::mpsc::channel();
        conn.db.person_2().on_insert(move |ctx, row| {
            let Event::SubscriptionReplay(replay) = &ctx.event else {
                panic!()
            };
            insert
                .send(replay.query_sets("person_2", &bsatn::to_vec(row).unwrap()).to_vec())
                .unwrap();
        });
        conn.db.person_2().on_delete(move |ctx, row| {
            delete
                .send((row.person_2_id, matches!(ctx.event, Event::SubscriptionReplay(_))))
                .unwrap();
        });
        db.apply_pending_mutations().unwrap();
        db.process_message(ParsedMessage::SubscribeBatchApplied(v2::SubscribeBatchApplied {
            request_id: 42,
            results: ids
                .into_iter()
                .map(|query_set_id| v2::SubscribeSetResult {
                    query_set_id,
                    outcome: if query_set_id == rejected.query_set_id() {
                        v2::SubscribeSetOutcome::Error("rejected".into())
                    } else {
                        v2::SubscribeSetOutcome::Applied(rows(person(2)))
                    },
                })
                .collect(),
        }))
        .unwrap();
        assert!(rejected.is_ended());
        assert_eq!(inserts.try_iter().collect::<Vec<_>>(), [expected]);
        assert_eq!(deletes.try_iter().collect::<Vec<_>>(), [(1, true)]);

        let remove = || DbUpdate::parse_unsubscribe_rows(rows(person(2))).unwrap();
        db.process_message(ParsedMessage::UnsubscribeApplied {
            query_set_id: cancelled.query_set_id(),
            initial_update: remove(),
        })
        .unwrap();
        assert!(cancelled.is_ended());
        assert_eq!(conn.db.person_2().count(), 1);
        db.process_message(ParsedMessage::TransactionUpdate(remove())).unwrap();
        assert_eq!(deletes.try_iter().collect::<Vec<_>>(), [(2, false)]);
        assert_eq!(conn.db.person_2().count(), 0);

        // Even a queued batch with matching IDs must not cross an identity change.
        *db.identity.lock().unwrap() = Some(Identity::from_byte_array([1; 32]));
        db.inner.lock().unwrap().replay = Some((43, vec![live.query_set_id()]));
        assert!(db
            .process_message(ParsedMessage::IdentityToken(
                Identity::from_byte_array([2; 32]),
                "token".into(),
                ConnectionId::from_u128(2),
            ))
            .is_err());
        let queued = v2::SubscribeBatchApplied {
            request_id: 43,
            results: Box::new([v2::SubscribeSetResult {
                query_set_id: live.query_set_id(),
                outcome: v2::SubscribeSetOutcome::Applied(rows(person(3))),
            }]),
        };
        assert!(matches!(
            db.process_message(ParsedMessage::SubscribeBatchApplied(queued)),
            Err(crate::Error::Disconnected)
        ));
        assert_eq!(inserts.try_iter().count(), 0);
        assert_eq!(conn.db.person_2().count(), 0);
    }
}
