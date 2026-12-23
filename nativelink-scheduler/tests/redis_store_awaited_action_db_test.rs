// Copyright 2024 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;

use futures::StreamExt;
use mock_instant::global::SystemTime as MockSystemTime;
use mock_instant::thread_local::MockClock;
use nativelink_config::schedulers::{PropertyType, SimpleSpec, SpotSpilloverSpec};
use nativelink_config::stores::RedisSpec;
use nativelink_error::{Code, Error, ResultExt, error_if, make_err};
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::{
    ExecuteRequest, Platform, digest_function,
};
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ConnectionResult, StartExecute, UpdateForWorker, update_for_worker,
};
use nativelink_redis_tester::FakeRedisBackend;
use nativelink_scheduler::admin::queued_demand;
use nativelink_scheduler::awaited_action_db::{
    AwaitedAction, AwaitedActionDb, AwaitedActionSubscriber,
};
use nativelink_scheduler::default_scheduler_factory::retain_completed_for_s;
use nativelink_scheduler::simple_scheduler::SimpleScheduler;
use nativelink_scheduler::store_awaited_action_db::StoreAwaitedActionDb;
use nativelink_scheduler::worker::Worker;
use nativelink_scheduler::worker_scheduler::WorkerScheduler;
use nativelink_store::redis_store::{RedisStore, RedisSubscriptionManager};
use nativelink_util::action_messages::{
    ActionInfo, ActionResult, ActionStage, ActionUniqueKey, ActionUniqueQualifier, OperationId,
    WorkerId,
};
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::DigestHasherFunc;
use nativelink_util::instant_wrapper::MockInstantWrapped;
use nativelink_util::operation_state_manager::{
    ActionStateResult, ClientStateManager, OperationFilter,
};
use nativelink_util::platform_properties::{
    LOCAL_ONLY_PROPERTY, LOCAL_ONLY_VALUE, OS_FAMILY_LINUX, OS_FAMILY_PROPERTY, PlatformProperties,
    SPOT_ELIGIBLE_PROPERTY, SPOT_ELIGIBLE_VALUE, WORKER_HOST_PROPERTY, WORKER_TIER_LOCAL,
    WORKER_TIER_PROPERTY, WORKER_TIER_SPOT,
};
use nativelink_util::store_trait::SchedulerStore;
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use redis::Value;
use tokio::sync::{Notify, mpsc};
use utils::scheduler_utils::update_eq;

mod utils {
    pub(crate) mod scheduler_utils;
}

const INSTANCE_NAME: &str = "instance_name";

async fn verify_initial_connection_message(
    worker_id: WorkerId,
    rx: &mut mpsc::Receiver<UpdateForWorker>,
) {
    // Worker should have been sent an execute command.
    let expected_msg_for_worker = UpdateForWorker {
        update: Some(update_for_worker::Update::ConnectionResult(
            ConnectionResult {
                worker_id: worker_id.into(),
                dispatch_ack: true,
                memory_property: String::new(),
            },
        )),
    };
    let msg_for_worker = rx.recv().await.unwrap();
    assert_eq!(msg_for_worker, expected_msg_for_worker);
}

const NOW_TIME: u64 = 10000;

async fn setup_new_worker(
    scheduler: &SimpleScheduler,
    worker_id: WorkerId,
    props: PlatformProperties,
) -> Result<mpsc::Receiver<UpdateForWorker>, Error> {
    let (tx, mut rx) = mpsc::channel(64);
    let worker = Worker::new(worker_id.clone(), props, tx, NOW_TIME, 0);
    scheduler
        .add_worker(worker)
        .await
        .err_tip(|| "Failed to add worker")?;
    tokio::task::yield_now().await; // Allow task<->worker matcher to run.
    verify_initial_connection_message(worker_id, &mut rx).await;
    Ok(rx)
}

fn make_awaited_action(operation_id: &str) -> AwaitedAction {
    AwaitedAction::new(
        operation_id.into(),
        Arc::new(ActionInfo {
            command_digest: DigestInfo::zero_digest(),
            input_root_digest: DigestInfo::zero_digest(),
            timeout: Duration::from_secs(1),
            platform_properties: HashMap::new(),
            priority: 0,
            load_timestamp: SystemTime::UNIX_EPOCH,
            insert_timestamp: SystemTime::UNIX_EPOCH,
            unique_qualifier: ActionUniqueQualifier::Cacheable(ActionUniqueKey {
                execution_scope: None,
                instance_name: INSTANCE_NAME.to_string(),
                digest_function: DigestHasherFunc::Sha256,
                digest: DigestInfo::zero_digest(),
            }),
        }),
        MockSystemTime::now().into(),
    )
}

#[nativelink_test]
async fn overlapping_invocations_use_separate_workers() -> Result<(), Error> {
    let backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let port = backend.clone().run().await;
    let store = RedisStore::new_standard(RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{port}")],
        experimental_pub_sub_channel: Some("invocation-isolation".to_string()),
        ..Default::default()
    })
    .await?;
    backend.set_subscription_manager(store.subscription_manager().await.unwrap());
    let notify = Arc::new(Notify::new());
    let db = StoreAwaitedActionDb::new(
        store,
        notify.clone(),
        MockInstantWrapped::default,
        OperationId::default,
        60,
        60,
        false,
    )
    .await?;
    let (scheduler, _worker_scheduler) = SimpleScheduler::new_with_callback(
        &SimpleSpec::default(),
        db,
        || async {},
        notify,
        MockInstantWrapped::default,
        None,
    );
    utils::scheduler_utils::verify_overlapping_invocations(&scheduler).await
}

// TODO: This test needs to be rewritten to use workers (like `test_multiple_clients_subscribe_to_same_action`).
#[nativelink_test]
#[ignore = "needs rewrite to use workers (like test_multiple_clients_subscribe_to_same_action)"]
async fn add_action_smoke_test() -> Result<(), Error> {
    const CLIENT_OPERATION_ID: &str = "my_client_operation_id";
    const WORKER_OPERATION_ID: &str = "my_worker_operation_id";
    const SUB_CHANNEL: &str = "sub_channel";

    let worker_awaited_action = make_awaited_action(WORKER_OPERATION_ID);
    let new_awaited_action = {
        let mut new_awaited_action = worker_awaited_action.clone();
        let mut new_state = new_awaited_action.state().as_ref().clone();
        new_state.stage = ActionStage::Executing;
        new_state.last_transition_timestamp = SystemTime::now();
        new_awaited_action.worker_set_state(Arc::new(new_state), MockSystemTime::now().into());
        new_awaited_action
    };

    // Use FakeRedisBackend which handles all Redis commands dynamically
    // This is more maintainable than the standard fake redis which requires exact command sequences
    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some(SUB_CHANNEL.to_string()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    fake_redis_backend.set_subscription_manager(store.subscription_manager().await.unwrap());

    let notifier = Arc::new(Notify::new());
    let awaited_action_db = StoreAwaitedActionDb::new(
        store.clone(),
        notifier.clone(),
        MockInstantWrapped::default,
        move || WORKER_OPERATION_ID.into(),
        60,
        60,
        false,
    )
    .await
    .unwrap();

    let mut subscription = awaited_action_db
        .add_action(
            CLIENT_OPERATION_ID.into(),
            worker_awaited_action.action_info().clone(),
            Duration::from_mins(1),
        )
        .await
        .unwrap();

    {
        // Check initial change state.
        let changed_awaited_action_res = subscription.changed().await;

        assert_eq!(
            changed_awaited_action_res.unwrap().state().stage,
            ActionStage::Queued
        );
    }

    {
        let get_subscription = awaited_action_db
            .get_awaited_action_by_id(&OperationId::from(CLIENT_OPERATION_ID))
            .await
            .unwrap()
            .unwrap();

        let get_res = get_subscription.borrow().await;

        assert_eq!(get_res.unwrap().state().stage, ActionStage::Queued);
    }

    {
        // Update the action and check the new state.
        let (changed_awaited_action_res, update_res) = tokio::join!(
            subscription.changed(),
            awaited_action_db.update_awaited_action(new_awaited_action.clone())
        );
        assert_eq!(update_res, Ok(()));

        assert_eq!(
            changed_awaited_action_res.unwrap().state().stage,
            ActionStage::Executing
        );
    }

    {
        let get_subscription = awaited_action_db
            .get_awaited_action_by_id(&OperationId::from(CLIENT_OPERATION_ID))
            .await
            .unwrap()
            .unwrap();

        let get_res = get_subscription.borrow().await;

        assert_eq!(get_res.unwrap().state().stage, ActionStage::Executing);
    }

    Ok(())
}

#[nativelink_test]
async fn test_multiple_clients_subscribe_to_same_action() -> Result<(), Error> {
    const CLIENT_OPERATION_ID_1: &str = "client_operation_id_1";
    const CLIENT_OPERATION_ID_2: &str = "client_operation_id_2";
    const CLIENT_OPERATION_ID_3: &str = "client_operation_id_3";
    const WORKER_OPERATION_ID_1: &str = "worker_operation_id_1";
    const WORKER_OPERATION_ID_2: &str = "worker_operation_id_2";
    const SUB_CHANNEL: &str = "sub_channel";

    let action_info = Arc::new(ActionInfo {
        command_digest: DigestInfo::zero_digest(),
        input_root_digest: DigestInfo::zero_digest(),
        timeout: Duration::from_secs(1),
        platform_properties: HashMap::new(),
        priority: 0,
        load_timestamp: SystemTime::UNIX_EPOCH,
        insert_timestamp: SystemTime::UNIX_EPOCH,
        unique_qualifier: ActionUniqueQualifier::Cacheable(ActionUniqueKey {
            execution_scope: None,
            instance_name: INSTANCE_NAME.to_string(),
            digest_function: DigestHasherFunc::Sha256,
            digest: DigestInfo::zero_digest(),
        }),
    });

    // Use FakeRedisBackend which handles all Redis commands dynamically
    // This is more maintainable than the standard fake redis which requires exact command sequences
    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some(SUB_CHANNEL.to_string()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    fake_redis_backend.set_subscription_manager(store.subscription_manager().await.unwrap());

    let notifier = Arc::new(Notify::new());
    let worker_operation_id = Arc::new(Mutex::new(WORKER_OPERATION_ID_1));
    let worker_operation_id_clone = worker_operation_id.clone();
    let awaited_action_db = StoreAwaitedActionDb::new(
        store.clone(),
        notifier.clone(),
        MockInstantWrapped::default,
        move || worker_operation_id_clone.lock().clone().into(),
        60,
        60,
        false,
    )
    .await
    .unwrap();

    let task_change_notify = Arc::new(Notify::new());
    let (scheduler, _worker_scheduler) = SimpleScheduler::new_with_callback(
        &SimpleSpec::default(),
        awaited_action_db,
        || async move {},
        task_change_notify,
        MockInstantWrapped::default,
        None,
    );

    // First client adds the action
    let mut subscription1 = scheduler
        .add_action(CLIENT_OPERATION_ID_1.into(), action_info.clone())
        .await
        .unwrap();

    // Second client tries to add the same action (should subscribe to existing one)
    let _subscription2 = scheduler
        .add_action(CLIENT_OPERATION_ID_2.into(), action_info.clone())
        .await
        .unwrap();

    // Second client should be able to get the action by its `client_operation_id`
    let get_subscription = scheduler
        .filter_operations(OperationFilter {
            client_operation_id: Some(OperationId::from(CLIENT_OPERATION_ID_2)),
            ..Default::default()
        })
        .await
        .expect("Second client should be able to get action by its client_operation_id")
        .next()
        .await
        .expect("Second client should be able to get action by its client_operation_id");

    let (state, _metadata) = get_subscription
        .as_state()
        .await
        .expect("Unable to get state of operation");
    assert_eq!(state.stage, ActionStage::Queued);

    // Now create a worker and check that it is only allocated the job once.
    let worker_id = WorkerId("worker_id".to_string());
    let mut rx_from_worker =
        setup_new_worker(&scheduler, worker_id.clone(), PlatformProperties::default()).await?;

    // Try to ensure we schedule to the worker.
    scheduler.do_try_match_for_test().await?;

    {
        // Worker should have been sent an execute command.
        let expected_msg_for_worker = UpdateForWorker {
            update: Some(update_for_worker::Update::StartAction(StartExecute {
                request_metadata: None,
                execute_request: Some(ExecuteRequest {
                    instance_name: INSTANCE_NAME.to_string(),
                    action_digest: Some(DigestInfo::zero_digest().into()),
                    digest_function: digest_function::Value::Sha256.into(),
                    ..Default::default()
                }),
                operation_id: "Unknown Generated internally".to_string(),
                queued_timestamp: Some(SystemTime::UNIX_EPOCH.into()),
                platform: Some(Platform::default()),
                worker_id: worker_id.clone().into(),
            })),
        };
        let msg_for_worker = rx_from_worker.recv().await.unwrap();
        // Operation ID is random so we ignore it.
        assert!(update_eq(expected_msg_for_worker, msg_for_worker, true));
    }

    let (state, _metadata) = subscription1
        .changed()
        .await
        .expect("No update to subscription");
    assert_eq!(state.stage, ActionStage::Executing);
    let (state, _metadata) = get_subscription
        .as_state()
        .await
        .expect("Unable to get second operation");
    assert_eq!(state.stage, ActionStage::Executing);

    // Immediately try to schedule again to check we don't schedule the job
    // again now that it's executing.
    scheduler.do_try_match_for_test().await?;

    // The worker shouldn't be allocated the job again.
    tokio::select! {
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
        v = rx_from_worker.recv() => {
            panic!("Worker was allocated another job: {v:?}");
        }
    }

    // The worker goes away without completing the task, so the action goes back
    // to queued.
    drop(rx_from_worker);
    scheduler.remove_worker(&worker_id).await?;

    let (state, _metadata) = subscription1
        .changed()
        .await
        .expect("No update to subscription");
    assert_eq!(state.stage, ActionStage::Queued);

    // Create and drop the worker three times to cause the job to complete with
    // a failure.
    for _ in 0..3 {
        let rx_from_worker =
            setup_new_worker(&scheduler, worker_id.clone(), PlatformProperties::default()).await?;
        scheduler.do_try_match_for_test().await?;
        drop(rx_from_worker);
        scheduler.remove_worker(&worker_id).await?;
    }

    // Update the operation ID for the new subscription.
    *worker_operation_id.lock() = WORKER_OPERATION_ID_2;

    // Subscribe with a new operation ID after all that and we should be queued.
    let subscription3 = scheduler
        .add_action(CLIENT_OPERATION_ID_3.into(), action_info.clone())
        .await
        .unwrap();

    let (state, _metadata) = subscription3
        .as_state()
        .await
        .expect("Unable to get state of operation");
    assert_eq!(state.stage, ActionStage::Queued);

    Ok(())
}

#[nativelink_test]
async fn test_outdated_version() -> Result<(), Error> {
    const CLIENT_OPERATION_ID: &str = "outdated_operation_id";
    let worker_operation_id = Arc::new(Mutex::new(CLIENT_OPERATION_ID));
    let worker_operation_id_clone = worker_operation_id.clone();

    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some("sub_channel".into()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    let notifier = Arc::new(Notify::new());

    let awaited_action_db = StoreAwaitedActionDb::new(
        store.clone(),
        notifier.clone(),
        MockInstantWrapped::default,
        move || worker_operation_id_clone.lock().clone().into(),
        60,
        60,
        false,
    )
    .await
    .unwrap();

    let worker_awaited_action = make_awaited_action("WORKER_OPERATION_ID");

    let update_res = awaited_action_db
        .update_awaited_action(worker_awaited_action.clone())
        .await;
    assert_eq!(update_res, Ok(()));

    let update_res2 = awaited_action_db
        .update_awaited_action(worker_awaited_action.clone())
        .await;
    assert!(update_res2.is_err());
    assert_eq!(
        update_res2.unwrap_err(),
        Error::new(Code::Aborted, "Could not update AwaitedAction because the version did not match for WORKER_OPERATION_ID".into())
    );

    Ok(())
}

/// Test that orphaned client operation ID mappings return None.
///
/// This tests the scenario where:
/// 1. A client operation ID mapping exists (cid_* → `operation_id`)
/// 2. The actual operation (aa_*) has been deleted (completed/timed out)
/// 3. `get_awaited_action_by_id` should return None instead of a subscriber to a non-existent operation
#[nativelink_test]
async fn test_orphaned_client_operation_id_returns_none() -> Result<(), Error> {
    const CLIENT_OPERATION_ID: &str = "orphaned_client_id";
    const INTERNAL_OPERATION_ID: &str = "deleted_internal_operation_id";
    const SUB_CHANNEL: &str = "sub_channel";

    let worker_operation_id = Arc::new(Mutex::new(INTERNAL_OPERATION_ID));
    let worker_operation_id_clone = worker_operation_id.clone();

    let internal_operation_id = OperationId::from(INTERNAL_OPERATION_ID);

    // Use FakeRedisBackend which handles SUBSCRIBE automatically
    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some(SUB_CHANNEL.into()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    fake_redis_backend.set_subscription_manager(store.subscription_manager().await.unwrap());

    // Manually set up the orphaned state in the fake backend:
    // 1. Add `client_id` → `operation_id` mapping (cid_* key)
    {
        let mut table = fake_redis_backend.table.lock().unwrap();
        let mut client_fields = HashMap::new();
        client_fields.insert(
            "data".into(),
            Value::BulkString(
                serde_json::to_string(&internal_operation_id)
                    .unwrap()
                    .into_bytes(),
            ),
        );
        table.insert(format!("cid_{CLIENT_OPERATION_ID}"), client_fields);
    }
    // 2. Don't add the actual operation (aa_* key) - this simulates it being deleted/orphaned

    let notifier = Arc::new(Notify::new());
    let awaited_action_db = StoreAwaitedActionDb::new(
        store.clone(),
        notifier.clone(),
        MockInstantWrapped::default,
        move || worker_operation_id_clone.lock().clone().into(),
        60,
        60,
        false,
    )
    .await
    .unwrap();

    // Try to get the awaited action by the client operation ID
    // This should return None because the internal operation doesn't exist (orphaned mapping)
    let result = awaited_action_db
        .get_awaited_action_by_id(&OperationId::from(CLIENT_OPERATION_ID))
        .await
        .expect("Should not error when checking orphaned client operation");

    assert!(
        result.is_none(),
        "Expected None for orphaned client operation ID, but got a subscription"
    );

    Ok(())
}

/// `add_action` must attach a TTL to the cid_* mapping; without one it
/// outlives its aa_* key and accumulates as a permanent orphan.
#[nativelink_test]
async fn add_action_attaches_ttl_to_cid_mapping() -> Result<(), Error> {
    const CLIENT_OPERATION_ID: &str = "cid_ttl_test_client";
    const WORKER_OPERATION_ID: &str = "cid_ttl_test_worker";
    const SUB_CHANNEL: &str = "sub_channel";

    let action_info = Arc::new(ActionInfo {
        command_digest: DigestInfo::zero_digest(),
        input_root_digest: DigestInfo::zero_digest(),
        timeout: Duration::from_secs(1),
        platform_properties: HashMap::new(),
        priority: 0,
        load_timestamp: SystemTime::UNIX_EPOCH,
        insert_timestamp: SystemTime::UNIX_EPOCH,
        unique_qualifier: ActionUniqueQualifier::Cacheable(ActionUniqueKey {
            execution_scope: None,
            instance_name: INSTANCE_NAME.to_string(),
            digest_function: DigestHasherFunc::Sha256,
            digest: DigestInfo::zero_digest(),
        }),
    });

    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some(SUB_CHANNEL.to_string()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    fake_redis_backend.set_subscription_manager(store.subscription_manager().await.unwrap());

    let notifier = Arc::new(Notify::new());
    let awaited_action_db = StoreAwaitedActionDb::new(
        store.clone(),
        notifier.clone(),
        MockInstantWrapped::default,
        move || WORKER_OPERATION_ID.into(),
        60,
        60,
        false,
    )
    .await
    .unwrap();

    let _subscription = awaited_action_db
        .add_action(
            CLIENT_OPERATION_ID.into(),
            action_info.clone(),
            Duration::from_mins(1),
        )
        .await
        .unwrap();

    // The cid_* key must have an EXPIRE attached.
    let expiries = fake_redis_backend.expiries.lock().unwrap().clone();
    let cid_key = format!("cid_{CLIENT_OPERATION_ID}");
    let ttl = expiries.get(&cid_key).copied().unwrap_or_else(|| {
        panic!(
            "expected an EXPIRE on {cid_key} after add_action, but none was set. \
             All recorded expiries: {expiries:?}"
        )
    });
    assert!(
        ttl > 0,
        "cid_* TTL must be positive (got {ttl}); a 0 or negative TTL would \
         immediately evict the mapping and break in-flight WaitExecution calls"
    );

    Ok(())
}

/// A caller holding a version for a record that has since gone must not
/// bring it back as an empty shell.
///
/// The versioned update increments before it can compare, so the increment
/// itself creates the key. On a mismatch the increment is undone, but the
/// key stays: a hash with nothing in it but a zeroed version, no data and
/// no expiry. It still matches the index prefix, so it sits in the index
/// as an empty document and crowds every search that reads it. Records
/// expire on completion, so any straggler holding a version hits exactly
/// this path.
///
/// This pins the contract at this layer. It does not exercise the Lua,
/// which the fake backend emulates rather than runs, and which already
/// declined to insert here - the behaviour being fixed is only observable
/// against a real redis.
#[nativelink_test]
async fn an_update_against_a_vanished_record_leaves_nothing_behind() -> Result<(), Error> {
    const OPERATION_ID: &str = "vanished_operation_id";

    let worker_operation_id = Arc::new(Mutex::new(OPERATION_ID));
    let worker_operation_id_clone = worker_operation_id.clone();

    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some("sub_channel".into()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    let notifier = Arc::new(Notify::new());
    let awaited_action_db = StoreAwaitedActionDb::new(
        store.clone(),
        notifier.clone(),
        MockInstantWrapped::default,
        move || worker_operation_id_clone.lock().clone().into(),
        60,
        60,
        false,
    )
    .await
    .unwrap();

    // Land it once so the stored version moves off zero, then read it back
    // so the handle carries that version.
    let mut awaited_action = make_awaited_action(OPERATION_ID);
    awaited_action_db
        .update_awaited_action(awaited_action.clone())
        .await
        .unwrap();
    awaited_action = awaited_action_db
        .get_by_operation_id(&OPERATION_ID.into())
        .await
        .unwrap()
        .expect("just written")
        .borrow()
        .await
        .unwrap();
    // The record completes and its retention expires.
    let key = format!("aa_{OPERATION_ID}");
    fake_redis_backend.table.lock().unwrap().remove(&key);

    // A straggler updates with the version it was holding.
    let update_res = awaited_action_db
        .update_awaited_action(awaited_action)
        .await;
    // Refusal is also what proves the handle carried a non-zero version: a
    // zero-version update against a missing key is a create, and succeeds.
    assert!(
        update_res.is_err(),
        "the update must still be refused: {update_res:?}"
    );

    assert!(
        !fake_redis_backend.table.lock().unwrap().contains_key(&key),
        "a refused update recreated {key} as an empty shell; it has no data and \
         no expiry, and the index will carry it forever"
    );

    Ok(())
}

/// The Redis backend gets the same retention default as the memory backend.
/// Passed through as 0 it wrote every completed record without an expiry.
#[nativelink_test]
async fn unset_retention_is_the_shared_default_not_forever() -> Result<(), Error> {
    assert_eq!(retain_completed_for_s(0), 60);
    assert_eq!(retain_completed_for_s(30), 30);
    Ok(())
}

async fn add_typed_worker(
    scheduler: &SimpleScheduler,
    host: &str,
    tier: &str,
    slots: u64,
) -> Result<mpsc::Receiver<UpdateForWorker>, Error> {
    let mut raw = HashMap::from([
        ("cpu_count".to_string(), slots.to_string()),
        (OS_FAMILY_PROPERTY.to_string(), OS_FAMILY_LINUX.to_string()),
        (WORKER_TIER_PROPERTY.to_string(), tier.to_string()),
        (WORKER_HOST_PROPERTY.to_string(), host.to_string()),
    ]);
    if tier == WORKER_TIER_LOCAL {
        raw.insert(
            LOCAL_ONLY_PROPERTY.to_string(),
            LOCAL_ONLY_VALUE.to_string(),
        );
    }
    let props = scheduler
        .get_platform_property_manager()
        .make_platform_properties(raw)?;
    let worker_id = WorkerId(format!("{host}-worker"));
    let (tx, mut rx) = mpsc::channel(64);
    let worker = Worker::new(worker_id.clone(), props, tx, NOW_TIME, slots);
    scheduler
        .add_worker(worker)
        .await
        .err_tip(|| "Failed to add worker")?;
    tokio::task::yield_now().await;
    verify_initial_connection_message(worker_id, &mut rx).await;
    Ok(rx)
}

fn redis_spot_action(digest: DigestInfo, spot_eligible: bool) -> Arc<ActionInfo> {
    let mut platform_properties = HashMap::from([
        (OS_FAMILY_PROPERTY.to_string(), OS_FAMILY_LINUX.to_string()),
        ("cpu_count".to_string(), "1".to_string()),
    ]);
    if spot_eligible {
        platform_properties.insert(
            SPOT_ELIGIBLE_PROPERTY.to_string(),
            SPOT_ELIGIBLE_VALUE.to_string(),
        );
    }
    Arc::new(ActionInfo {
        command_digest: DigestInfo::zero_digest(),
        input_root_digest: DigestInfo::zero_digest(),
        timeout: Duration::from_secs(1),
        platform_properties,
        priority: 0,
        load_timestamp: SystemTime::UNIX_EPOCH,
        insert_timestamp: SystemTime::UNIX_EPOCH,
        unique_qualifier: ActionUniqueQualifier::Cacheable(ActionUniqueKey {
            execution_scope: None,
            instance_name: INSTANCE_NAME.to_string(),
            digest_function: DigestHasherFunc::Sha256,
            digest,
        }),
    })
}

/// Greppable marker on the one line the Spot join test prints when it fails.
const SPOT_JOIN_MARKER: &str = "SPOT_REDIS_JOIN_FORK";

/// Bounds the wait for a dispatch, so one that never happens fails the test
/// with its diagnostics instead of hanging it.
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(10);

/// What the Spot join test has submitted and received so far, reported when it
/// fails.
#[derive(Default)]
struct SpotJoinProgress {
    fill: Option<Box<dyn ActionStateResult>>,
    eligible: Option<Box<dyn ActionStateResult>>,
    ineligible: Option<Box<dyn ActionStateResult>>,
    local_fill_started: bool,
    spot_eligible_started: bool,
    unexpected_spot_message: bool,
}

impl SpotJoinProgress {
    async fn report(&self) -> String {
        format!(
            "local_fill_start_arrived={} spot_eligible_start_arrived={} \
             unexpected_spot_message={} fill=[{}] eligible=[{}] ineligible=[{}]",
            self.local_fill_started,
            self.spot_eligible_started,
            self.unexpected_spot_message,
            describe_operation(self.fill.as_deref()).await,
            describe_operation(self.eligible.as_deref()).await,
            describe_operation(self.ineligible.as_deref()).await,
        )
    }
}

async fn describe_operation(operation: Option<&dyn ActionStateResult>) -> String {
    let Some(operation) = operation else {
        return "not_submitted".to_string();
    };
    let stage = match operation.as_state().await {
        Ok((state, _)) => format!("stage={:?}", state.stage),
        Err(err) => format!("state_error={err:?}"),
    };
    let info = match operation.as_action_info().await {
        Ok((info, _)) => format!(
            "spot_eligible={} uncacheable={}",
            info.platform_properties
                .get(SPOT_ELIGIBLE_PROPERTY)
                .is_some_and(|value| value == SPOT_ELIGIBLE_VALUE),
            matches!(info.unique_qualifier, ActionUniqueQualifier::Uncacheable(_)),
        ),
        Err(err) => format!("action_info_error={err:?}"),
    };
    format!("{stage} {info}")
}

/// Waits for the `StartAction` that a dispatch sends to `rx`.
///
/// The scheduler's own matching loop runs beside `do_try_match_for_test`. When
/// the loop assigns an operation first, the test's pass finds nothing queued and
/// returns before the loop has sent the message, so the message has to be
/// awaited rather than polled.
async fn wait_for_start(rx: &mut mpsc::Receiver<UpdateForWorker>, what: &str) -> Result<(), Error> {
    let message = tokio::time::timeout(DISPATCH_TIMEOUT, rx.recv())
        .await
        .map_err(|_| {
            make_err!(
                Code::DeadlineExceeded,
                "{what}: no StartAction within {DISPATCH_TIMEOUT:?}"
            )
        })?;
    error_if!(
        !matches!(
            message,
            Some(UpdateForWorker {
                update: Some(update_for_worker::Update::StartAction(_))
            })
        ),
        "{what}: expected StartAction"
    );
    Ok(())
}

/// `StoreAwaitedActionDb::add_action` must fork an ineligible joiner as
/// Uncacheable when the shared operation is already executing on Spot.
#[nativelink_test]
async fn ineligible_join_of_executing_spot_action_forks_uncacheable() -> Result<(), Error> {
    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some("spot-join".to_string()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    fake_redis_backend.set_subscription_manager(store.subscription_manager().await.unwrap());

    let notifier = Arc::new(Notify::new());
    let awaited_action_db = StoreAwaitedActionDb::new(
        store,
        notifier.clone(),
        MockInstantWrapped::default,
        OperationId::default,
        60,
        60,
        false,
    )
    .await
    .unwrap();
    let simple_spec = SimpleSpec {
        supported_platform_properties: Some(HashMap::from([
            ("cpu_count".to_string(), PropertyType::Minimum),
            (OS_FAMILY_PROPERTY.to_string(), PropertyType::Exact),
            (LOCAL_ONLY_PROPERTY.to_string(), PropertyType::Exact),
            (WORKER_TIER_PROPERTY.to_string(), PropertyType::Exact),
            (WORKER_HOST_PROPERTY.to_string(), PropertyType::Exact),
        ])),
        spot_spillover: Some(SpotSpilloverSpec {
            enabled: true,
            spot_hosts: vec!["az-spot-1".to_string()],
            quarantined_hosts: Vec::new(),
            quarantine_on_connect: false,
        }),
        ..SimpleSpec::default()
    };
    let (scheduler, _worker_scheduler) = SimpleScheduler::new_with_callback(
        &simple_spec,
        awaited_action_db,
        || async {},
        notifier,
        MockInstantWrapped::default,
        None,
    );

    let mut rx_local = add_typed_worker(&scheduler, "linux-local-1", WORKER_TIER_LOCAL, 1).await?;
    let mut rx_spot = add_typed_worker(&scheduler, "az-spot-1", WORKER_TIER_SPOT, 8).await?;

    let mut progress = SpotJoinProgress::default();
    let outcome: Result<(), Error> = async {
        let fill = redis_spot_action(DigestInfo::new([1; 32], 1), false);
        progress.fill = Some(
            scheduler
                .add_action(OperationId::from("fill"), fill)
                .await?,
        );
        scheduler.do_try_match_for_test().await?;
        wait_for_start(&mut rx_local, "local fill").await?;
        progress.local_fill_started = true;

        let digest = DigestInfo::new([42; 32], 123);
        let executing = progress.eligible.insert(
            scheduler
                .add_action(
                    OperationId::from("eligible"),
                    redis_spot_action(digest, true),
                )
                .await?,
        );
        scheduler.do_try_match_for_test().await?;
        wait_for_start(&mut rx_spot, "spot eligible").await?;
        progress.spot_eligible_started = true;
        let (executing_state, _) = executing.as_state().await?;
        error_if!(
            executing_state.stage != ActionStage::Executing,
            "eligible operation is not executing"
        );

        let forked = progress.ineligible.insert(
            scheduler
                .add_action(
                    OperationId::from("ineligible"),
                    redis_spot_action(digest, false),
                )
                .await?,
        );
        scheduler.do_try_match_for_test().await?;
        let spot_message = rx_spot.try_recv();
        progress.unexpected_spot_message = spot_message.is_ok();
        error_if!(
            spot_message != Err(mpsc::error::TryRecvError::Empty),
            "spot worker must receive nothing for the ineligible joiner"
        );
        let (forked_state, _) = forked.as_state().await?;
        error_if!(
            forked_state.stage != ActionStage::Queued,
            "ineligible joiner is not queued"
        );
        let (forked_info, _) = forked.as_action_info().await?;
        error_if!(
            !matches!(
                forked_info.unique_qualifier,
                ActionUniqueQualifier::Uncacheable(_)
            ),
            "ineligible joiner did not fork as uncacheable"
        );
        let (still_executing, _) = executing.as_state().await?;
        error_if!(
            still_executing.stage != ActionStage::Executing,
            "eligible operation stopped executing"
        );
        Ok(())
    }
    .await;
    if let Err(err) = outcome {
        panic!(
            "{SPOT_JOIN_MARKER} error={err:?} {}",
            progress.report().await
        );
    }
    Ok(())
}

/// An action queued at the current mock time.
fn queued_now(digest_byte: u8, priority: i32) -> Arc<ActionInfo> {
    let now = SystemTime::UNIX_EPOCH + MockClock::time();
    Arc::new(ActionInfo {
        command_digest: DigestInfo::zero_digest(),
        input_root_digest: DigestInfo::zero_digest(),
        timeout: Duration::from_secs(1),
        platform_properties: HashMap::new(),
        priority,
        load_timestamp: SystemTime::UNIX_EPOCH,
        insert_timestamp: now,
        unique_qualifier: ActionUniqueQualifier::Cacheable(ActionUniqueKey {
            execution_scope: None,
            instance_name: INSTANCE_NAME.to_string(),
            digest_function: DigestHasherFunc::Sha256,
            digest: DigestInfo::new([digest_byte; 32], 1),
        }),
    })
}

#[nativelink_test]
async fn join_raises_queued_priority_and_the_bypass_bound_orders_overdue_first() -> Result<(), Error>
{
    MockClock::set_time(Duration::from_secs(1_000));
    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some("priority-join".to_string()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    fake_redis_backend.set_subscription_manager(store.subscription_manager().await.unwrap());
    let notifier = Arc::new(Notify::new());
    let awaited_action_db = StoreAwaitedActionDb::new(
        store,
        notifier.clone(),
        MockInstantWrapped::default,
        OperationId::default,
        60,
        60,
        false,
    )
    .await?;
    let (scheduler, _worker_scheduler) = SimpleScheduler::new_with_callback(
        &SimpleSpec {
            client_action_timeout_s: 100_000,
            max_priority_bypass_s: 300,
            ..SimpleSpec::default()
        },
        awaited_action_db,
        || async {},
        notifier,
        MockInstantWrapped::default,
        None,
    );
    // Priority and queue time of each queued action, in queue order.
    let order = async || -> Result<Vec<(i32, u64)>, Error> {
        Ok(queued_demand(scheduler.as_ref())
            .await?
            .into_iter()
            .map(|action| (action.priority, action.queued_since_ms))
            .collect())
    };

    let _a = scheduler
        .add_action(OperationId::from("a"), queued_now(1, 0))
        .await?;
    MockClock::advance(Duration::from_secs(1));
    let _b = scheduler
        .add_action(OperationId::from("b"), queued_now(2, 10))
        .await?;
    assert_eq!(order().await?, [(10, 1_001_000), (0, 1_000_000)]);

    MockClock::advance(Duration::from_secs(1));
    let _a_raised = scheduler
        .add_action(OperationId::from("a-raised"), queued_now(1, 20))
        .await?;
    let _a_lower = scheduler
        .add_action(OperationId::from("a-lower"), queued_now(1, 5))
        .await?;
    assert_eq!(order().await?, [(20, 1_000_000), (10, 1_001_000)]);

    MockClock::advance(Duration::from_secs(1));
    let _d = scheduler
        .add_action(OperationId::from("d"), queued_now(4, 50))
        .await?;
    assert_eq!(
        order().await?,
        [(50, 1_003_000), (20, 1_000_000), (10, 1_001_000)]
    );

    // A, B and D are now past the bound. Among themselves they run oldest
    // first, although D has the highest priority, and all three stay ahead of
    // a newer action that is not yet overdue.
    MockClock::advance(Duration::from_mins(5));
    let _c = scheduler
        .add_action(OperationId::from("c"), queued_now(3, 30))
        .await?;
    assert_eq!(
        order().await?,
        [
            (20, 1_000_000),
            (10, 1_001_000),
            (50, 1_003_000),
            (30, 1_303_000)
        ]
    );
    Ok(())
}

/// Priority is lent only to a queued operation. A finished one that is run
/// again takes the new request's priority and queue time.
#[nativelink_test]
async fn join_leaves_running_priority_and_reruns_finished_as_new() -> Result<(), Error> {
    MockClock::set_time(Duration::from_secs(1_000));
    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some("priority-rejoin".to_string()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await.expect("Working spec");
    fake_redis_backend.set_subscription_manager(store.subscription_manager().await.unwrap());
    let db = StoreAwaitedActionDb::new(
        store,
        Arc::new(Notify::new()),
        MockInstantWrapped::default,
        OperationId::default,
        60,
        60,
        false,
    )
    .await?;
    let timeout = Duration::from_mins(10);
    let set_stage = async |stage: ActionStage, id: &OperationId| {
        let mut action = db
            .get_by_operation_id(id)
            .await?
            .err_tip(|| "Expected the operation to exist")?
            .borrow()
            .await?;
        let mut state = action.state().as_ref().clone();
        state.stage = stage;
        action.worker_set_state(Arc::new(state), SystemTime::UNIX_EPOCH + MockClock::time());
        db.update_awaited_action(action).await
    };

    let first = db
        .add_action(OperationId::from("first"), queued_now(1, 10), timeout)
        .await?;
    let operation_id = first.borrow().await?.operation_id().clone();
    set_stage(ActionStage::Executing, &operation_id).await?;

    let joined = db
        .add_action(OperationId::from("running"), queued_now(1, 20), timeout)
        .await?
        .borrow()
        .await?;
    assert_eq!(joined.operation_id(), &operation_id);
    assert_eq!(joined.action_info().priority, 10);

    set_stage(
        ActionStage::Completed(ActionResult::default()),
        &operation_id,
    )
    .await?;
    MockClock::advance(Duration::from_secs(5));
    let rerun = db
        .add_action(OperationId::from("rerun"), queued_now(1, 0), timeout)
        .await?
        .borrow()
        .await?;
    assert_ne!(rerun.operation_id(), &operation_id);
    assert_eq!(rerun.action_info().priority, 0);
    assert_eq!(
        rerun.action_info().insert_timestamp,
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_005)
    );
    Ok(())
}
