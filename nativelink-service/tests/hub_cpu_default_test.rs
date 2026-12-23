// Copyright 2026 Trace Machina, Inc. All rights reserved.
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License.
// See LICENSE file for details.

//! Verifies `hub.json5`'s default `cpu_count=1` and `OSFamily=macos`
//! scheduling behaviour using the real hub configuration compiled into
//! `data/mono-hub.json5` and local test workers.

use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use futures::StreamExt;
use mock_instant::thread_local::MockClock;
use nativelink_config::cas_server::CasConfig;
use nativelink_config::schedulers::{PropertyModifierSpec, SchedulerSpec};
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_macro::nativelink_test;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    KillOperationRequest, StartExecute, UpdateForWorker, update_for_worker,
};
use nativelink_scheduler::admin::queued_demand;
use nativelink_scheduler::default_scheduler_factory::memory_awaited_action_db_factory;
use nativelink_scheduler::property_modifier_scheduler::PropertyModifierScheduler;
use nativelink_scheduler::simple_scheduler::SimpleScheduler;
use nativelink_scheduler::worker::Worker;
use nativelink_scheduler::worker_scheduler::WorkerScheduler;
use nativelink_util::action_messages::{
    ActionInfo, ActionResult, ActionStage, ActionUniqueKey, ActionUniqueQualifier, OperationId,
    WorkerId,
};
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::DigestHasherFunc;
use nativelink_util::instant_wrapper::MockInstantWrapped;
use nativelink_util::operation_state_manager::{
    ActionStateResult, ClientStateManager, OperationFilter, UpdateOperationType,
};
use pretty_assertions::assert_eq;
use tokio::sync::{Notify, mpsc};

const BASE_TIME_S: u64 = 10_000;

struct HubFixture {
    scheduler: PropertyModifierScheduler,
    inner: Arc<SimpleScheduler>,
    workers: Arc<dyn WorkerScheduler>,
    client_action_timeout_s: u64,
    worker_timeout_s: u64,
    unsatisfiable_action_timeout_s: u64,
    hold_after_s: u64,
    max_hold_s: u64,
}

struct PoolCase {
    pool: &'static str,
    host: &'static str,
    ordinary_props: &'static [(&'static str, &'static str)],
    heavy_props: &'static [(&'static str, &'static str)],
}

fn load_hub_modifier_spec() -> Result<PropertyModifierSpec, Error> {
    let text = include_str!("data/mono-hub.json5")
        .replace("${NL_HUB_DATA}", "/tmp/nativelink-hub-cpu-test")
        .replace("${NL_HUB_CAS_LARGE_MAX_BYTES}", "67108864")
        .replace("${NL_HUB_CLIENT_LISTEN}", "127.0.0.1:0")
        .replace("${NL_HUB_WORKER_LISTEN}", "127.0.0.1:0")
        .replace("${NL_HUB_ADMIN_LISTEN}", "127.0.0.1:0");
    let config: CasConfig =
        serde_json5::from_str(&text).err_tip(|| "Failed to parse mono-hub.json5")?;
    let schedulers = config
        .schedulers
        .err_tip(|| "mono-hub.json5 must define schedulers")?;
    let main = schedulers
        .into_iter()
        .find(|entry| entry.name == "MAIN_SCHEDULER")
        .err_tip(|| "mono-hub.json5 must define MAIN_SCHEDULER")?;
    let SchedulerSpec::PropertyModifier(spec) = main.spec else {
        return Err(make_err!(
            Code::Internal,
            "Expected MAIN_SCHEDULER to use property_modifier"
        ));
    };
    Ok(spec)
}

fn make_hub_fixture(
    client_action_timeout_override: Option<u64>,
    disable_reservation_hold: bool,
    max_priority_bypass_s: u64,
) -> Result<HubFixture, Error> {
    MockClock::set_time(Duration::from_secs(BASE_TIME_S));
    let mut modifier_spec = load_hub_modifier_spec()?;
    let SchedulerSpec::Simple(ref mut simple_spec) = *modifier_spec.scheduler else {
        return Err(make_err!(
            Code::Internal,
            "Expected property_modifier to wrap a simple scheduler"
        ));
    };
    let hold = simple_spec
        .reservation_hold
        .expect("Expected hub.json5 to enable reservation_hold");
    assert!(
        hold.hold_after_s > 0 && hold.hold_after_s < simple_spec.unsatisfiable_action_timeout_s,
        "Expected hold_after_s ({}) to be positive and below unsatisfiable_action_timeout_s ({})",
        hold.hold_after_s,
        simple_spec.unsatisfiable_action_timeout_s,
    );
    assert!(
        hold.max_hold_s >= hold.hold_after_s,
        "Expected max_hold_s ({}) to be at least hold_after_s ({})",
        hold.max_hold_s,
        hold.hold_after_s,
    );
    assert!(
        hold.max_held_workers >= 2,
        "Expected max_held_workers ({}) >= 2 so both pools can hold a worker simultaneously",
        hold.max_held_workers,
    );
    assert_eq!(
        simple_spec.max_priority_bypass_s, 0,
        "Expected hub.json5 to leave priority order strict"
    );
    simple_spec.max_priority_bypass_s = max_priority_bypass_s;
    if disable_reservation_hold {
        simple_spec.reservation_hold = None;
    }
    let worker_timeout_s = simple_spec.worker_timeout_s;
    let unsatisfiable_action_timeout_s = simple_spec.unsatisfiable_action_timeout_s;
    if let Some(timeout_s) = client_action_timeout_override {
        simple_spec.client_action_timeout_s = timeout_s;
    }
    let client_action_timeout_s = simple_spec.client_action_timeout_s;

    let task_change_notify = Arc::new(Notify::new());
    let (inner, workers) = SimpleScheduler::new_with_callback(
        simple_spec,
        memory_awaited_action_db_factory(100_000, &task_change_notify, MockInstantWrapped::default),
        || async {},
        task_change_notify,
        MockInstantWrapped::default,
        None,
    );
    let scheduler = PropertyModifierScheduler::new(&modifier_spec, inner.clone());
    Ok(HubFixture {
        scheduler,
        inner,
        workers,
        client_action_timeout_s,
        worker_timeout_s,
        unsatisfiable_action_timeout_s,
        hold_after_s: hold.hold_after_s,
        max_hold_s: hold.max_hold_s,
    })
}

async fn add_test_worker(
    fixture: &HubFixture,
    host_name: &str,
    os_family: &str,
    slots: u64,
) -> Result<(WorkerId, mpsc::Receiver<UpdateForWorker>), Error> {
    let mut raw_props = HashMap::from([
        ("cpu_count".to_string(), slots.to_string()),
        ("OSFamily".to_string(), os_family.to_string()),
        ("worker-host".to_string(), host_name.to_string()),
        ("worker_tier".to_string(), "local".to_string()),
        ("local_only".to_string(), "1".to_string()),
    ]);
    if os_family == "macos" {
        raw_props.insert("container-image".to_string(), String::new());
    }
    register_worker(fixture, host_name, raw_props, slots).await
}

/// Registers a Spot worker as an Azure VM does: Linux, and no `local_only`.
async fn add_spot_worker(
    fixture: &HubFixture,
    host_name: &str,
    slots: u64,
) -> Result<(WorkerId, mpsc::Receiver<UpdateForWorker>), Error> {
    let raw_props = HashMap::from([
        ("cpu_count".to_string(), slots.to_string()),
        ("OSFamily".to_string(), "linux".to_string()),
        ("worker-host".to_string(), host_name.to_string()),
        ("worker_tier".to_string(), "spot".to_string()),
    ]);
    register_worker(fixture, host_name, raw_props, slots).await
}

async fn register_worker(
    fixture: &HubFixture,
    host_name: &str,
    raw_props: HashMap<String, String>,
    slots: u64,
) -> Result<(WorkerId, mpsc::Receiver<UpdateForWorker>), Error> {
    let worker_id = WorkerId(format!("{host_name}-fixture"));
    let props = fixture
        .workers
        .get_platform_property_manager()
        .make_platform_properties(raw_props)?;
    let (tx, mut rx) = mpsc::channel(64);
    let now_s = MockClock::time().as_secs();
    let worker = Worker::new(worker_id.clone(), props, tx, now_s, slots);
    fixture.workers.add_worker(worker).await?;
    let initial = rx
        .recv()
        .await
        .err_tip(|| "Expected initial ConnectionResult")?;
    assert!(matches!(
        initial.update,
        Some(update_for_worker::Update::ConnectionResult(_))
    ));
    Ok((worker_id, rx))
}

async fn submit_action(
    fixture: &HubFixture,
    digest_id: u32,
    properties: &[(&str, &str)],
    priority: i32,
) -> Result<Box<dyn ActionStateResult>, Error> {
    let mut hash = [0u8; 32];
    hash[..4].copy_from_slice(&digest_id.to_le_bytes());
    let digest = DigestInfo::new(hash, 128);
    let now = UNIX_EPOCH + MockClock::time();
    let platform_properties = properties
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    let action_info = Arc::new(ActionInfo {
        command_digest: DigestInfo::new([0u8; 32], 0),
        input_root_digest: DigestInfo::new([0u8; 32], 0),
        timeout: Duration::MAX,
        platform_properties,
        priority,
        load_timestamp: UNIX_EPOCH,
        insert_timestamp: now,
        unique_qualifier: ActionUniqueQualifier::Cacheable(ActionUniqueKey {
            execution_scope: None,
            instance_name: String::new(),
            digest_function: DigestHasherFunc::Sha256,
            digest,
        }),
    });
    let listener = fixture
        .scheduler
        .add_action(OperationId::default(), action_info)
        .await?;
    fixture.inner.do_try_match_for_test().await?;
    Ok(listener)
}

fn recv_start_action(rx: &mut mpsc::Receiver<UpdateForWorker>) -> StartExecute {
    let msg = rx
        .try_recv()
        .expect("Expected worker to receive StartAction");
    let Some(update_for_worker::Update::StartAction(start)) = msg.update else {
        panic!("Expected StartAction, got {msg:?}");
    };
    start
}

fn assert_no_worker_msg(rx: &mut mpsc::Receiver<UpdateForWorker>) {
    assert_eq!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty));
}

fn start_property<'a>(start: &'a StartExecute, name: &str) -> Option<&'a str> {
    start
        .platform
        .as_ref()?
        .properties
        .iter()
        .find(|prop| prop.name == name)
        .map(|prop| prop.value.as_str())
}

/// The `digest_id` [`submit_action`] built the started action from.
fn start_digest_id(start: &StartExecute) -> u32 {
    let hash = &start
        .execute_request
        .as_ref()
        .and_then(|request| request.action_digest.as_ref())
        .expect("Expected StartAction to name its action digest")
        .hash;
    u32::from_str_radix(&hash[..8], 16)
        .expect("Expected a hex digest")
        .swap_bytes()
}

/// Priority and queue time of each queued action, as the admin API lists them.
async fn queued_order(fixture: &HubFixture) -> Result<Vec<(i32, u64)>, Error> {
    Ok(queued_demand(&fixture.scheduler)
        .await?
        .into_iter()
        .map(|action| (action.priority, action.queued_since_ms))
        .collect())
}

fn mock_now_ms() -> u64 {
    u64::try_from(MockClock::time().as_millis()).expect("Expected mock time to fit in u64")
}

async fn available_cpus(fixture: &HubFixture, worker_id: &WorkerId) -> u64 {
    let workers = fixture.workers.worker_snapshot().await;
    let summary = workers
        .iter()
        .find(|w| w.id == worker_id.to_string())
        .expect("Expected worker in snapshot");
    summary
        .available_platform_properties
        .get("cpu_count")
        .expect("Expected cpu_count in available_platform_properties")
        .parse()
        .expect("Expected numeric cpu_count")
}

async fn running_count(fixture: &HubFixture, worker_id: &WorkerId) -> u32 {
    let workers = fixture.workers.worker_snapshot().await;
    workers
        .iter()
        .find(|w| w.id == worker_id.to_string())
        .expect("Expected worker in snapshot")
        .running_actions
}

async fn complete_with_exit_code(
    fixture: &HubFixture,
    worker_id: &WorkerId,
    operation_id: &str,
    exit_code: i32,
) -> Result<(), Error> {
    fixture
        .workers
        .update_action(
            worker_id,
            &OperationId::from(operation_id.to_string()),
            UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(ActionResult {
                exit_code,
                ..ActionResult::default()
            })),
        )
        .await?;
    fixture.inner.do_try_match_for_test().await
}

async fn stage_of(listener: &dyn ActionStateResult) -> Result<ActionStage, Error> {
    Ok(listener.as_state().await?.0.stage.clone())
}

#[nativelink_test]
async fn default_cpu_count_and_four_cpu_displacement_on_both_pools() -> Result<(), Error> {
    let cases = [
        PoolCase {
            pool: "linux",
            host: "linux-pool",
            ordinary_props: &[("OSFamily", "linux")],
            heavy_props: &[("OSFamily", "linux"), ("cpu_count", "4")],
        },
        PoolCase {
            pool: "macos",
            host: "macos-pool",
            ordinary_props: &[],
            heavy_props: &[("cpu_count", "4")],
        },
    ];
    for PoolCase {
        pool,
        host,
        ordinary_props,
        heavy_props,
    } in cases
    {
        let fixture = make_hub_fixture(None, false, 0)?;
        let (worker_id, mut rx) = add_test_worker(&fixture, host, pool, 6).await?;
        assert_eq!(available_cpus(&fixture, &worker_id).await, 6);

        // An action with no cpu_count takes 1 CPU.
        let _one = submit_action(&fixture, 1, ordinary_props, 0).await?;
        let start_one = recv_start_action(&mut rx);
        assert_eq!(start_property(&start_one, "cpu_count"), Some("1"));
        assert_eq!(start_property(&start_one, "OSFamily"), Some(pool));
        assert_eq!(available_cpus(&fixture, &worker_id).await, 5);
        assert_eq!(running_count(&fixture, &worker_id).await, 1);
        complete_with_exit_code(&fixture, &worker_id, &start_one.operation_id, 0).await?;
        assert_eq!(available_cpus(&fixture, &worker_id).await, 6);

        // A 4-CPU action takes 4 CPUs and displaces 3 ordinary actions on this
        // 6-slot worker: only 2 ordinary actions fit beside it, and a 3rd queues
        // even though max_inflight_tasks (6) still has 3 unused task slots.
        let _heavy = submit_action(&fixture, 10, heavy_props, 0).await?;
        let start_heavy = recv_start_action(&mut rx);
        assert_eq!(start_property(&start_heavy, "cpu_count"), Some("4"));
        assert_eq!(available_cpus(&fixture, &worker_id).await, 2);

        let _ord_a = submit_action(&fixture, 11, ordinary_props, 0).await?;
        let start_ord_a = recv_start_action(&mut rx);
        let _ord_b = submit_action(&fixture, 12, ordinary_props, 0).await?;
        let start_ord_b = recv_start_action(&mut rx);
        assert_eq!(available_cpus(&fixture, &worker_id).await, 0);
        assert_eq!(running_count(&fixture, &worker_id).await, 3);

        let displaced = submit_action(&fixture, 13, ordinary_props, 0).await?;
        assert_no_worker_msg(&mut rx);
        assert_eq!(stage_of(displaced.as_ref()).await?, ActionStage::Queued);

        // Finishing the 4-CPU action releases 4 CPUs and lets the displaced
        // ordinary action dispatch immediately.
        complete_with_exit_code(&fixture, &worker_id, &start_heavy.operation_id, 0).await?;
        let start_displaced = recv_start_action(&mut rx);
        assert_eq!(start_property(&start_displaced, "cpu_count"), Some("1"));
        assert_eq!(available_cpus(&fixture, &worker_id).await, 3);

        for op in [
            start_ord_a.operation_id,
            start_ord_b.operation_id,
            start_displaced.operation_id,
        ] {
            complete_with_exit_code(&fixture, &worker_id, &op, 0).await?;
        }
        assert_eq!(available_cpus(&fixture, &worker_id).await, 6);

        // While no action requests > 1 CPU, all 6 slots fill normally and a 7th queues.
        let mut ops = Vec::new();
        let mut listeners = Vec::new();
        for idx in 20u32..26 {
            listeners.push(submit_action(&fixture, idx, ordinary_props, 0).await?);
            ops.push(recv_start_action(&mut rx).operation_id);
        }
        assert_eq!(available_cpus(&fixture, &worker_id).await, 0);
        assert_eq!(running_count(&fixture, &worker_id).await, 6);
        let seventh = submit_action(&fixture, 26, ordinary_props, 0).await?;
        assert_no_worker_msg(&mut rx);
        assert_eq!(stage_of(seventh.as_ref()).await?, ActionStage::Queued);
        for op in ops {
            complete_with_exit_code(&fixture, &worker_id, &op, 0).await?;
        }
        let start_seventh = recv_start_action(&mut rx);
        complete_with_exit_code(&fixture, &worker_id, &start_seventh.operation_id, 0).await?;
        assert_eq!(available_cpus(&fixture, &worker_id).await, 6);
        drop(listeners);
    }
    Ok(())
}

#[nativelink_test]
async fn capacity_returns_after_success_failure_timeout_and_worker_loss() -> Result<(), Error> {
    let fixture = make_hub_fixture(None, false, 0)?;
    let (worker_a, mut rx_a) = add_test_worker(&fixture, "worker-a", "linux", 4).await?;
    let (worker_b, mut rx_b) = add_test_worker(&fixture, "worker-b", "linux", 4).await?;

    let pin_a = [
        ("OSFamily", "linux"),
        ("worker-host", "worker-a"),
        ("cpu_count", "4"),
    ];

    // 1. Success returns capacity.
    let _ok_listener = submit_action(&fixture, 1, &pin_a, 0).await?;
    let ok_start = recv_start_action(&mut rx_a);
    assert_eq!(available_cpus(&fixture, &worker_a).await, 0);
    complete_with_exit_code(&fixture, &worker_a, &ok_start.operation_id, 0).await?;
    assert_eq!(available_cpus(&fixture, &worker_a).await, 4);

    // 2. Non-zero exit failure returns capacity.
    let _fail_listener = submit_action(&fixture, 2, &pin_a, 0).await?;
    let fail_start = recv_start_action(&mut rx_a);
    assert_eq!(available_cpus(&fixture, &worker_a).await, 0);
    complete_with_exit_code(&fixture, &worker_a, &fail_start.operation_id, 1).await?;
    assert_eq!(available_cpus(&fixture, &worker_a).await, 4);

    // 3. Worker internal error returns capacity (and retries).
    let _err_listener = submit_action(&fixture, 3, &pin_a, 0).await?;
    let err_start = recv_start_action(&mut rx_a);
    assert_eq!(available_cpus(&fixture, &worker_a).await, 0);
    fixture
        .workers
        .update_action(
            &worker_a,
            &OperationId::from(err_start.operation_id),
            UpdateOperationType::UpdateWithError(make_err!(
                Code::Internal,
                "transient worker fault"
            )),
        )
        .await?;
    assert_eq!(available_cpus(&fixture, &worker_a).await, 4);
    // Advance past AVOID_FALLBACK_AFTER so the pinned retry finishes on worker_a.
    MockClock::advance(Duration::from_secs(31));
    fixture.inner.do_try_match_for_test().await?;
    let err_retry = recv_start_action(&mut rx_a);
    complete_with_exit_code(&fixture, &worker_a, &err_retry.operation_id, 0).await?;
    assert_eq!(available_cpus(&fixture, &worker_a).await, 4);

    // 4. Worker command timeout (DeadlineExceeded) returns capacity on the first
    // worker and retries on the second worker.
    let unpinned_four = [("OSFamily", "linux"), ("cpu_count", "4")];
    let _timeout_listener = submit_action(&fixture, 4, &unpinned_four, 0).await?;
    let (first_worker, first_op, other_worker, other_rx) = match rx_a.try_recv() {
        Ok(UpdateForWorker {
            update: Some(update_for_worker::Update::StartAction(start)),
        }) => (
            worker_a.clone(),
            start.operation_id,
            worker_b.clone(),
            &mut rx_b,
        ),
        Err(mpsc::error::TryRecvError::Empty) => {
            let start = recv_start_action(&mut rx_b);
            (
                worker_b.clone(),
                start.operation_id,
                worker_a.clone(),
                &mut rx_a,
            )
        }
        other => panic!("Unexpected worker_a message: {other:?}"),
    };
    assert_eq!(available_cpus(&fixture, &first_worker).await, 0);
    fixture
        .workers
        .update_action(
            &first_worker,
            &OperationId::from(first_op),
            UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(ActionResult {
                error: Some(make_err!(Code::DeadlineExceeded, "command timed out")),
                ..ActionResult::default()
            })),
        )
        .await?;
    assert_eq!(available_cpus(&fixture, &first_worker).await, 4);
    fixture.inner.do_try_match_for_test().await?;
    let retry_start = recv_start_action(other_rx);
    assert_eq!(available_cpus(&fixture, &other_worker).await, 0);
    complete_with_exit_code(&fixture, &other_worker, &retry_start.operation_id, 0).await?;
    assert_eq!(available_cpus(&fixture, &other_worker).await, 4);

    // 5. Scheduler-side timeout + kill returns capacity once the worker acknowledges.
    let kill_listener = submit_action(&fixture, 5, &pin_a, 0).await?;
    let kill_start = recv_start_action(&mut rx_a);
    assert_eq!(available_cpus(&fixture, &worker_a).await, 0);
    // Advance past client_action_timeout_s and trigger the filter sweep.
    MockClock::advance(Duration::from_secs(fixture.client_action_timeout_s + 5));
    drop(
        fixture
            .inner
            .filter_operations(OperationFilter::default())
            .await?
            .collect::<Vec<_>>()
            .await,
    );
    fixture.workers.kill_revoked_operations().await?;
    assert_eq!(
        rx_a.try_recv().expect("Expected KillOperationRequest"),
        UpdateForWorker {
            update: Some(update_for_worker::Update::KillOperationRequest(
                KillOperationRequest {
                    operation_id: kill_start.operation_id.clone(),
                }
            )),
        }
    );
    assert_eq!(available_cpus(&fixture, &worker_a).await, 0);
    fixture
        .workers
        .update_action(
            &worker_a,
            &OperationId::from(kill_start.operation_id),
            UpdateOperationType::UpdateWithError(make_err!(
                Code::Aborted,
                "Command was killed by scheduler"
            )),
        )
        .await?;
    assert_eq!(available_cpus(&fixture, &worker_a).await, 4);
    assert!(matches!(
        stage_of(kill_listener.as_ref()).await?,
        ActionStage::Completed(_)
    ));

    // 6. Worker loss (disconnect) evicts the lost worker, requeues its 4-CPU
    // action onto the surviving worker, and a reconnected worker starts at 4 CPUs.
    let now_s = MockClock::time().as_secs();
    fixture
        .workers
        .worker_keep_alive_received(&worker_a, now_s, None)
        .await?;
    fixture
        .workers
        .worker_keep_alive_received(&worker_b, now_s, None)
        .await?;

    let _disconnect_listener = submit_action(&fixture, 6, &unpinned_four, 0).await?;
    let (lost_worker, survivor, survivor_rx) = match rx_a.try_recv() {
        Ok(UpdateForWorker {
            update: Some(update_for_worker::Update::StartAction(_)),
        }) => (worker_a.clone(), worker_b.clone(), &mut rx_b),
        Err(mpsc::error::TryRecvError::Empty) => {
            drop(recv_start_action(&mut rx_b));
            (worker_b.clone(), worker_a.clone(), &mut rx_a)
        }
        other => panic!("Unexpected worker_a message: {other:?}"),
    };
    fixture.workers.worker_disconnected(&lost_worker).await?;
    fixture.inner.do_try_match_for_test().await?;
    let rescued = recv_start_action(survivor_rx);
    assert_eq!(available_cpus(&fixture, &survivor).await, 0);
    complete_with_exit_code(&fixture, &survivor, &rescued.operation_id, 0).await?;
    assert_eq!(available_cpus(&fixture, &survivor).await, 4);

    let (rejoined, mut rx_rejoined) =
        add_test_worker(&fixture, "worker-rejoined", "linux", 4).await?;
    assert_eq!(available_cpus(&fixture, &rejoined).await, 4);

    // 7. Worker loss (silence timeout past worker_timeout_s) evicts the
    // silent worker and moves its 4-CPU action to the live worker.
    let _silence_listener = submit_action(&fixture, 7, &unpinned_four, 0).await?;
    let (timed_out_worker, live_worker, live_rx) = match rx_rejoined.try_recv() {
        Ok(UpdateForWorker {
            update: Some(update_for_worker::Update::StartAction(_)),
        }) => (rejoined.clone(), survivor.clone(), survivor_rx),
        Err(mpsc::error::TryRecvError::Empty) => {
            drop(recv_start_action(survivor_rx));
            (survivor.clone(), rejoined.clone(), &mut rx_rejoined)
        }
        other => panic!("Unexpected worker message: {other:?}"),
    };
    MockClock::advance(Duration::from_secs(fixture.worker_timeout_s + 1));
    let timeout_now = MockClock::time().as_secs();
    fixture
        .workers
        .worker_keep_alive_received(&live_worker, timeout_now, None)
        .await?;
    fixture.workers.remove_timedout_workers(timeout_now).await?;
    fixture.inner.do_try_match_for_test().await?;
    let rescued_timeout = recv_start_action(live_rx);
    assert_eq!(available_cpus(&fixture, &live_worker).await, 0);
    complete_with_exit_code(&fixture, &live_worker, &rescued_timeout.operation_id, 0).await?;
    assert_eq!(available_cpus(&fixture, &live_worker).await, 4);
    assert!(
        fixture
            .workers
            .worker_snapshot()
            .await
            .iter()
            .all(|w| w.id != timed_out_worker.to_string())
    );
    Ok(())
}

#[nativelink_test]
async fn oversized_cpu_count_fails_as_unsatisfiable() -> Result<(), Error> {
    // Keep client_action_timeout_s above unsatisfiable_action_timeout_s
    // because this test advances MockClock without a client keepalive loop.
    let fixture = make_hub_fixture(Some(100_000), false, 0)?;
    let (_linux_id, mut rx_linux) = add_test_worker(&fixture, "zoologist", "linux", 3).await?;
    let (_mac_id, mut rx_mac) = add_test_worker(&fixture, "anaplian", "macos", 12).await?;

    // Linux action asks for 4 CPUs, exceeding the 3-CPU Linux worker even though
    // a 12-CPU macOS worker is connected.
    let too_big_linux =
        submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "4")], 0).await?;
    // Untagged (macOS) action asks for 16 CPUs, exceeding the 12-CPU macOS worker.
    let too_big_macos = submit_action(&fixture, 2, &[("cpu_count", "16")], 0).await?;

    assert_no_worker_msg(&mut rx_linux);
    assert_no_worker_msg(&mut rx_mac);
    assert_eq!(stage_of(too_big_linux.as_ref()).await?, ActionStage::Queued);
    assert_eq!(stage_of(too_big_macos.as_ref()).await?, ActionStage::Queued);

    MockClock::advance(Duration::from_secs(
        fixture.unsatisfiable_action_timeout_s.saturating_sub(1),
    ));
    fixture.inner.do_try_match_for_test().await?;
    assert_eq!(stage_of(too_big_linux.as_ref()).await?, ActionStage::Queued);
    assert_eq!(stage_of(too_big_macos.as_ref()).await?, ActionStage::Queued);

    MockClock::advance(Duration::from_secs(1));
    fixture.inner.do_try_match_for_test().await?;
    for listener in [too_big_linux, too_big_macos] {
        let stage = stage_of(listener.as_ref()).await?;
        let ActionStage::Completed(result) = stage else {
            panic!("Expected Completed(FailedPrecondition), got {stage:?}");
        };
        let err = result
            .error
            .expect("Expected FailedPrecondition error on unsatisfiable action");
        assert_eq!(err.code, Code::FailedPrecondition);
        let message = err.message_string();
        assert!(
            message.contains("cpu_count"),
            "Expected error to mention cpu_count, got: {message}"
        );
    }
    assert_no_worker_msg(&mut rx_linux);
    assert_no_worker_msg(&mut rx_mac);
    Ok(())
}

#[nativelink_test]
async fn os_family_default_and_routing_are_unchanged() -> Result<(), Error> {
    let fixture = make_hub_fixture(Some(100_000), false, 0)?;
    let (mac_id, mut rx_mac) = add_test_worker(&fixture, "anaplian", "macos", 4).await?;
    let (linux_id, mut rx_linux) = add_test_worker(&fixture, "headcrash", "linux", 4).await?;

    // Untagged action defaults to OSFamily=macos and cpu_count=1.
    let _untagged = submit_action(&fixture, 1, &[], 0).await?;
    let s_untagged = recv_start_action(&mut rx_mac);
    assert_no_worker_msg(&mut rx_linux);
    assert_eq!(start_property(&s_untagged, "OSFamily"), Some("macos"));
    assert_eq!(start_property(&s_untagged, "cpu_count"), Some("1"));
    complete_with_exit_code(&fixture, &mac_id, &s_untagged.operation_id, 0).await?;

    // Explicit OSFamily=macos routes to macOS with default cpu_count=1.
    let _explicit_mac = submit_action(&fixture, 2, &[("OSFamily", "macos")], 0).await?;
    let s_mac = recv_start_action(&mut rx_mac);
    assert_no_worker_msg(&mut rx_linux);
    assert_eq!(start_property(&s_mac, "OSFamily"), Some("macos"));
    assert_eq!(start_property(&s_mac, "cpu_count"), Some("1"));
    complete_with_exit_code(&fixture, &mac_id, &s_mac.operation_id, 0).await?;

    // Explicit OSFamily=linux routes to Linux with default cpu_count=1.
    let _linux = submit_action(&fixture, 3, &[("OSFamily", "linux")], 0).await?;
    let s_linux = recv_start_action(&mut rx_linux);
    assert_no_worker_msg(&mut rx_mac);
    assert_eq!(start_property(&s_linux, "OSFamily"), Some("linux"));
    assert_eq!(start_property(&s_linux, "cpu_count"), Some("1"));
    complete_with_exit_code(&fixture, &linux_id, &s_linux.operation_id, 0).await?;

    // Explicit OSFamily=linux + cpu_count=4 keeps both values.
    let _linux_four =
        submit_action(&fixture, 4, &[("OSFamily", "linux"), ("cpu_count", "4")], 0).await?;
    let s_linux_four = recv_start_action(&mut rx_linux);
    assert_no_worker_msg(&mut rx_mac);
    assert_eq!(start_property(&s_linux_four, "OSFamily"), Some("linux"));
    assert_eq!(start_property(&s_linux_four, "cpu_count"), Some("4"));
    complete_with_exit_code(&fixture, &linux_id, &s_linux_four.operation_id, 0).await?;

    // With no macOS worker connected, an untagged action stays queued while the
    // Linux worker sits idle, and an unknown OSFamily fails as unsatisfiable.
    fixture.workers.worker_disconnected(&mac_id).await?;
    let stranded_mac = submit_action(&fixture, 5, &[], 0).await?;
    let unknown_os = submit_action(&fixture, 6, &[("OSFamily", "windows")], 0).await?;
    assert_no_worker_msg(&mut rx_linux);
    assert_eq!(stage_of(stranded_mac.as_ref()).await?, ActionStage::Queued);
    assert_eq!(stage_of(unknown_os.as_ref()).await?, ActionStage::Queued);

    MockClock::advance(Duration::from_mins(5));
    fixture.inner.do_try_match_for_test().await?;
    for listener in [stranded_mac, unknown_os] {
        let stage = stage_of(listener.as_ref()).await?;
        let ActionStage::Completed(result) = stage else {
            panic!("Expected Completed(FailedPrecondition), got {stage:?}");
        };
        assert_eq!(
            result.error.map(|err| err.code),
            Some(Code::FailedPrecondition)
        );
    }
    assert_no_worker_msg(&mut rx_linux);
    Ok(())
}

#[nativelink_test]
async fn four_cpu_action_starves_without_reservation_hold_under_continuous_one_cpu_stream()
-> Result<(), Error> {
    let fixture = make_hub_fixture(Some(100_000), true, 0)?;
    let (worker_id, mut rx) = add_test_worker(&fixture, "ethicsgradient", "linux", 4).await?;

    let mut running = Vec::new();
    let mut keepalive = Vec::new();
    for idx in 1u32..=4 {
        keepalive.push(submit_action(&fixture, idx, &[("OSFamily", "linux")], 0).await?);
        running.push(recv_start_action(&mut rx).operation_id);
    }
    assert_eq!(available_cpus(&fixture, &worker_id).await, 0);

    // Enqueue a 4-CPU action first (oldest waiting action).
    let waiting_four_cpu = submit_action(
        &fixture,
        100,
        &[("OSFamily", "linux"), ("cpu_count", "4")],
        0,
    )
    .await?;
    assert_no_worker_msg(&mut rx);
    assert_eq!(
        stage_of(waiting_four_cpu.as_ref()).await?,
        ActionStage::Queued
    );

    // Without reservation_hold in hub.json5, every time one 1-CPU action ends
    // a newer 1-CPU action immediately backfills that single CPU and the older
    // 4-CPU action remains queued indefinitely.
    for round in 0u32..8 {
        MockClock::advance(Duration::from_secs(10));
        keepalive.push(submit_action(&fixture, 200 + round, &[("OSFamily", "linux")], 0).await?);
        let finished = running.remove(0);
        complete_with_exit_code(&fixture, &worker_id, &finished, 0).await?;
        let backfill = recv_start_action(&mut rx);
        assert_eq!(start_property(&backfill, "cpu_count"), Some("1"));
        running.push(backfill.operation_id);
        assert_eq!(available_cpus(&fixture, &worker_id).await, 0);
        assert_eq!(
            stage_of(waiting_four_cpu.as_ref()).await?,
            ActionStage::Queued
        );
    }

    // Once the 1-CPU stream stops and all 4 running actions finish, the 4-CPU
    // action finally dispatches.
    for op in running {
        complete_with_exit_code(&fixture, &worker_id, &op, 0).await?;
    }
    let start_four_cpu = recv_start_action(&mut rx);
    assert_eq!(start_property(&start_four_cpu, "cpu_count"), Some("4"));
    assert_eq!(available_cpus(&fixture, &worker_id).await, 0);
    drop(keepalive);
    Ok(())
}
#[nativelink_test]
async fn four_cpu_action_gets_hold_and_dispatches_under_continuous_one_cpu_stream()
-> Result<(), Error> {
    let fixture = make_hub_fixture(Some(100_000), false, 0)?;
    let (linux_id, mut rx_linux) = add_test_worker(&fixture, "ethicsgradient", "linux", 4).await?;
    let (mac_id, mut rx_mac) = add_test_worker(&fixture, "anaplian", "macos", 4).await?;

    // Pure 1-CPU traffic under load never triggers a hold.
    let mut linux_running = Vec::new();
    let mut mac_running = Vec::new();
    let mut keepalive = Vec::new();
    for idx in 1u32..=4 {
        keepalive.push(submit_action(&fixture, idx, &[("OSFamily", "linux")], 0).await?);
        linux_running.push(recv_start_action(&mut rx_linux).operation_id);
        keepalive.push(submit_action(&fixture, 10 + idx, &[], 0).await?);
        mac_running.push(recv_start_action(&mut rx_mac).operation_id);
    }
    let extra_one_cpu = submit_action(&fixture, 20, &[("OSFamily", "linux")], 0).await?;
    assert_no_worker_msg(&mut rx_linux);
    MockClock::advance(Duration::from_secs(fixture.hold_after_s + 1));
    fixture.inner.do_try_match_for_test().await?;
    assert!(fixture.inner.held_workers_for_test().await.is_empty());
    let finished_linux = linux_running.remove(0);
    complete_with_exit_code(&fixture, &linux_id, &finished_linux, 0).await?;
    let dispatched_extra = recv_start_action(&mut rx_linux);
    assert_eq!(start_property(&dispatched_extra, "cpu_count"), Some("1"));
    linux_running.push(dispatched_extra.operation_id);
    drop(extra_one_cpu);

    // Queue a 4-CPU action on both pools while both workers are full.
    let waiting_linux_four = submit_action(
        &fixture,
        100,
        &[("OSFamily", "linux"), ("cpu_count", "4")],
        0,
    )
    .await?;
    let waiting_mac_four = submit_action(&fixture, 101, &[("cpu_count", "4")], 0).await?;
    assert_no_worker_msg(&mut rx_linux);
    assert_no_worker_msg(&mut rx_mac);

    // Before hold_after_s, no worker is held.
    MockClock::advance(Duration::from_secs(fixture.hold_after_s - 1));
    fixture.inner.do_try_match_for_test().await?;
    assert!(fixture.inner.held_workers_for_test().await.is_empty());

    // Once hold_after_s passes, max_held_workers=2 lets both pools hold a worker.
    MockClock::advance(Duration::from_secs(1));
    fixture.inner.do_try_match_for_test().await?;
    let held = fixture.inner.held_workers_for_test().await;
    assert_eq!(held.len(), 2);
    assert!(held.contains(&linux_id));
    assert!(held.contains(&mac_id));

    // Continuous 1-CPU arrivals do not backfill the held workers as their
    // running 1-CPU actions finish.
    for round in 0u32..3 {
        keepalive.push(submit_action(&fixture, 200 + round, &[("OSFamily", "linux")], 0).await?);
        let op = linux_running.remove(0);
        complete_with_exit_code(&fixture, &linux_id, &op, 0).await?;
        assert_no_worker_msg(&mut rx_linux);
        assert_eq!(
            stage_of(waiting_linux_four.as_ref()).await?,
            ActionStage::Queued
        );
    }

    // Finishing the last 1-CPU action on Linux dispatches the 4-CPU action.
    let last_linux = linux_running.remove(0);
    complete_with_exit_code(&fixture, &linux_id, &last_linux, 0).await?;
    let start_linux_four = recv_start_action(&mut rx_linux);
    assert_eq!(start_property(&start_linux_four, "cpu_count"), Some("4"));
    assert_eq!(available_cpus(&fixture, &linux_id).await, 0);

    // Drain the macOS worker as well and verify its 4-CPU action dispatches.
    for op in mac_running {
        complete_with_exit_code(&fixture, &mac_id, &op, 0).await?;
        if let Ok(msg) = rx_mac.try_recv() {
            let Some(update_for_worker::Update::StartAction(start)) = msg.update else {
                panic!("Expected StartAction on macOS worker, got {msg:?}");
            };
            assert_eq!(start_property(&start, "cpu_count"), Some("4"));
            assert_eq!(available_cpus(&fixture, &mac_id).await, 0);
            break;
        }
    }
    assert_eq!(
        stage_of(waiting_mac_four.as_ref()).await?,
        ActionStage::Executing
    );
    drop(keepalive);
    Ok(())
}

#[nativelink_test]
async fn reservation_hold_releases_worker_on_expiry_cancellation_and_worker_loss()
-> Result<(), Error> {
    // 1. Expired hold returns the worker to normal 1-CPU scheduling.
    {
        let fixture = make_hub_fixture(Some(100_000), false, 0)?;
        let (worker_id, mut rx) = add_test_worker(&fixture, "headcrash", "linux", 4).await?;
        let mut running = Vec::new();
        let mut keepalive = Vec::new();
        for idx in 1u32..=4 {
            keepalive.push(submit_action(&fixture, idx, &[("OSFamily", "linux")], 0).await?);
            running.push(recv_start_action(&mut rx).operation_id);
        }
        let _four_cpu = submit_action(
            &fixture,
            10,
            &[("OSFamily", "linux"), ("cpu_count", "4")],
            0,
        )
        .await?;
        MockClock::advance(Duration::from_secs(fixture.hold_after_s));
        fixture.inner.do_try_match_for_test().await?;
        assert_eq!(
            fixture.inner.held_workers_for_test().await,
            vec![worker_id.clone()]
        );

        MockClock::advance(Duration::from_secs(fixture.max_hold_s));
        fixture.inner.do_try_match_for_test().await?;
        assert!(fixture.inner.held_workers_for_test().await.is_empty());

        let _one_cpu = submit_action(&fixture, 11, &[("OSFamily", "linux")], 0).await?;
        let finished = running.remove(0);
        complete_with_exit_code(&fixture, &worker_id, &finished, 0).await?;
        let resumed = recv_start_action(&mut rx);
        assert_eq!(start_property(&resumed, "cpu_count"), Some("1"));
        drop(keepalive);
    }

    // 2. Cancelled (client-timed-out) queued 4-CPU action releases the held worker.
    {
        let fixture = make_hub_fixture(None, false, 0)?;
        let (worker_id, mut rx) = add_test_worker(&fixture, "empiricist", "linux", 4).await?;
        let mut running = Vec::new();
        let mut keepalive = Vec::new();
        for idx in 1u32..=4 {
            keepalive.push(submit_action(&fixture, idx, &[("OSFamily", "linux")], 0).await?);
            running.push(recv_start_action(&mut rx).operation_id);
        }
        let cancelled = submit_action(
            &fixture,
            20,
            &[("OSFamily", "linux"), ("cpu_count", "4")],
            0,
        )
        .await?;
        MockClock::advance(Duration::from_secs(fixture.hold_after_s));
        fixture.inner.do_try_match_for_test().await?;
        assert_eq!(
            fixture.inner.held_workers_for_test().await,
            vec![worker_id.clone()]
        );

        // Advance past client_action_timeout_s (60 s) so the queued 4-CPU action
        // is dropped while the hold would otherwise still be active.
        MockClock::advance(Duration::from_secs(
            fixture.client_action_timeout_s - fixture.hold_after_s + 5,
        ));
        drop(
            fixture
                .inner
                .filter_operations(OperationFilter::default())
                .await?
                .collect::<Vec<_>>()
                .await,
        );
        fixture.inner.do_try_match_for_test().await?;
        assert!(fixture.inner.held_workers_for_test().await.is_empty());
        drop(cancelled);

        fixture.workers.kill_revoked_operations().await?;
        for op in running {
            drop(rx.try_recv());
            fixture
                .workers
                .update_action(
                    &worker_id,
                    &OperationId::from(op),
                    UpdateOperationType::UpdateWithError(make_err!(
                        Code::Aborted,
                        "Command was killed by scheduler"
                    )),
                )
                .await?;
        }
        let _one_cpu = submit_action(&fixture, 21, &[("OSFamily", "linux")], 0).await?;
        let resumed = recv_start_action(&mut rx);
        assert_eq!(start_property(&resumed, "cpu_count"), Some("1"));
        drop(keepalive);
    }

    // 3. Lost worker does not leave a stale hold behind.
    {
        let fixture = make_hub_fixture(Some(100_000), false, 0)?;
        let (worker_a, mut rx_a) = add_test_worker(&fixture, "worker-a", "linux", 4).await?;
        let mut keepalive = Vec::new();
        for idx in 1u32..=4 {
            keepalive.push(submit_action(&fixture, idx, &[("OSFamily", "linux")], 0).await?);
            drop(recv_start_action(&mut rx_a));
        }
        let _four_cpu = submit_action(
            &fixture,
            30,
            &[("OSFamily", "linux"), ("cpu_count", "4")],
            0,
        )
        .await?;
        MockClock::advance(Duration::from_secs(fixture.hold_after_s));
        fixture.inner.do_try_match_for_test().await?;
        assert_eq!(
            fixture.inner.held_workers_for_test().await,
            vec![worker_a.clone()]
        );

        fixture.workers.worker_disconnected(&worker_a).await?;
        assert!(fixture.inner.held_workers_for_test().await.is_empty());
        drop(keepalive);
    }

    Ok(())
}

#[nativelink_test]
async fn mono_config_keeps_every_action_off_spot_workers() -> Result<(), Error> {
    let modifier_spec = load_hub_modifier_spec()?;
    let SchedulerSpec::Simple(simple_spec) = *modifier_spec.scheduler else {
        return Err(make_err!(
            Code::Internal,
            "Expected property_modifier to wrap a simple scheduler"
        ));
    };
    let spillover = simple_spec
        .spot_spillover
        .err_tip(|| "Expected MAIN_SCHEDULER to configure spot_spillover")?;
    assert!(!spillover.enabled);
    let [spot_alpha, spot_bravo] = spillover.spot_hosts.as_slice() else {
        return Err(make_err!(
            Code::InvalidArgument,
            "Expected spot_spillover.spot_hosts to contain exactly two hosts, got {:?}",
            spillover.spot_hosts
        ));
    };
    if spot_alpha == spot_bravo {
        return Err(make_err!(
            Code::InvalidArgument,
            "Expected spot_spillover.spot_hosts to contain two distinct hosts, got {:?}",
            spillover.spot_hosts
        ));
    }

    let fixture = make_hub_fixture(Some(100_000), false, 0)?;
    assert!(!fixture.workers.spot_spillover_enabled().await);
    let (_linux_id, mut rx_linux) = add_test_worker(&fixture, "headcrash", "linux", 1).await?;
    let (_mac_id, mut rx_mac) = add_test_worker(&fixture, "anaplian", "macos", 1).await?;
    let (_alpha_id, mut rx_alpha) = add_spot_worker(&fixture, spot_alpha, 1).await?;
    let (_bravo_id, mut rx_bravo) = add_spot_worker(&fixture, spot_bravo, 1).await?;

    // These two fill the static workers for the rest of the test.
    let _untagged = submit_action(&fixture, 1, &[], 0).await?;
    let start_mac = recv_start_action(&mut rx_mac);
    assert_eq!(start_property(&start_mac, "OSFamily"), Some("macos"));
    let _linux = submit_action(&fixture, 2, &[("OSFamily", "linux")], 0).await?;
    let start_linux = recv_start_action(&mut rx_linux);
    assert_eq!(start_property(&start_linux, "OSFamily"), Some("linux"));

    // Release one host from quarantine, so only the switch holds it back.
    fixture
        .workers
        .set_spot_worker_quarantine(spot_alpha, false)
        .await?;
    assert!(!fixture.workers.is_spot_worker_quarantined(spot_alpha).await);
    assert!(fixture.workers.is_spot_worker_quarantined(spot_bravo).await);

    let eligible = submit_action(
        &fixture,
        3,
        &[("OSFamily", "linux"), ("spot_eligible", "1")],
        0,
    )
    .await?;
    let ordinary = submit_action(&fixture, 4, &[("OSFamily", "linux")], 0).await?;
    let eligible_on_alpha = submit_action(
        &fixture,
        5,
        &[
            ("OSFamily", "linux"),
            ("spot_eligible", "1"),
            ("worker-host", spot_alpha.as_str()),
        ],
        0,
    )
    .await?;
    let ordinary_on_bravo = submit_action(
        &fixture,
        6,
        &[("OSFamily", "linux"), ("worker-host", spot_bravo.as_str())],
        0,
    )
    .await?;
    for listener in [&eligible, &ordinary, &eligible_on_alpha, &ordinary_on_bravo] {
        assert_eq!(stage_of(listener.as_ref()).await?, ActionStage::Queued);
    }
    assert_no_worker_msg(&mut rx_alpha);
    assert_no_worker_msg(&mut rx_bravo);

    // Control: with the switch on, the released host takes eligible work, and
    // the quarantined host still gets none.
    fixture.workers.set_spot_spillover_enabled(true).await?;
    fixture.inner.do_try_match_for_test().await?;
    let start_alpha = recv_start_action(&mut rx_alpha);
    assert_eq!(start_property(&start_alpha, "OSFamily"), Some("linux"));
    assert_no_worker_msg(&mut rx_bravo);
    for listener in [&ordinary, &ordinary_on_bravo] {
        assert_eq!(stage_of(listener.as_ref()).await?, ActionStage::Queued);
    }
    Ok(())
}

const LINUX: &[(&str, &str)] = &[("OSFamily", "linux")];

#[nativelink_test]
async fn joining_a_queued_action_raises_its_priority() -> Result<(), Error> {
    let fixture = make_hub_fixture(Some(100_000), false, 0)?;
    let (worker_id, mut rx) = add_test_worker(&fixture, "ethicsgradient", "linux", 1).await?;
    let _blocker = submit_action(&fixture, 1, LINUX, 0).await?;
    let mut running = recv_start_action(&mut rx).operation_id;

    MockClock::advance(Duration::from_secs(1));
    let a_queued_ms = mock_now_ms();
    let _a = submit_action(&fixture, 2, LINUX, 0).await?;
    MockClock::advance(Duration::from_secs(1));
    let b_queued_ms = mock_now_ms();
    let _b = submit_action(&fixture, 3, LINUX, 10).await?;
    assert_eq!(
        queued_order(&fixture).await?,
        [(10, b_queued_ms), (0, a_queued_ms)]
    );

    MockClock::advance(Duration::from_secs(1));
    let raised = submit_action(&fixture, 2, LINUX, 20).await?;
    // A lower priority join does not bring it back down, and neither does the
    // high priority requester going away.
    let _lower = submit_action(&fixture, 2, LINUX, 5).await?;
    drop(raised);
    assert_eq!(
        queued_order(&fixture).await?,
        [(20, a_queued_ms), (10, b_queued_ms)]
    );

    for expected in [2, 3] {
        complete_with_exit_code(&fixture, &worker_id, &running, 0).await?;
        let start = recv_start_action(&mut rx);
        assert_eq!(start_digest_id(&start), expected);
        running = start.operation_id;
    }
    complete_with_exit_code(&fixture, &worker_id, &running, 0).await?;
    assert_no_worker_msg(&mut rx);
    Ok(())
}

#[nativelink_test]
async fn joining_a_running_action_changes_nothing() -> Result<(), Error> {
    let fixture = make_hub_fixture(Some(100_000), false, 0)?;
    let (_worker_id, mut rx) = add_test_worker(&fixture, "ethicsgradient", "linux", 1).await?;
    let running = submit_action(&fixture, 1, LINUX, 0).await?;
    let _start = recv_start_action(&mut rx);
    MockClock::advance(Duration::from_secs(1));
    let queued_ms = mock_now_ms();
    let _queued = submit_action(&fixture, 2, LINUX, 10).await?;

    let joined = submit_action(&fixture, 1, LINUX, 20).await?;
    assert_no_worker_msg(&mut rx);
    assert_eq!(stage_of(running.as_ref()).await?, ActionStage::Executing);
    assert_eq!(stage_of(joined.as_ref()).await?, ActionStage::Executing);
    assert_eq!(joined.as_action_info().await?.0.priority, 0);
    assert_eq!(queued_order(&fixture).await?, [(10, queued_ms)]);
    Ok(())
}

/// Queues one priority 0 action behind a busy slot, then a priority 20 action
/// every 10 s. Returns how long the first waited, if it was dispatched within
/// ten minutes.
async fn wait_behind_priority_stream(max_priority_bypass_s: u64) -> Result<Option<u64>, Error> {
    let fixture = make_hub_fixture(Some(100_000), false, max_priority_bypass_s)?;
    let (worker_id, mut rx) = add_test_worker(&fixture, "ethicsgradient", "linux", 1).await?;
    let _blocker = submit_action(&fixture, 1, LINUX, 20).await?;
    let mut running = recv_start_action(&mut rx).operation_id;
    let low_queued_ms = mock_now_ms();
    let _low = submit_action(&fixture, 2, LINUX, 0).await?;

    let mut keepalive = Vec::new();
    let mut waited = None;
    for round in 0u32..60 {
        MockClock::advance(Duration::from_secs(10));
        let waited_s = (mock_now_ms() - low_queued_ms) / 1000;
        let high_queued_ms = mock_now_ms();
        keepalive.push(submit_action(&fixture, 100 + round, LINUX, 20).await?);

        // The admin listing is in the order the matcher is about to use.
        let low = (0, low_queued_ms);
        let high = (20, high_queued_ms);
        let overdue = max_priority_bypass_s > 0 && waited_s >= max_priority_bypass_s;
        let expected = if overdue { [low, high] } else { [high, low] };
        assert_eq!(queued_order(&fixture).await?, expected);

        complete_with_exit_code(&fixture, &worker_id, &running, 0).await?;
        let start = recv_start_action(&mut rx);
        if start_digest_id(&start) == 2 {
            waited = Some(waited_s);
            break;
        }
        running = start.operation_id;
    }
    drop(keepalive);
    Ok(waited)
}

#[nativelink_test]
async fn priority_bypass_bound_dispatches_a_low_priority_action() -> Result<(), Error> {
    assert_eq!(wait_behind_priority_stream(300).await?, Some(300));
    Ok(())
}

#[nativelink_test]
async fn without_a_bypass_bound_priority_order_is_strict() -> Result<(), Error> {
    assert_eq!(wait_behind_priority_stream(0).await?, None);
    Ok(())
}
