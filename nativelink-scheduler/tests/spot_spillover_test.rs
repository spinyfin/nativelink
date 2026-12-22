// Copyright 2026 Trace Machina, Inc. All rights reserved.
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License.
// See LICENSE file for details.

//! Scheduler tests for opt-in Linux test-only Spot spillover:
//! - local-before-Spot tier preference when local capacity is available or returns,
//! - strict within-tier LRU rotation across both local and Spot tiers,
//! - explicit quarantine blocking ordinary spillover while admitting only exact
//!   host-pinned eligible Linux test probes, plus release and `quarantine_on_connect`,
//! - runtime off switch safely excluding Spot workers (including probes),
//! - fail-closed rejection of ambiguous or prefix-only Spot configurations,
//! - unchanged behavior for existing configurations without `spot_spillover`, and
//! - Spot worker loss/timeout requeue onto available local or surviving Spot capacity.

use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use mock_instant::thread_local::MockClock;
use nativelink_config::schedulers::{
    MemoryEscalationSpec, PropertyType, ReservationHoldSpec, SchedulerSpec, SimpleSpec,
    SpotSpilloverSpec, WorkerAllocationStrategy,
};
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_macro::nativelink_test;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ActionResourceUsage, Reservation, ResourceOutcome, StartExecute, UpdateForWorker,
    update_for_worker,
};
use nativelink_scheduler::admin::queued_demand;
use nativelink_scheduler::api_worker_scheduler::DispatchPause;
use nativelink_scheduler::default_scheduler_factory::{
    memory_awaited_action_db_factory, scheduler_factory,
};
use nativelink_scheduler::simple_scheduler::SimpleScheduler;
use nativelink_scheduler::worker::Worker;
use nativelink_scheduler::worker_scheduler::WorkerScheduler;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::action_messages::{
    ActionInfo, ActionResult, ActionStage, ActionUniqueKey, ActionUniqueQualifier, OperationId,
    WorkerId,
};
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::DigestHasherFunc;
use nativelink_util::instant_wrapper::MockInstantWrapped;
use nativelink_util::operation_state_manager::{
    ActionStateResult, ClientStateManager, UpdateOperationType,
};
use pretty_assertions::assert_eq;
use tokio::sync::{Notify, mpsc};

const BASE_TIME_S: u64 = 20_000;

struct SpilloverFixture {
    scheduler: Arc<SimpleScheduler>,
    workers: Arc<dyn WorkerScheduler>,
}

fn spillover_supported_properties() -> HashMap<String, PropertyType> {
    HashMap::from([
        ("cpu_count".to_string(), PropertyType::Minimum),
        ("OSFamily".to_string(), PropertyType::Exact),
        ("local_only".to_string(), PropertyType::Exact),
        ("worker_tier".to_string(), PropertyType::Exact),
        ("worker-host".to_string(), PropertyType::Exact),
    ])
}

fn make_spillover_fixture(spot_spillover: Option<SpotSpilloverSpec>) -> SpilloverFixture {
    make_spillover_fixture_with(spot_spillover, |_| {})
}

fn make_spillover_fixture_with(
    spot_spillover: Option<SpotSpilloverSpec>,
    mutate: impl FnOnce(&mut SimpleSpec),
) -> SpilloverFixture {
    MockClock::set_time(Duration::from_secs(BASE_TIME_S));
    let mut spec = SimpleSpec {
        supported_platform_properties: Some(spillover_supported_properties()),
        allocation_strategy: WorkerAllocationStrategy::LeastRecentlyUsed,
        client_action_timeout_s: 100_000,
        worker_timeout_s: 30,
        max_job_retries: 2,
        max_worker_loss_retries: 6,
        unsatisfiable_action_timeout_s: 300,
        spot_spillover,
        ..SimpleSpec::default()
    };
    mutate(&mut spec);
    let task_change_notify = Arc::new(Notify::new());
    let (scheduler, workers) = SimpleScheduler::new_with_callback(
        &spec,
        memory_awaited_action_db_factory(300, &task_change_notify, MockInstantWrapped::default),
        || async {},
        task_change_notify,
        MockInstantWrapped::default,
        None,
    );
    SpilloverFixture { scheduler, workers }
}

async fn register_worker_raw(
    fixture: &SpilloverFixture,
    worker_id_str: &str,
    raw_props: &[(&str, &str)],
    slots: u64,
) -> Result<(WorkerId, mpsc::Receiver<UpdateForWorker>), Error> {
    let worker_id = WorkerId(worker_id_str.to_string());
    let props_map: HashMap<String, String> = raw_props
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    let props = fixture
        .workers
        .get_platform_property_manager()
        .make_platform_properties(props_map)?;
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

async fn add_local_linux_worker(
    fixture: &SpilloverFixture,
    host: &str,
    slots: u64,
) -> Result<(WorkerId, mpsc::Receiver<UpdateForWorker>), Error> {
    let slots_s = slots.to_string();
    register_worker_raw(
        fixture,
        &format!("{host}-uuid"),
        &[
            ("cpu_count", &slots_s),
            ("OSFamily", "linux"),
            ("worker_tier", "local"),
            ("local_only", "1"),
            ("worker-host", host),
        ],
        slots,
    )
    .await
}

async fn add_spot_linux_worker(
    fixture: &SpilloverFixture,
    host: &str,
    slots: u64,
) -> Result<(WorkerId, mpsc::Receiver<UpdateForWorker>), Error> {
    let slots_s = slots.to_string();
    register_worker_raw(
        fixture,
        &format!("{host}-uuid"),
        &[
            ("cpu_count", &slots_s),
            ("OSFamily", "linux"),
            ("worker_tier", "spot"),
            ("worker-host", host),
        ],
        slots,
    )
    .await
}

async fn submit_action(
    fixture: &SpilloverFixture,
    digest_id: u32,
    properties: &[(&str, &str)],
) -> Result<Box<dyn ActionStateResult>, Error> {
    MockClock::advance(Duration::from_millis(1));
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
        priority: 0,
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
    fixture.scheduler.do_try_match_for_test().await?;
    Ok(listener)
}

fn recv_start(rx: &mut mpsc::Receiver<UpdateForWorker>) -> StartExecute {
    let msg = rx
        .try_recv()
        .expect("Expected worker to receive StartAction");
    let Some(update_for_worker::Update::StartAction(start)) = msg.update else {
        panic!("Expected StartAction, got {msg:?}");
    };
    start
}

fn assert_empty(rx: &mut mpsc::Receiver<UpdateForWorker>) {
    assert_eq!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty));
}

async fn complete_ok(
    fixture: &SpilloverFixture,
    worker_id: &WorkerId,
    operation_id: &str,
) -> Result<(), Error> {
    fixture
        .workers
        .update_action(
            worker_id,
            &OperationId::from(operation_id.to_string()),
            UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(ActionResult {
                exit_code: 0,
                ..ActionResult::default()
            })),
        )
        .await?;
    fixture.scheduler.do_try_match_for_test().await
}

async fn stage_of(listener: &dyn ActionStateResult) -> Result<ActionStage, Error> {
    Ok(listener.as_state().await?.0.stage.clone())
}

#[nativelink_test]
async fn available_locals_take_linux_tests_even_when_spot_registered_first() -> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string(), "az-spot-2".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));

    // Register Spot workers FIRST so they sit at the LRU tail (oldest unused)
    // of the global worker LruCache.
    let (_spot1, mut rx_spot1) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    let (_spot2, mut rx_spot2) = add_spot_linux_worker(&fixture, "az-spot-2", 4).await?;
    let (local1, mut rx_local1) = add_local_linux_worker(&fixture, "linux-local-1", 2).await?;
    let (local2, mut rx_local2) = add_local_linux_worker(&fixture, "linux-local-2", 2).await?;

    // Run 6 sequential eligible Linux tests (completing each so local always
    // has room): Spot must receive zero dispatches.
    for idx in 1u32..=6 {
        let listener = submit_action(
            &fixture,
            idx,
            &[
                ("OSFamily", "linux"),
                ("cpu_count", "1"),
                ("spot_eligible", "1"),
            ],
        )
        .await?;
        assert_empty(&mut rx_spot1);
        assert_empty(&mut rx_spot2);
        let (expected_worker, expected_rx) = if idx % 2 == 1 {
            (&local1, &mut rx_local1)
        } else {
            (&local2, &mut rx_local2)
        };
        let start = recv_start(expected_rx);
        complete_ok(&fixture, expected_worker, &start.operation_id).await?;
        assert!(matches!(
            stage_of(listener.as_ref()).await?,
            ActionStage::Completed(_)
        ));
    }
    Ok(())
}

#[nativelink_test]
async fn saturated_locals_spill_only_eligible_tests_and_return_to_local_when_freed()
-> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string(), "az-spot-2".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));

    let (spot1, mut rx_spot1) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    let (local1, mut rx_local1) = add_local_linux_worker(&fixture, "linux-local-1", 2).await?;

    // Fill both CPUs on linux-local-1 with a 2-CPU compile.
    let _compile_fill =
        submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "2")]).await?;
    let local_fill_start = recv_start(&mut rx_local1);
    assert_empty(&mut rx_spot1);

    // A second compile (no spot_eligible) must stay queued even though az-spot-1
    // has 4 idle CPUs, and its demand entry carries local_only=1.
    let waiting_compile =
        submit_action(&fixture, 2, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    assert_empty(&mut rx_spot1);
    assert_eq!(
        stage_of(waiting_compile.as_ref()).await?,
        ActionStage::Queued
    );
    let demand = queued_demand(fixture.scheduler.as_ref()).await?;
    assert_eq!(demand.len(), 1);
    assert_eq!(
        demand[0].platform_properties.get("local_only"),
        Some(&"1".to_string())
    );

    // An eligible Linux test spills over immediately onto az-spot-1.
    let _spill_test = submit_action(
        &fixture,
        3,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let spot_start = recv_start(&mut rx_spot1);
    complete_ok(&fixture, &spot1, &spot_start.operation_id).await?;

    // Freeing the 2-CPU compile on linux-local-1 dispatches the waiting 1-CPU
    // compile onto linux-local-1 (leaving 1 CPU free on linux-local-1).
    complete_ok(&fixture, &local1, &local_fill_start.operation_id).await?;
    let compile_start = recv_start(&mut rx_local1);
    assert_empty(&mut rx_spot1);

    // The next 1-CPU eligible Linux test returns to linux-local-1 (using its
    // remaining 1 CPU) rather than spilling to the idle 4-CPU az-spot-1.
    let _return_test = submit_action(
        &fixture,
        4,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let returned_start = recv_start(&mut rx_local1);
    assert_empty(&mut rx_spot1);

    // A 2-CPU eligible Linux test does not fit on linux-local-1 (0 CPUs left),
    // so it spills to az-spot-1; once both 1-CPU actions on linux-local-1 end,
    // another 2-CPU Linux test returns to linux-local-1.
    let _two_cpu_spill = submit_action(
        &fixture,
        5,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "2"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let two_cpu_spot = recv_start(&mut rx_spot1);
    complete_ok(&fixture, &spot1, &two_cpu_spot.operation_id).await?;

    complete_ok(&fixture, &local1, &compile_start.operation_id).await?;
    complete_ok(&fixture, &local1, &returned_start.operation_id).await?;

    let _two_cpu_local = submit_action(
        &fixture,
        6,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "2"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    drop(recv_start(&mut rx_local1));
    assert_empty(&mut rx_spot1);
    Ok(())
}

#[nativelink_test]
async fn tier_fairness_preserves_lru_order_within_local_and_spot_tiers() -> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string(), "az-spot-2".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));

    let (local1, mut rx_local1) = add_local_linux_worker(&fixture, "linux-local-1", 2).await?;
    let (local2, mut rx_local2) = add_local_linux_worker(&fixture, "linux-local-2", 2).await?;
    let (_spot1, mut rx_spot1) = add_spot_linux_worker(&fixture, "az-spot-1", 2).await?;
    let (_spot2, mut rx_spot2) = add_spot_linux_worker(&fixture, "az-spot-2", 2).await?;

    let test_props = [
        ("OSFamily", "linux"),
        ("cpu_count", "1"),
        ("spot_eligible", "1"),
    ];
    let mut keepalive = Vec::new();

    // First 4 dispatches rotate LRU across local tier: local1, local2, local1, local2.
    keepalive.push(submit_action(&fixture, 1, &test_props).await?);
    let l1_a = recv_start(&mut rx_local1);
    assert_empty(&mut rx_local2);
    assert_empty(&mut rx_spot1);

    keepalive.push(submit_action(&fixture, 2, &test_props).await?);
    let l2_a = recv_start(&mut rx_local2);
    assert_empty(&mut rx_local1);

    keepalive.push(submit_action(&fixture, 3, &test_props).await?);
    let _l1_b = recv_start(&mut rx_local1);
    assert_empty(&mut rx_local2);

    keepalive.push(submit_action(&fixture, 4, &test_props).await?);
    let _l2_b = recv_start(&mut rx_local2);
    assert_empty(&mut rx_spot1);
    assert_empty(&mut rx_spot2);

    // Locals are now saturated; next 4 dispatches rotate LRU across Spot tier:
    // spot1, spot2, spot1, spot2.
    keepalive.push(submit_action(&fixture, 5, &test_props).await?);
    let _s1_a = recv_start(&mut rx_spot1);
    assert_empty(&mut rx_spot2);

    keepalive.push(submit_action(&fixture, 6, &test_props).await?);
    let _s2_a = recv_start(&mut rx_spot2);
    assert_empty(&mut rx_spot1);

    keepalive.push(submit_action(&fixture, 7, &test_props).await?);
    let _s1_b = recv_start(&mut rx_spot1);
    assert_empty(&mut rx_spot2);

    keepalive.push(submit_action(&fixture, 8, &test_props).await?);
    let _s2_b = recv_start(&mut rx_spot2);

    // Free one slot on local1 first, then one slot on local2: complete_action
    // touches local1 then local2, so local1 is once again the LRU local worker.
    complete_ok(&fixture, &local1, &l1_a.operation_id).await?;
    complete_ok(&fixture, &local2, &l2_a.operation_id).await?;

    keepalive.push(submit_action(&fixture, 9, &test_props).await?);
    drop(recv_start(&mut rx_local1));
    assert_empty(&mut rx_local2);

    keepalive.push(submit_action(&fixture, 10, &test_props).await?);
    drop(recv_start(&mut rx_local2));
    assert_eq!(keepalive.len(), 10);
    Ok(())
}

#[nativelink_test]
async fn quarantine_blocks_ordinary_work_admits_only_exact_host_probe_and_releases()
-> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string(), "az-spot-2".to_string()],
        quarantined_hosts: vec!["az-spot-1".to_string()],
        quarantine_on_connect: true,
    }));

    let (local1, mut rx_local1) = add_local_linux_worker(&fixture, "linux-local-1", 1).await?;
    let (spot1, mut rx_spot1) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    // `quarantine_on_connect` automatically quarantines az-spot-2 on initial connect.
    let (spot2, mut rx_spot2) = add_spot_linux_worker(&fixture, "az-spot-2", 4).await?;
    assert!(
        fixture
            .workers
            .is_spot_worker_quarantined("az-spot-1")
            .await
    );
    assert!(
        fixture
            .workers
            .is_spot_worker_quarantined("az-spot-2")
            .await
    );

    let snapshot = fixture.workers.worker_snapshot().await;
    for spot_id in [&spot1, &spot2] {
        let row = snapshot
            .iter()
            .find(|w| w.id == spot_id.to_string())
            .expect("Spot worker present in snapshot");
        assert!(row.is_quarantined);
    }

    // Saturate the sole local worker.
    let _busy_local =
        submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    let busy_local_start = recv_start(&mut rx_local1);

    // Ordinary unpinned eligible Linux test must NOT dispatch to quarantined Spot.
    let waiting_overflow = submit_action(
        &fixture,
        2,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    assert_empty(&mut rx_spot1);
    assert_empty(&mut rx_spot2);
    assert_eq!(
        stage_of(waiting_overflow.as_ref()).await?,
        ActionStage::Queued
    );

    // Non-test action explicitly pinned to az-spot-1 must NEVER reach az-spot-1.
    let bad_compile_pin = submit_action(
        &fixture,
        3,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("worker-host", "az-spot-1"),
        ],
    )
    .await?;
    assert_empty(&mut rx_spot1);
    assert_eq!(
        stage_of(bad_compile_pin.as_ref()).await?,
        ActionStage::Queued
    );

    // Exact host-pinned eligible Linux test probe for az-spot-1 runs ONLY on az-spot-1.
    let probe_spot1 = submit_action(
        &fixture,
        4,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
            ("worker-host", "az-spot-1"),
        ],
    )
    .await?;
    assert_empty(&mut rx_spot2);
    let probe_start = recv_start(&mut rx_spot1);
    assert_eq!(
        stage_of(probe_spot1.as_ref()).await?,
        ActionStage::Executing
    );
    complete_ok(&fixture, &spot1, &probe_start.operation_id).await?;

    // Release az-spot-1 from quarantine: the waiting overflow Linux test now
    // dispatches to az-spot-1 while az-spot-2 remains quarantined and the
    // non-test compile pin remains blocked.
    fixture
        .workers
        .set_spot_worker_quarantine("az-spot-1", false)
        .await?;
    assert!(
        !fixture
            .workers
            .is_spot_worker_quarantined("az-spot-1")
            .await
    );
    fixture.scheduler.do_try_match_for_test().await?;

    let overflow_start = recv_start(&mut rx_spot1);
    assert_empty(&mut rx_spot2);
    assert_eq!(
        stage_of(waiting_overflow.as_ref()).await?,
        ActionStage::Executing
    );
    assert_eq!(
        stage_of(bad_compile_pin.as_ref()).await?,
        ActionStage::Queued
    );
    complete_ok(&fixture, &spot1, &overflow_start.operation_id).await?;

    // If az-spot-1 disconnects (Spot preemption) and a replacement VM connects
    // under the same `az-spot-1` identity, `quarantine_on_connect` re-quarantines
    // it automatically until probed again.
    fixture.workers.worker_disconnected(&spot1).await?;
    let (_spot1_rejoined, mut rx_spot1_rejoined) =
        add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    assert!(
        fixture
            .workers
            .is_spot_worker_quarantined("az-spot-1")
            .await
    );

    let post_reconnect_test = submit_action(
        &fixture,
        5,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    assert_empty(&mut rx_spot1_rejoined);
    assert_eq!(
        stage_of(post_reconnect_test.as_ref()).await?,
        ActionStage::Queued
    );

    // Freeing local1 drains the waiting unpinned test onto local1.
    complete_ok(&fixture, &local1, &busy_local_start.operation_id).await?;
    drop(recv_start(&mut rx_local1));
    assert_empty(&mut rx_spot1_rejoined);
    Ok(())
}

#[nativelink_test]
async fn runtime_off_switch_excludes_spot_when_disabled_and_wakes_on_enable() -> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: false,
        spot_hosts: vec!["az-spot-1".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));
    assert!(!fixture.workers.spot_spillover_enabled().await);

    let (local1, mut rx_local1) = add_local_linux_worker(&fixture, "linux-local-1", 1).await?;
    let (spot1, mut rx_spot1) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;

    // Saturate local1.
    let _local_busy =
        submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    let local_busy_start = recv_start(&mut rx_local1);

    // With the off switch disabled, neither overflow Linux tests nor exact
    // host-pinned Spot probes may reach az-spot-1.
    let queued_test = submit_action(
        &fixture,
        2,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let queued_probe = submit_action(
        &fixture,
        3,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
            ("worker-host", "az-spot-1"),
        ],
    )
    .await?;
    assert_empty(&mut rx_spot1);
    assert_eq!(stage_of(queued_test.as_ref()).await?, ActionStage::Queued);
    assert_eq!(stage_of(queued_probe.as_ref()).await?, ActionStage::Queued);

    // Flip spillover ON live: both queued eligible Linux tests now dispatch to az-spot-1.
    fixture.workers.set_spot_spillover_enabled(true).await?;
    assert!(fixture.workers.spot_spillover_enabled().await);
    fixture.scheduler.do_try_match_for_test().await?;
    let s1 = recv_start(&mut rx_spot1);
    let s2 = recv_start(&mut rx_spot1);
    complete_ok(&fixture, &spot1, &s1.operation_id).await?;
    complete_ok(&fixture, &spot1, &s2.operation_id).await?;

    // Flip spillover OFF live: new overflow tests stay queued for local1.
    fixture.workers.set_spot_spillover_enabled(false).await?;
    assert!(!fixture.workers.spot_spillover_enabled().await);
    let after_off = submit_action(
        &fixture,
        4,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    assert_empty(&mut rx_spot1);
    assert_eq!(stage_of(after_off.as_ref()).await?, ActionStage::Queued);

    complete_ok(&fixture, &local1, &local_busy_start.operation_id).await?;
    drop(recv_start(&mut rx_local1));
    assert_empty(&mut rx_spot1);
    Ok(())
}

#[nativelink_test]
async fn ambiguous_and_prefix_only_spot_configurations_fail_closed() -> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string(), "az-spot-2".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));

    // 1. Prefix-only `az-spot-1-prefix` without `worker_tier` is rejected.
    let err = register_worker_raw(
        &fixture,
        "az-spot-1-prefix",
        &[
            ("cpu_count", "4"),
            ("OSFamily", "linux"),
            ("worker-host", "az-spot-1"),
        ],
        4,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);

    // 2. Configured Spot host claiming `worker_tier=local` is rejected.
    let err = register_worker_raw(
        &fixture,
        "az-spot-1-wrong-tier",
        &[
            ("cpu_count", "4"),
            ("OSFamily", "linux"),
            ("worker_tier", "local"),
            ("local_only", "1"),
            ("worker-host", "az-spot-1"),
        ],
        4,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);

    // 3. Unlisted `az-spot-3` host (matching `az-spot-` prefix!) with `worker_tier=spot` is rejected.
    let err = register_worker_raw(
        &fixture,
        "az-spot-3-unlisted",
        &[
            ("cpu_count", "4"),
            ("OSFamily", "linux"),
            ("worker_tier", "spot"),
            ("worker-host", "az-spot-3"),
        ],
        4,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);

    // 4. Spot worker without `worker-host` is rejected even if worker_id starts with `az-spot-1`.
    let err = register_worker_raw(
        &fixture,
        "az-spot-1-no-host-prop",
        &[
            ("cpu_count", "4"),
            ("OSFamily", "linux"),
            ("worker_tier", "spot"),
        ],
        4,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);

    // 5. Spot worker declaring `local_only=1` (or `local_only=0`) is rejected.
    for local_only in ["1", "0"] {
        let err = register_worker_raw(
            &fixture,
            "az-spot-1-with-local-only",
            &[
                ("cpu_count", "4"),
                ("OSFamily", "linux"),
                ("worker_tier", "spot"),
                ("local_only", local_only),
                ("worker-host", "az-spot-1"),
            ],
            4,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, Code::InvalidArgument);
    }

    // 6. Spot worker declaring non-Linux OSFamily is rejected.
    let err = register_worker_raw(
        &fixture,
        "az-spot-1-macos",
        &[
            ("cpu_count", "4"),
            ("OSFamily", "macos"),
            ("worker_tier", "spot"),
            ("worker-host", "az-spot-1"),
        ],
        4,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);

    // 7. Static local worker missing `local_only=1` is rejected.
    let err = register_worker_raw(
        &fixture,
        "local-missing-local-only",
        &[
            ("cpu_count", "4"),
            ("OSFamily", "linux"),
            ("worker_tier", "local"),
            ("worker-host", "linux-local-1"),
        ],
        4,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);

    // 8. Worker advertising scheduler-internal `spot_eligible` is rejected.
    let err = register_worker_raw(
        &fixture,
        "worker-with-spot-eligible",
        &[
            ("cpu_count", "4"),
            ("OSFamily", "linux"),
            ("worker_tier", "local"),
            ("local_only", "1"),
            ("spot_eligible", "1"),
            ("worker-host", "linux-local-1"),
        ],
        4,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);

    // 9. Quarantine API rejects unknown / prefix-only hostnames.
    assert_eq!(
        fixture
            .workers
            .set_spot_worker_quarantine("az-spot-3", true)
            .await
            .unwrap_err()
            .code,
        Code::InvalidArgument
    );

    // 10. A static worker whose hostname happens to start with `az-spot-` (not
    // in `spot_hosts`) and declares `worker_tier=local` + `local_only=1` is
    // classified strictly by explicit tier + identity as a Local worker.
    let (_static_prefixed, mut rx_static_prefixed) =
        add_local_linux_worker(&fixture, "az-spot-lab-static", 2).await?;
    let _compile = submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    drop(recv_start(&mut rx_static_prefixed));

    // 11. Factory validation rejects ambiguous SpotSpilloverSpecs at startup.
    let store_manager = StoreManager::new();
    let bad_specs = [
        // Missing local_only: exact
        SimpleSpec {
            supported_platform_properties: Some(HashMap::from([
                ("cpu_count".to_string(), PropertyType::Minimum),
                ("OSFamily".to_string(), PropertyType::Exact),
            ])),
            spot_spillover: Some(SpotSpilloverSpec {
                enabled: true,
                spot_hosts: vec!["az-spot-1".to_string()],
                ..Default::default()
            }),
            ..SimpleSpec::default()
        },
        // Enabled with empty spot_hosts
        SimpleSpec {
            supported_platform_properties: Some(spillover_supported_properties()),
            spot_spillover: Some(SpotSpilloverSpec {
                enabled: true,
                spot_hosts: Vec::new(),
                ..Default::default()
            }),
            ..SimpleSpec::default()
        },
        // Quarantined host not in spot_hosts
        SimpleSpec {
            supported_platform_properties: Some(spillover_supported_properties()),
            spot_spillover: Some(SpotSpilloverSpec {
                enabled: false,
                spot_hosts: vec!["az-spot-1".to_string()],
                quarantined_hosts: vec!["az-spot-9".to_string()],
                ..Default::default()
            }),
            ..SimpleSpec::default()
        },
        // `worker-host` weakened to Ignore
        SimpleSpec {
            supported_platform_properties: Some(HashMap::from([
                ("cpu_count".to_string(), PropertyType::Minimum),
                ("OSFamily".to_string(), PropertyType::Exact),
                ("local_only".to_string(), PropertyType::Exact),
                ("worker-host".to_string(), PropertyType::Ignore),
            ])),
            spot_spillover: Some(SpotSpilloverSpec {
                enabled: false,
                spot_hosts: vec!["az-spot-1".to_string()],
                ..Default::default()
            }),
            ..SimpleSpec::default()
        },
        // `worker-host` omitted from supported_platform_properties
        SimpleSpec {
            supported_platform_properties: Some(HashMap::from([
                ("cpu_count".to_string(), PropertyType::Minimum),
                ("OSFamily".to_string(), PropertyType::Exact),
                ("local_only".to_string(), PropertyType::Exact),
                ("worker_tier".to_string(), PropertyType::Exact),
            ])),
            spot_spillover: Some(SpotSpilloverSpec {
                enabled: false,
                spot_hosts: vec!["az-spot-1".to_string()],
                ..Default::default()
            }),
            ..SimpleSpec::default()
        },
    ];
    for bad in bad_specs {
        let Err(err) = scheduler_factory(&SchedulerSpec::Simple(bad), &store_manager, None).await
        else {
            panic!("Expected ambiguous SpotSpilloverSpec to be rejected");
        };
        assert_eq!(err.code, Code::InvalidArgument);
    }
    Ok(())
}

#[nativelink_test]
async fn existing_configuration_without_spot_spillover_is_unchanged_and_rejects_spot_workers()
-> Result<(), Error> {
    let fixture = make_spillover_fixture(None);

    // Existing workers without `worker_tier` or `local_only` register and
    // rotate in standard LRU order.
    let (w1, mut rx1) = register_worker_raw(
        &fixture,
        "legacy-1",
        &[("cpu_count", "2"), ("OSFamily", "linux")],
        2,
    )
    .await?;
    let (w2, mut rx2) = register_worker_raw(
        &fixture,
        "legacy-2",
        &[("cpu_count", "2"), ("OSFamily", "linux")],
        2,
    )
    .await?;

    let _a1 = submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    let s1 = recv_start(&mut rx1);
    assert_empty(&mut rx2);

    let _a2 = submit_action(&fixture, 2, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    let s2 = recv_start(&mut rx2);
    assert_empty(&mut rx1);

    complete_ok(&fixture, &w1, &s1.operation_id).await?;
    complete_ok(&fixture, &w2, &s2.operation_id).await?;

    // A stray Spot worker attempting to join an unconfigured scheduler fails closed.
    let err = register_worker_raw(
        &fixture,
        "stray-spot",
        &[
            ("cpu_count", "8"),
            ("OSFamily", "linux"),
            ("worker_tier", "spot"),
            ("worker-host", "az-spot-1"),
        ],
        8,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);
    Ok(())
}

#[nativelink_test]
async fn spot_worker_loss_and_timeout_requeue_to_local_or_surviving_spot() -> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string(), "az-spot-2".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));

    let (local1, mut rx_local1) = add_local_linux_worker(&fixture, "linux-local-1", 1).await?;
    let (spot1, mut rx_spot1) = add_spot_linux_worker(&fixture, "az-spot-1", 2).await?;
    let (spot2, mut rx_spot2) = add_spot_linux_worker(&fixture, "az-spot-2", 2).await?;

    // Saturate local1 so two eligible Linux tests spill to spot1 and spot2.
    let _local_compile =
        submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    let local_compile_start = recv_start(&mut rx_local1);

    let test_on_spot1 = submit_action(
        &fixture,
        2,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let _spot1_start = recv_start(&mut rx_spot1);

    let test_on_spot2 = submit_action(
        &fixture,
        3,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let _spot2_start = recv_start(&mut rx_spot2);

    // 1. Preemption/disconnect of spot1 while local1 is still full: test_on_spot1
    // requeues immediately onto surviving spot2.
    fixture.workers.worker_disconnected(&spot1).await?;
    fixture.scheduler.do_try_match_for_test().await?;
    let rescued_on_spot2 = recv_start(&mut rx_spot2);
    complete_ok(&fixture, &spot2, &rescued_on_spot2.operation_id).await?;
    assert!(matches!(
        stage_of(test_on_spot1.as_ref()).await?,
        ActionStage::Completed(_)
    ));

    // 2. Free local1, then let spot2 time out past worker_timeout_s (30s):
    // test_on_spot2 requeues and returns to local1!
    complete_ok(&fixture, &local1, &local_compile_start.operation_id).await?;
    MockClock::advance(Duration::from_secs(35));
    let now_s = MockClock::time().as_secs();
    fixture
        .workers
        .worker_keep_alive_received(&local1, now_s, None)
        .await?;
    fixture.workers.remove_timedout_workers(now_s).await?;
    fixture.scheduler.do_try_match_for_test().await?;

    let rescued_on_local1 = recv_start(&mut rx_local1);
    complete_ok(&fixture, &local1, &rescued_on_local1.operation_id).await?;
    assert!(matches!(
        stage_of(test_on_spot2.as_ref()).await?,
        ActionStage::Completed(_)
    ));
    Ok(())
}

async fn pause_between_selection_and_dispatch(quarantine: bool) -> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));
    let (_local, mut rx_local) = add_local_linux_worker(&fixture, "linux-local-1", 1).await?;
    let (_spot, mut rx_spot) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    let _fill = submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    drop(recv_start(&mut rx_local));

    let pause = DispatchPause::new();
    fixture
        .scheduler
        .set_dispatch_pause_for_test(Some(pause.clone()));
    let hold = pause.hold().lock().await;
    let selected = pause.selected().notified();
    tokio::pin!(selected);
    selected.as_mut().enable();
    let submit_fut = submit_action(
        &fixture,
        2,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    );
    tokio::pin!(submit_fut);
    tokio::select! {
        () = &mut selected => {}
        _ = &mut submit_fut => panic!("submit finished before dispatch pause"),
    }
    if quarantine {
        fixture
            .workers
            .set_spot_worker_quarantine("az-spot-1", true)
            .await?;
    } else {
        fixture.workers.set_spot_spillover_enabled(false).await?;
    }
    drop(hold);
    let listener = submit_fut.await?;
    assert_empty(&mut rx_spot);
    assert_eq!(stage_of(listener.as_ref()).await?, ActionStage::Queued);
    Ok(())
}

#[nativelink_test]
async fn disable_between_selection_and_dispatch_does_not_send_run_action() -> Result<(), Error> {
    pause_between_selection_and_dispatch(false).await
}

#[nativelink_test]
async fn quarantine_between_selection_and_dispatch_does_not_send_run_action() -> Result<(), Error> {
    pause_between_selection_and_dispatch(true).await
}

#[nativelink_test]
async fn local_worker_missing_worker_host_cannot_register_or_steal_spot_probe() -> Result<(), Error>
{
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string()],
        quarantined_hosts: vec!["az-spot-1".to_string()],
        quarantine_on_connect: false,
    }));
    let err = register_worker_raw(
        &fixture,
        "linux-local-no-host",
        &[
            ("cpu_count", "8"),
            ("OSFamily", "linux"),
            ("worker_tier", "local"),
            ("local_only", "1"),
        ],
        8,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::InvalidArgument);

    let (_local, mut rx_local) = add_local_linux_worker(&fixture, "linux-local-1", 8).await?;
    let (_spot, mut rx_spot) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    let probe = submit_action(
        &fixture,
        1,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
            ("worker-host", "az-spot-1"),
        ],
    )
    .await?;
    assert_empty(&mut rx_local);
    drop(recv_start(&mut rx_spot));
    assert_eq!(stage_of(probe.as_ref()).await?, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn quarantine_on_connect_covers_overlapping_replacement() -> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: true,
    }));
    let (_local, mut rx_local) = add_local_linux_worker(&fixture, "linux-local-1", 1).await?;
    let (_spot_original, mut rx_original) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    assert!(
        fixture
            .workers
            .is_spot_worker_quarantined("az-spot-1")
            .await
    );

    let (_spot_replacement, mut rx_replacement) = register_worker_raw(
        &fixture,
        "az-spot-1-replacement",
        &[
            ("cpu_count", "4"),
            ("OSFamily", "linux"),
            ("worker_tier", "spot"),
            ("worker-host", "az-spot-1"),
        ],
        4,
    )
    .await?;
    assert!(
        fixture
            .workers
            .is_spot_worker_quarantined("az-spot-1")
            .await
    );

    let _fill = submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    drop(recv_start(&mut rx_local));
    let overflow = submit_action(
        &fixture,
        2,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    assert_empty(&mut rx_original);
    assert_empty(&mut rx_replacement);
    assert_eq!(stage_of(overflow.as_ref()).await?, ActionStage::Queued);
    Ok(())
}

#[nativelink_test]
async fn same_id_reconnect_stays_quarantined_and_admits_host_pinned_probe() -> Result<(), Error> {
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: true,
    }));
    let (_local, mut rx_local) = add_local_linux_worker(&fixture, "linux-local-1", 1).await?;
    let (spot_original, _rx_original) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    let _fill = submit_action(&fixture, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    drop(recv_start(&mut rx_local));
    fixture.workers.worker_disconnected(&spot_original).await?;
    let (_spot_rejoin, mut rx_rejoin) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    assert!(
        fixture
            .workers
            .is_spot_worker_quarantined("az-spot-1")
            .await
    );
    let probe = submit_action(
        &fixture,
        3,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
            ("worker-host", "az-spot-1"),
        ],
    )
    .await?;
    drop(recv_start(&mut rx_rejoin));
    assert_eq!(stage_of(probe.as_ref()).await?, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn same_id_reconnect_releases_holds_so_host_pinned_probe_can_run() -> Result<(), Error> {
    let fixture = make_spillover_fixture_with(
        Some(SpotSpilloverSpec {
            enabled: true,
            spot_hosts: vec!["az-spot-1".to_string()],
            quarantined_hosts: Vec::new(),
            quarantine_on_connect: true,
        }),
        |spec| {
            spec.supported_platform_properties
                .as_mut()
                .unwrap()
                .insert("memory_kb".to_string(), PropertyType::Minimum);
            spec.reservation_hold = Some(ReservationHoldSpec {
                hold_after_s: 1,
                max_hold_s: 300,
                max_held_workers: 1,
            });
        },
    );
    let (_local, mut rx_local) = register_worker_raw(
        &fixture,
        "linux-local-1-uuid",
        &[
            ("cpu_count", "1"),
            ("memory_kb", "10000"),
            ("OSFamily", "linux"),
            ("worker_tier", "local"),
            ("local_only", "1"),
            ("worker-host", "linux-local-1"),
        ],
        1,
    )
    .await?;
    let (_spot, mut rx_spot) = register_worker_raw(
        &fixture,
        "az-spot-1-uuid",
        &[
            ("cpu_count", "4"),
            ("memory_kb", "100000"),
            ("OSFamily", "linux"),
            ("worker_tier", "spot"),
            ("worker-host", "az-spot-1"),
        ],
        4,
    )
    .await?;
    fixture
        .workers
        .set_spot_worker_quarantine("az-spot-1", false)
        .await?;

    let _fill = submit_action(
        &fixture,
        1,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("memory_kb", "10000"),
        ],
    )
    .await?;
    drop(recv_start(&mut rx_local));
    let _small1 = submit_action(
        &fixture,
        2,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("memory_kb", "10000"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let _small2 = submit_action(
        &fixture,
        3,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("memory_kb", "10000"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    drop(recv_start(&mut rx_spot));
    drop(recv_start(&mut rx_spot));
    let _starved = submit_action(
        &fixture,
        4,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("memory_kb", "95000"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    MockClock::advance(Duration::from_secs(2));
    fixture.scheduler.do_try_match_for_test().await?;
    let held: Vec<String> = fixture
        .scheduler
        .held_workers_for_test()
        .await
        .into_iter()
        .map(|id| id.0)
        .collect();
    assert_eq!(held, vec!["az-spot-1-uuid".to_string()]);

    let (_spot_rejoin, mut rx_rejoin) = register_worker_raw(
        &fixture,
        "az-spot-1-uuid",
        &[
            ("cpu_count", "4"),
            ("memory_kb", "100000"),
            ("OSFamily", "linux"),
            ("worker_tier", "spot"),
            ("worker-host", "az-spot-1"),
        ],
        4,
    )
    .await?;
    assert!(
        fixture
            .workers
            .is_spot_worker_quarantined("az-spot-1")
            .await
    );
    assert!(fixture.scheduler.held_workers_for_test().await.is_empty());
    let probe = submit_action(
        &fixture,
        5,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("memory_kb", "1000"),
            ("spot_eligible", "1"),
            ("worker-host", "az-spot-1"),
        ],
    )
    .await?;
    drop(recv_start(&mut rx_rejoin));
    assert_eq!(stage_of(probe.as_ref()).await?, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn quarantined_spot_memory_is_excluded_from_unpinned_escalation_ceiling() -> Result<(), Error>
{
    let fixture = make_spillover_fixture_with(
        Some(SpotSpilloverSpec {
            enabled: true,
            spot_hosts: vec!["az-spot-1".to_string()],
            quarantined_hosts: vec!["az-spot-1".to_string()],
            quarantine_on_connect: false,
        }),
        |spec| {
            spec.supported_platform_properties
                .as_mut()
                .unwrap()
                .insert("memory_kb".to_string(), PropertyType::Minimum);
            spec.memory_escalation = Some(MemoryEscalationSpec {
                property: "memory_kb".to_string(),
                percent: 200,
                max_kb: 0,
                ladder_kb: Vec::new(),
                cpu_property: "cpu_count".to_string(),
                max_steps: 8,
                escalate_after_worker_losses: 2,
            });
            spec.max_job_retries = 5;
        },
    );
    let (local, mut rx_local) = register_worker_raw(
        &fixture,
        "linux-local-1-uuid",
        &[
            ("cpu_count", "1"),
            ("memory_kb", "1000000"),
            ("OSFamily", "linux"),
            ("worker_tier", "local"),
            ("local_only", "1"),
            ("worker-host", "linux-local-1"),
        ],
        1,
    )
    .await?;
    let (_spot, mut rx_spot) = register_worker_raw(
        &fixture,
        "az-spot-1-uuid",
        &[
            ("cpu_count", "16"),
            ("memory_kb", "16000000"),
            ("OSFamily", "linux"),
            ("worker_tier", "spot"),
            ("worker-host", "az-spot-1"),
        ],
        16,
    )
    .await?;

    let listener = submit_action(
        &fixture,
        1,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("memory_kb", "1000000"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let start = recv_start(&mut rx_local);
    assert_empty(&mut rx_spot);

    fixture
        .workers
        .record_action_resource_usage(
            &local,
            &OperationId::from(start.operation_id.clone()),
            ActionResourceUsage {
                peak_memory_kb: 1_200_000,
                sampled: true,
                outcome: ResourceOutcome::KilledMemory.into(),
                enforced: true,
                reserved: Some(Reservation {
                    memory_kb: 1_000_000,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await?;
    fixture
        .workers
        .update_action(
            &local,
            &OperationId::from(start.operation_id.clone()),
            UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(ActionResult {
                exit_code: 9,
                error: Some(make_err!(
                    Code::FailedPrecondition,
                    "Action exceeded its memory reservation: reserved 1000000 KiB"
                )),
                ..ActionResult::default()
            })),
        )
        .await?;
    fixture.scheduler.do_try_match_for_test().await?;
    assert_empty(&mut rx_spot);
    assert_empty(&mut rx_local);
    let stage = stage_of(listener.as_ref()).await?;
    assert!(
        matches!(stage, ActionStage::Completed(_)),
        "kill at the local ceiling must complete rather than strand at a quarantined Spot size, got {stage:?}"
    );
    Ok(())
}

#[nativelink_test]
async fn ineligible_join_downgrades_queued_operation_and_forks_executing_spot() -> Result<(), Error>
{
    let fixture = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));

    let queued_eligible = submit_action(
        &fixture,
        100,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    let queued_ineligible =
        submit_action(&fixture, 100, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    let (_local, mut rx_local) = add_local_linux_worker(&fixture, "linux-local-1", 1).await?;
    let (_spot, mut rx_spot) = add_spot_linux_worker(&fixture, "az-spot-1", 4).await?;
    fixture.scheduler.do_try_match_for_test().await?;
    drop(recv_start(&mut rx_local));
    assert_empty(&mut rx_spot);
    assert_eq!(
        stage_of(queued_eligible.as_ref()).await?,
        ActionStage::Executing
    );
    assert_eq!(
        stage_of(queued_ineligible.as_ref()).await?,
        ActionStage::Executing
    );

    let fixture2 = make_spillover_fixture(Some(SpotSpilloverSpec {
        enabled: true,
        spot_hosts: vec!["az-spot-1".to_string()],
        quarantined_hosts: Vec::new(),
        quarantine_on_connect: false,
    }));
    let (_local2, mut rx_local2) = add_local_linux_worker(&fixture2, "linux-local-1", 1).await?;
    let (_spot2, mut rx_spot2) = add_spot_linux_worker(&fixture2, "az-spot-1", 4).await?;
    let _fill2 = submit_action(&fixture2, 1, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    drop(recv_start(&mut rx_local2));
    let executing = submit_action(
        &fixture2,
        200,
        &[
            ("OSFamily", "linux"),
            ("cpu_count", "1"),
            ("spot_eligible", "1"),
        ],
    )
    .await?;
    drop(recv_start(&mut rx_spot2));
    assert_eq!(stage_of(executing.as_ref()).await?, ActionStage::Executing);
    let forked =
        submit_action(&fixture2, 200, &[("OSFamily", "linux"), ("cpu_count", "1")]).await?;
    assert_empty(&mut rx_spot2);
    assert_eq!(stage_of(forked.as_ref()).await?, ActionStage::Queued);
    assert_eq!(stage_of(executing.as_ref()).await?, ActionStage::Executing);
    Ok(())
}
