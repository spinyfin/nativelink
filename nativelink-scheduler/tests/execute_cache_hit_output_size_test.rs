// A separate binary: the hub's instruments bind to the global meter provider on
// first use, so this must set the recorder before any cache hit or execution.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::StreamExt;
use metrics_recorder::{Recorder, Sample};
use nativelink_config::stores::MemorySpec;
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::{
    ActionResult as ProtoActionResult, Digest, OutputDirectory, OutputFile, RequestMetadata,
};
use nativelink_scheduler::cache_lookup_scheduler::CacheLookupScheduler;
use nativelink_scheduler::default_scheduler_factory::memory_awaited_action_db_factory;
use nativelink_scheduler::mock_scheduler::MockActionScheduler;
use nativelink_scheduler::simple_scheduler_state_manager::SimpleSchedulerStateManager;
use nativelink_store::memory_store::MemoryStore;
use nativelink_util::action_messages::{ActionResult, ActionStage, OperationId, WorkerId};
use nativelink_util::common::DigestInfo;
use nativelink_util::operation_state_manager::{
    ClientStateManager, MatchingEngineStateManager, OperationFilter, OperationStageFlags,
    UpdateOperationType, WorkerStateManager,
};
use nativelink_util::origin_event::{BAZEL_METADATA_KEY, request_metadata_to_baggage};
use nativelink_util::store_trait::{Store, StoreLike};
use opentelemetry::baggage::BaggageExt;
use opentelemetry::context::FutureExt;
use opentelemetry::{KeyValue, global};
use prost::Message;
use tokio::sync::Notify;
use utils::scheduler_utils::make_base_action_info;

#[path = "../../nativelink-util/tests/metrics_recorder.rs"]
mod metrics_recorder;
mod utils {
    pub(crate) mod scheduler_utils;
}

const MIB: i64 = 1024 * 1024;

fn digest(n: u8, size_bytes: i64) -> Digest {
    Digest {
        hash: format!("{n:02x}").repeat(32),
        size_bytes,
    }
}

fn samples_named(recorder: &Recorder, name: &str) -> Vec<Sample> {
    recorder
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.name == name)
        .cloned()
        .collect()
}

fn attr(sample: &Sample, key: &str) -> String {
    sample
        .attrs
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
        .unwrap_or_default()
}

fn labels(sample: &Sample) -> Vec<(String, String)> {
    sample
        .attrs
        .iter()
        .map(|kv| (kv.key.to_string(), kv.value.to_string()))
        .collect()
}

fn cache_hit_count(recorder: &Recorder) -> f64 {
    samples_named(recorder, "workload.action.actions")
        .into_iter()
        .filter(|s| attr(s, "outcome") == "cache_hit")
        .map(|s| s.value)
        .sum()
}

fn baggage_ctx(metadata: &RequestMetadata) -> opentelemetry::Context {
    let encoded = request_metadata_to_baggage(metadata);
    opentelemetry::Context::current_with_baggage(vec![KeyValue::new(BAZEL_METADATA_KEY, encoded)])
}

#[nativelink_test]
async fn execute_completed_from_cache_records_hit_size_once_and_no_execution_size()
-> Result<(), Error> {
    let recorder = Recorder::default();
    global::set_meter_provider(recorder.clone());

    let db = memory_awaited_action_db_factory(60, &Arc::new(Notify::new()), SystemTime::now);
    let manager = SimpleSchedulerStateManager::new(
        0,
        Duration::from_mins(1),
        Duration::from_mins(1),
        Duration::ZERO,
        db,
        SystemTime::now,
        None,
    );
    let worker = WorkerId::from("host-registration".to_string());

    let metadata = RequestMetadata {
        action_mnemonic: "CppCompile".to_string(),
        correlated_invocations_id: "nl/v1/linux/worker-pr/00000000-0000-0000-0000-000000000000"
            .to_string(),
        ..Default::default()
    };

    // 1. CompletedFromCache committed through SimpleSchedulerStateManager:
    // two clients share the same operation, and a repeated update after
    // completion is rejected. Exactly one cache_hit count and one output-size
    // sample must be recorded, with zero execution.output.size samples.
    let cached_proto = ProtoActionResult {
        output_files: vec![OutputFile {
            path: "out.o".to_string(),
            digest: Some(digest(1, 3 * MIB)),
            ..Default::default()
        }],
        stdout_digest: Some(digest(2, MIB)),
        stderr_digest: Some(digest(3, MIB)),
        output_directories: vec![OutputDirectory {
            path: "dir".to_string(),
            tree_digest: Some(digest(4, 100 * MIB)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let expected_bytes = (5 * MIB) as u64;

    let mut cached_info = make_base_action_info(SystemTime::now(), DigestInfo::new([1u8; 32], 10));
    Arc::make_mut(&mut cached_info)
        .platform_properties
        .insert("OSFamily".into(), "linux".into());
    let ctx = baggage_ctx(&metadata);
    let client1 = manager
        .add_action(OperationId::default(), cached_info.clone())
        .with_context(ctx.clone())
        .await?;
    let client2 = manager
        .add_action(OperationId::default(), cached_info)
        .with_context(ctx.clone())
        .await?;
    let mut queued = MatchingEngineStateManager::filter_operations(
        manager.as_ref(),
        OperationFilter {
            stages: OperationStageFlags::Queued,
            ..Default::default()
        },
    )
    .await?;
    let op = queued.next().await.expect("queued operation");
    assert!(
        queued.next().await.is_none(),
        "shared requests use one operation"
    );
    let op_id = op.as_state().await?.0.client_operation_id.clone();
    drop(queued);

    manager.assign_operation(&op_id, Ok(&worker)).await?;
    let cached_stage = ActionStage::CompletedFromCache(cached_proto.clone());
    manager
        .update_operation(
            &op_id,
            &worker,
            UpdateOperationType::UpdateWithActionStage(cached_stage.clone()),
        )
        .await?;
    assert!(client1.as_state().await?.0.stage.is_finished());
    assert!(client2.as_state().await?.0.stage.is_finished());

    // Repeated state update and keepalive after completion must not double-count.
    assert!(
        manager
            .update_operation(
                &op_id,
                &worker,
                UpdateOperationType::UpdateWithActionStage(cached_stage),
            )
            .await
            .is_err()
    );
    manager
        .update_operation(&op_id, &worker, UpdateOperationType::KeepAlive)
        .await?;

    let hit_sizes = samples_named(&recorder, "action_cache.hit.output.size");
    assert_eq!(hit_sizes.len(), 1);
    assert_eq!(
        hit_sizes[0].value.to_bits(),
        (expected_bytes as f64).to_bits()
    );
    assert_eq!(
        labels(&hit_sizes[0]),
        vec![
            ("platform".to_string(), "linux".to_string()),
            ("group".to_string(), "compile".to_string()),
        ]
    );
    assert_eq!(cache_hit_count(&recorder).to_bits(), 1.0f64.to_bits());
    assert!(
        samples_named(&recorder, "execution.output.size").is_empty(),
        "CompletedFromCache must not record execution.output.size"
    );

    // 2. A miss that runs and commits ActionStage::Completed adds no hit
    // sample and records one execution.output.size sample.
    let mut miss_info = make_base_action_info(SystemTime::now(), DigestInfo::new([2u8; 32], 10));
    Arc::make_mut(&mut miss_info)
        .platform_properties
        .insert("OSFamily".into(), "linux".into());
    let _miss_client = manager
        .add_action(OperationId::default(), miss_info)
        .with_context(ctx.clone())
        .await?;
    let mut queued = MatchingEngineStateManager::filter_operations(
        manager.as_ref(),
        OperationFilter {
            stages: OperationStageFlags::Queued,
            ..Default::default()
        },
    )
    .await?;
    let miss_op = queued.next().await.expect("queued miss operation");
    let miss_op_id = miss_op.as_state().await?.0.client_operation_id.clone();
    drop(queued);
    manager.assign_operation(&miss_op_id, Ok(&worker)).await?;
    manager
        .update_operation(
            &miss_op_id,
            &worker,
            UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(ActionResult {
                exit_code: 0,
                ..Default::default()
            })),
        )
        .await?;

    assert_eq!(
        samples_named(&recorder, "action_cache.hit.output.size").len(),
        1,
        "executed miss must not record a cache-hit output size"
    );
    assert_eq!(cache_hit_count(&recorder).to_bits(), 1.0f64.to_bits());
    assert_eq!(samples_named(&recorder, "execution.output.size").len(), 1);

    // 3. Two clients sharing one in-flight CacheLookupScheduler lookup:
    // CacheLookupScheduler returns CompletedFromCache directly without going
    // through SimpleSchedulerStateManager, so neither cache_hit nor
    // action_cache.hit.output.size increments (they remain in agreement).
    let ac_store = Store::new(MemoryStore::new(&MemorySpec::default()));
    let mock_scheduler = Arc::new(MockActionScheduler::new());
    let cache_scheduler = CacheLookupScheduler::new(ac_store.clone(), mock_scheduler)?;
    let shared_info = make_base_action_info(SystemTime::now(), DigestInfo::new([3u8; 32], 10));
    ac_store
        .update_oneshot(shared_info.digest(), cached_proto.encode_to_vec().into())
        .await?;
    let (res1, res2) = tokio::join!(
        cache_scheduler
            .add_action(OperationId::default(), shared_info.clone())
            .with_context(ctx.clone()),
        cache_scheduler
            .add_action(OperationId::default(), shared_info)
            .with_context(ctx),
    );
    assert!(matches!(
        res1?.as_state().await?.0.stage,
        ActionStage::CompletedFromCache(_)
    ));
    assert!(matches!(
        res2?.as_state().await?.0.stage,
        ActionStage::CompletedFromCache(_)
    ));
    assert_eq!(
        cache_hit_count(&recorder).to_bits(),
        1.0f64.to_bits(),
        "CacheLookupScheduler bypasses workload_metrics::cache_hit"
    );
    assert_eq!(
        samples_named(&recorder, "action_cache.hit.output.size").len(),
        1,
        "hit output-size histogram must stay aligned with cache_hit counter"
    );
    assert_eq!(samples_named(&recorder, "execution.output.size").len(), 1);

    Ok(())
}
