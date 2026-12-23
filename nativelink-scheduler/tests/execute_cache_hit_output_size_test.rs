// A separate binary: the hub's instruments bind to the global meter provider on
// first use, so this must set the recorder before any cache hit or execution.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::StreamExt;
use metrics_recorder::{Recorder, Sample};
use nativelink_config::stores::{GrpcEndpoint, GrpcSpec, MemorySpec, Retry, StoreType};
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::action_cache_server::{
    ActionCache, ActionCacheServer,
};
use nativelink_proto::build::bazel::remote::execution::v2::{
    ActionResult as ProtoActionResult, Digest, GetActionResultRequest, OutputDirectory, OutputFile,
    RequestMetadata, UpdateActionResultRequest,
};
use nativelink_scheduler::cache_lookup_scheduler::CacheLookupScheduler;
use nativelink_scheduler::default_scheduler_factory::memory_awaited_action_db_factory;
use nativelink_scheduler::mock_scheduler::MockActionScheduler;
use nativelink_scheduler::simple_scheduler_state_manager::SimpleSchedulerStateManager;
use nativelink_store::grpc_store::GrpcStore;
use nativelink_store::memory_store::MemoryStore;
use nativelink_util::action_messages::{ActionResult, ActionStage, OperationId, WorkerId};
use nativelink_util::common::DigestInfo;
use nativelink_util::operation_state_manager::{
    ClientStateManager, MatchingEngineStateManager, OperationFilter, OperationStageFlags,
    UpdateOperationType, WorkerStateManager,
};
use nativelink_util::origin_event::{BAZEL_METADATA_KEY, request_metadata_to_baggage};
use nativelink_util::spawn;
use nativelink_util::store_trait::{Store, StoreLike};
use opentelemetry::baggage::BaggageExt;
use opentelemetry::context::FutureExt;
use opentelemetry::{KeyValue, global};
use prost::Message;
use tokio::sync::Notify;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};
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

/// A remote action cache that answers every lookup with one result.
struct FakeActionCache(ProtoActionResult);

#[tonic::async_trait]
impl ActionCache for FakeActionCache {
    async fn get_action_result(
        &self,
        _request: Request<GetActionResultRequest>,
    ) -> Result<Response<ProtoActionResult>, Status> {
        Ok(Response::new(self.0.clone()))
    }

    async fn update_action_result(
        &self,
        _request: Request<UpdateActionResultRequest>,
    ) -> Result<Response<ProtoActionResult>, Status> {
        Err(Status::unimplemented("read-only fake"))
    }
}

fn grpc_ac_spec(address: String) -> GrpcSpec {
    GrpcSpec {
        instance_name: String::new(),
        endpoints: vec![GrpcEndpoint {
            address,
            tls_config: None,
            concurrency_limit: None,
            connect_timeout_s: 0,
            tcp_keepalive_s: 0,
            http2_keepalive_interval_s: 0,
            http2_keepalive_timeout_s: 0,
        }],
        store_type: StoreType::Ac,
        retry: Retry::default(),
        max_concurrent_requests: 0,
        connections_per_endpoint: 0,
        rpc_timeout_s: 0,
        use_legacy_resource_names: false,
        headers: HashMap::new(),
        forward_headers: vec![],
        experimental_read_batching: None,
        experimental_remote_cache_compression: Some(false),
    }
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

    // 3. A hit found by CacheLookupScheduler during Execute records one count
    // and one size sample per client served, with no execution sample.
    let ac_store = Store::new(MemoryStore::new(&MemorySpec::default()));
    let cache_scheduler =
        CacheLookupScheduler::new(ac_store.clone(), Arc::new(MockActionScheduler::new()))?;
    let single_info = make_base_action_info(SystemTime::now(), DigestInfo::new([3u8; 32], 10));
    ac_store
        .update_oneshot(single_info.digest(), cached_proto.encode_to_vec().into())
        .await?;
    let result = cache_scheduler
        .add_action(OperationId::default(), single_info)
        .with_context(ctx.clone())
        .await?;
    assert!(matches!(
        result.as_state().await?.0.stage,
        ActionStage::CompletedFromCache(_)
    ));
    let hit_sizes = samples_named(&recorder, "action_cache.hit.output.size");
    assert_eq!(hit_sizes.len(), 2);
    assert_eq!(
        hit_sizes[1].value.to_bits(),
        (expected_bytes as f64).to_bits()
    );
    assert_eq!(labels(&hit_sizes[1]), labels(&hit_sizes[0]));
    assert_eq!(cache_hit_count(&recorder).to_bits(), 2.0f64.to_bits());
    assert_eq!(samples_named(&recorder, "execution.output.size").len(), 1);

    // 4. Two clients sharing one in-flight lookup are two cache responses.
    let shared_info = make_base_action_info(SystemTime::now(), DigestInfo::new([4u8; 32], 10));
    ac_store
        .update_oneshot(shared_info.digest(), cached_proto.encode_to_vec().into())
        .await?;
    let (res1, res2) = tokio::join!(
        cache_scheduler
            .add_action(OperationId::default(), shared_info.clone())
            .with_context(ctx.clone()),
        cache_scheduler
            .add_action(OperationId::default(), shared_info)
            .with_context(ctx.clone()),
    );
    for result in [res1?, res2?] {
        assert!(matches!(
            result.as_state().await?.0.stage,
            ActionStage::CompletedFromCache(_)
        ));
    }
    assert_eq!(
        samples_named(&recorder, "action_cache.hit.output.size").len(),
        4
    );
    assert_eq!(cache_hit_count(&recorder).to_bits(), 4.0f64.to_bits());
    assert_eq!(samples_named(&recorder, "execution.output.size").len(), 1);

    // 5. With a GrpcStore the lookup is a remote GetActionResult, which the
    // remote server records, so the scheduler records nothing.
    let listener = TcpIncoming::bind("127.0.0.1:0".parse().expect("socket address"))
        .expect("bind fake action cache");
    let port = listener.local_addr().expect("local address").port();
    let remote = FakeActionCache(cached_proto);
    let _server = spawn!("fake_action_cache", async move {
        Server::builder()
            .add_service(ActionCacheServer::new(remote))
            .serve_with_incoming(listener)
            .await
            .expect("fake action cache server");
    });
    let grpc_store = Store::new(GrpcStore::new(&grpc_ac_spec(format!(
        "http://127.0.0.1:{port}"
    )))?);
    let proxy_scheduler =
        CacheLookupScheduler::new(grpc_store, Arc::new(MockActionScheduler::new()))?;
    let result = proxy_scheduler
        .add_action(
            OperationId::default(),
            make_base_action_info(SystemTime::now(), DigestInfo::new([5u8; 32], 10)),
        )
        .with_context(ctx)
        .await?;
    assert!(matches!(
        result.as_state().await?.0.stage,
        ActionStage::CompletedFromCache(_)
    ));
    assert_eq!(
        samples_named(&recorder, "action_cache.hit.output.size").len(),
        4
    );
    assert_eq!(cache_hit_count(&recorder).to_bits(), 4.0f64.to_bits());

    Ok(())
}
