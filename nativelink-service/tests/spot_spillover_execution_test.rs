// Copyright 2026 Trace Machina, Inc. All rights reserved.
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License.
// See LICENSE file for details.

//! End-to-end execution + scheduler integration tests for opt-in Linux
//! test-only Spot spillover through `ExecutionServer`, `CacheLookupScheduler`,
//! `PropertyModifierScheduler`, `SimpleScheduler`, and `ApiWorkerScheduler`:
//! - scheduler-only eligibility derived strictly from Bazel
//!   `RequestMetadata.action_mnemonic == "TestRunner"` and `OSFamily=linux`,
//! - missing/corrupt metadata, compiles, links, XML helpers, macOS actions,
//!   and non-test explicit Spot host pins never reach Spot,
//! - forged caller `spot_eligible`, `local_only=0`, `worker_tier=spot`,
//!   conflicting duplicate platform properties, and `PropertyModifierScheduler`
//!   elevation attempts cannot bypass isolation,
//! - Action digests, Action Cache lookup keys, in-flight deduplication, and
//!   local pins (`local_only=1`, `worker_tier=local`, local `worker-host`) are
//!   preserved, and
//! - `nativelink-config/examples/linux_test_spot_spillover.json5` loads with
//!   the safe default-off isolation contract.

use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use futures::StreamExt;
use mock_instant::thread_local::MockClock;
use nativelink_config::cas_server::{CasConfig, ExecutionConfig, WithInstanceName, WorkerConfig};
use nativelink_config::schedulers::{
    PlatformPropertyAddition, PlatformPropertyReplacement, PropertyModification,
    PropertyModifierSpec, PropertyType, SchedulerSpec, SimpleSpec, SpotSpilloverSpec,
};
use nativelink_config::stores::{MemorySpec, StoreSpec};
use nativelink_error::{Code, Error, ResultExt};
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::execution_server::Execution;
use nativelink_proto::build::bazel::remote::execution::v2::platform::Property as ProtoProperty;
use nativelink_proto::build::bazel::remote::execution::v2::{
    Action, ActionResult as ProtoActionResult, Command, Directory, ExecuteRequest, ExecuteResponse,
    Platform, RequestMetadata, digest_function,
};
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    StartExecute, UpdateForWorker, update_for_worker,
};
use nativelink_proto::google::longrunning::operation::Result as LongRunningResult;
use nativelink_scheduler::cache_lookup_scheduler::CacheLookupScheduler;
use nativelink_scheduler::default_scheduler_factory::memory_awaited_action_db_factory;
use nativelink_scheduler::known_platform_property_provider::KnownPlatformPropertyProvider;
use nativelink_scheduler::property_modifier_scheduler::PropertyModifierScheduler;
use nativelink_scheduler::simple_scheduler::SimpleScheduler;
use nativelink_scheduler::worker::Worker;
use nativelink_scheduler::worker_scheduler::WorkerScheduler;
use nativelink_service::execution_server::ExecutionServer;
use nativelink_store::ac_utils::serialize_and_upload_message;
use nativelink_store::default_store_factory::store_factory;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::action_messages::{ActionResult, ActionStage, OperationId, TypeUrl, WorkerId};
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::{DigestHasher, DigestHasherFunc};
use nativelink_util::instant_wrapper::MockInstantWrapped;
use nativelink_util::operation_state_manager::UpdateOperationType;
use nativelink_util::origin_event::{BAZEL_METADATA_KEY, request_metadata_to_baggage};
use nativelink_util::store_trait::{Store, StoreLike};
use opentelemetry::KeyValue;
use opentelemetry::baggage::BaggageExt;
use opentelemetry::context::{Context, FutureExt};
use pretty_assertions::assert_eq;
use prost::Message as _;
use tokio::sync::{Notify, mpsc};
use tonic::Request;
use tonic::metadata::MetadataValue;

const INSTANCE_NAME: &str = "main";
const BASE_TIME_S: u64 = 50_000;
const REQUEST_METADATA_BIN_HEADER: &str = "build.bazel.remote.execution.v2.requestmetadata-bin";

struct EndToEndFixture {
    execution_server: ExecutionServer,
    cas_store: Store,
    ac_store: Store,
    simple: Arc<SimpleScheduler>,
    workers: Arc<dyn WorkerScheduler>,
    unsatisfiable_timeout_s: u64,
}

async fn make_end_to_end_fixture(
    extra_modifications: Vec<PropertyModification>,
) -> Result<EndToEndFixture, Error> {
    MockClock::set_time(Duration::from_secs(BASE_TIME_S));
    let store_manager = Arc::new(StoreManager::new());
    let cas_store = store_factory(
        &StoreSpec::Memory(MemorySpec::default()),
        &store_manager,
        None,
    )
    .await?;
    let ac_store = store_factory(
        &StoreSpec::Memory(MemorySpec::default()),
        &store_manager,
        None,
    )
    .await?;
    store_manager.add_store("CAS_MAIN_STORE", cas_store.clone())?;
    store_manager.add_store("AC_MAIN_STORE", ac_store.clone())?;

    let unsatisfiable_timeout_s = 300;
    let simple_spec = SimpleSpec {
        supported_platform_properties: Some(HashMap::from([
            ("cpu_count".to_string(), PropertyType::Minimum),
            ("OSFamily".to_string(), PropertyType::Exact),
            ("local_only".to_string(), PropertyType::Exact),
            ("worker_tier".to_string(), PropertyType::Exact),
            ("worker-host".to_string(), PropertyType::Exact),
            ("container-image".to_string(), PropertyType::Priority),
        ])),
        client_action_timeout_s: 100_000,
        worker_timeout_s: 30,
        unsatisfiable_action_timeout_s: unsatisfiable_timeout_s,
        spot_spillover: Some(SpotSpilloverSpec {
            enabled: true,
            spot_hosts: vec!["az-spot-1".to_string(), "az-spot-2".to_string()],
            quarantined_hosts: Vec::new(),
            quarantine_on_connect: false,
        }),
        ..SimpleSpec::default()
    };

    let task_change_notify = Arc::new(Notify::new());
    let (simple, workers) = SimpleScheduler::new_with_callback(
        &simple_spec,
        memory_awaited_action_db_factory(300, &task_change_notify, MockInstantWrapped::default),
        || async {},
        task_change_notify,
        MockInstantWrapped::default,
        None,
    );

    let mut modifications = vec![
        PropertyModification::Replace(PlatformPropertyReplacement {
            name: "OSFamily".to_string(),
            value: None,
            new_name: "requested-OSFamily".to_string(),
            new_value: None,
        }),
        PropertyModification::Add(PlatformPropertyAddition {
            name: "OSFamily".to_string(),
            value: "macos".to_string(),
        }),
        PropertyModification::Replace(PlatformPropertyReplacement {
            name: "requested-OSFamily".to_string(),
            value: None,
            new_name: "OSFamily".to_string(),
            new_value: None,
        }),
        PropertyModification::Replace(PlatformPropertyReplacement {
            name: "cpu_count".to_string(),
            value: None,
            new_name: "requested-cpu_count".to_string(),
            new_value: None,
        }),
        PropertyModification::Add(PlatformPropertyAddition {
            name: "cpu_count".to_string(),
            value: "1".to_string(),
        }),
        PropertyModification::Replace(PlatformPropertyReplacement {
            name: "requested-cpu_count".to_string(),
            value: None,
            new_name: "cpu_count".to_string(),
            new_value: None,
        }),
    ];
    modifications.extend(extra_modifications);

    let modifier = Arc::new(PropertyModifierScheduler::new(
        &PropertyModifierSpec {
            modifications,
            scheduler: Box::new(SchedulerSpec::Simple(SimpleSpec::default())),
        },
        simple.clone(),
    ));
    let cache_lookup: Arc<dyn KnownPlatformPropertyProvider> =
        Arc::new(CacheLookupScheduler::new(ac_store.clone(), modifier)?);
    let mut schedulers = HashMap::new();
    schedulers.insert("MAIN_SCHEDULER".to_string(), cache_lookup);

    let execution_server = ExecutionServer::new(
        &[WithInstanceName {
            instance_name: INSTANCE_NAME.to_string(),
            config: ExecutionConfig {
                experimental_buck2_invocation_isolation: false,
                execute_stream_heartbeat_s: 0,
                cas_store: "CAS_MAIN_STORE".to_string(),
                scheduler: "MAIN_SCHEDULER".to_string(),
            },
        }],
        &schedulers,
        &store_manager,
    )?
    .with_now_fn(|| UNIX_EPOCH + MockClock::time());

    Ok(EndToEndFixture {
        execution_server,
        cas_store,
        ac_store,
        simple,
        workers,
        unsatisfiable_timeout_s,
    })
}

async fn add_worker(
    fixture: &EndToEndFixture,
    host: &str,
    os_family: &str,
    tier: &str,
    slots: u64,
) -> Result<(WorkerId, mpsc::Receiver<UpdateForWorker>), Error> {
    let worker_id = WorkerId(format!("{host}-worker"));
    let mut raw = HashMap::from([
        ("cpu_count".to_string(), slots.to_string()),
        ("OSFamily".to_string(), os_family.to_string()),
        ("worker_tier".to_string(), tier.to_string()),
        ("worker-host".to_string(), host.to_string()),
    ]);
    if tier == "local" {
        raw.insert("local_only".to_string(), "1".to_string());
    }
    if os_family == "macos" {
        raw.insert("container-image".to_string(), String::new());
    }
    let props = fixture
        .workers
        .get_platform_property_manager()
        .make_platform_properties(raw)?;
    let (tx, mut rx) = mpsc::channel(64);
    let worker = Worker::new(
        worker_id.clone(),
        props,
        tx,
        MockClock::time().as_secs(),
        slots,
    );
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

async fn upload_test_action(
    cas_store: &Store,
    argv0: &str,
    action_props: &[(&str, &str)],
    command_props: &[(&str, &str)],
) -> Result<DigestInfo, Error> {
    let command = Command {
        arguments: vec![argv0.to_string()],
        platform: (!command_props.is_empty()).then(|| Platform {
            properties: command_props
                .iter()
                .map(|(name, value)| ProtoProperty {
                    name: (*name).to_string(),
                    value: (*value).to_string(),
                })
                .collect(),
        }),
        ..Command::default()
    };
    let command_digest = serialize_and_upload_message(
        &command,
        cas_store.as_pin(),
        &mut DigestHasherFunc::Sha256.hasher(),
    )
    .await?;
    let input_root_digest = serialize_and_upload_message(
        &Directory::default(),
        cas_store.as_pin(),
        &mut DigestHasherFunc::Sha256.hasher(),
    )
    .await?;
    let action = Action {
        command_digest: Some(command_digest.into()),
        input_root_digest: Some(input_root_digest.into()),
        platform: (!action_props.is_empty()).then(|| Platform {
            properties: action_props
                .iter()
                .map(|(name, value)| ProtoProperty {
                    name: (*name).to_string(),
                    value: (*value).to_string(),
                })
                .collect(),
        }),
        ..Action::default()
    };
    let action_bytes = action.encode_to_vec();
    let mut hasher = DigestHasherFunc::Sha256.hasher();
    hasher.update(&action_bytes);
    let expected_digest = hasher.finalize_digest();
    let uploaded_digest = serialize_and_upload_message(
        &action,
        cas_store.as_pin(),
        &mut DigestHasherFunc::Sha256.hasher(),
    )
    .await?;
    assert_eq!(uploaded_digest, expected_digest);
    Ok(uploaded_digest)
}

fn make_execute_req(action_digest: DigestInfo) -> ExecuteRequest {
    ExecuteRequest {
        instance_name: INSTANCE_NAME.to_string(),
        digest_function: digest_function::Value::Sha256.into(),
        skip_cache_lookup: false,
        action_digest: Some(action_digest.into()),
        ..ExecuteRequest::default()
    }
}

async fn execute_with_baggage(
    fixture: &EndToEndFixture,
    action_digest: DigestInfo,
    mnemonic: Option<&str>,
) -> Result<<ExecutionServer as Execution>::ExecuteStream, Error> {
    MockClock::advance(Duration::from_millis(1));
    let req = Request::new(make_execute_req(action_digest));
    let resp = if let Some(mnemonic) = mnemonic {
        let metadata = RequestMetadata {
            action_mnemonic: mnemonic.to_string(),
            target_id: "//pkg:target_test".to_string(),
            ..RequestMetadata::default()
        };
        let ctx = Context::current_with_baggage(vec![KeyValue::new(
            BAZEL_METADATA_KEY,
            request_metadata_to_baggage(&metadata),
        )]);
        fixture
            .execution_server
            .execute(req)
            .with_context(ctx)
            .await
    } else {
        fixture.execution_server.execute(req).await
    }
    .map_err(Error::from)?;
    // Yield so CacheLookupScheduler's background task forwards the miss to
    // SimpleScheduler before we run a synchronous match pass.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    fixture.simple.do_try_match_for_test().await?;
    Ok(resp.into_inner())
}

async fn execute_with_grpc_header_bytes(
    fixture: &EndToEndFixture,
    action_digest: DigestInfo,
    raw_metadata_bytes: &[u8],
) -> Result<<ExecutionServer as Execution>::ExecuteStream, Error> {
    MockClock::advance(Duration::from_millis(1));
    let mut req = Request::new(make_execute_req(action_digest));
    req.metadata_mut().insert_bin(
        REQUEST_METADATA_BIN_HEADER,
        MetadataValue::from_bytes(raw_metadata_bytes),
    );
    let resp = fixture
        .execution_server
        .execute(req)
        .await
        .map_err(Error::from)?;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    fixture.simple.do_try_match_for_test().await?;
    Ok(resp.into_inner())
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

async fn complete_worker_op(
    fixture: &EndToEndFixture,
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
    fixture.simple.do_try_match_for_test().await
}

async fn read_final_execute_response(
    stream: &mut <ExecutionServer as Execution>::ExecuteStream,
) -> Result<ExecuteResponse, Error> {
    while let Some(item) = stream.next().await {
        let op = item.map_err(Error::from)?;
        if op.done {
            let Some(LongRunningResult::Response(any)) = op.result else {
                panic!("Expected ExecuteResponse on done Operation, got {op:?}");
            };
            assert_eq!(any.type_url, ExecuteResponse::TYPE_URL);
            return ExecuteResponse::decode(any.value.as_slice()).map_err(Error::from);
        }
    }
    panic!("Execute stream ended without done=true Operation");
}

#[nativelink_test]
async fn only_linux_test_runner_reaches_spot_and_all_negative_cases_stay_isolated()
-> Result<(), Error> {
    struct NegativeCase {
        name: &'static str,
        props: &'static [(&'static str, &'static str)],
        mnemonic: Option<&'static str>,
    }

    let fixture = make_end_to_end_fixture(Vec::new()).await?;
    let (local_linux, mut rx_local_linux) =
        add_worker(&fixture, "linux-local-1", "linux", "local", 1).await?;
    let (local_mac, mut rx_local_mac) =
        add_worker(&fixture, "mac-local-1", "macos", "local", 1).await?;
    let (spot1, mut rx_spot1) = add_worker(&fixture, "az-spot-1", "linux", "spot", 8).await?;

    // Saturate both the Linux static worker and the macOS static worker.
    let fill_linux = upload_test_action(
        &fixture.cas_store,
        "fill-linux",
        &[("OSFamily", "linux")],
        &[],
    )
    .await?;
    let mut fill_linux_stream =
        execute_with_baggage(&fixture, fill_linux, Some("CppCompile")).await?;
    let fill_linux_op = recv_start(&mut rx_local_linux);

    let fill_mac = upload_test_action(&fixture.cas_store, "fill-mac", &[], &[]).await?;
    let mut fill_mac_stream = execute_with_baggage(&fixture, fill_mac, Some("CppCompile")).await?;
    let fill_mac_op = recv_start(&mut rx_local_mac);
    assert_empty(&mut rx_spot1);

    // Negative cases while locals are saturated and az-spot-1 has 8 idle CPUs:
    // none of these may dispatch to az-spot-1.
    let negative_cases = [
        NegativeCase {
            name: "missing-metadata",
            props: &[("OSFamily", "linux")],
            mnemonic: None,
        },
        NegativeCase {
            name: "empty-mnemonic",
            props: &[("OSFamily", "linux")],
            mnemonic: Some(""),
        },
        NegativeCase {
            name: "cpp-compile",
            props: &[("OSFamily", "linux")],
            mnemonic: Some("CppCompile"),
        },
        NegativeCase {
            name: "cpp-link",
            props: &[("OSFamily", "linux")],
            mnemonic: Some("CppLink"),
        },
        NegativeCase {
            name: "rustc",
            props: &[("OSFamily", "linux")],
            mnemonic: Some("Rustc"),
        },
        NegativeCase {
            name: "xml-helper",
            props: &[("OSFamily", "linux")],
            mnemonic: Some("TestXmlGenerator"),
        },
        NegativeCase {
            name: "coverage-helper",
            props: &[("OSFamily", "linux")],
            mnemonic: Some("BaselineCoverage"),
        },
        NegativeCase {
            name: "lowercase-mnemonic",
            props: &[("OSFamily", "linux")],
            mnemonic: Some("testrunner"),
        },
        NegativeCase {
            name: "macos-explicit-test",
            props: &[("OSFamily", "macos")],
            mnemonic: Some("TestRunner"),
        },
        NegativeCase {
            name: "macos-default-test",
            props: &[],
            mnemonic: Some("TestRunner"),
        },
    ];

    let mut pending_streams = Vec::with_capacity(negative_cases.len());
    for case in negative_cases {
        let digest = upload_test_action(&fixture.cas_store, case.name, case.props, &[]).await?;
        let stream = execute_with_baggage(&fixture, digest, case.mnemonic).await?;
        assert_empty(&mut rx_spot1);
        pending_streams.push(stream);
    }

    // Corrupt binary RequestMetadata header must fail closed (never reach Spot).
    let corrupt_digest = upload_test_action(
        &fixture.cas_store,
        "corrupt-metadata",
        &[("OSFamily", "linux")],
        &[],
    )
    .await?;
    let _corrupt_stream =
        execute_with_grpc_header_bytes(&fixture, corrupt_digest, &[0xff, 0x00, 0xfe]).await?;
    assert_empty(&mut rx_spot1);

    // Non-test action explicitly pinned to `worker-host=az-spot-1` must NEVER
    // reach az-spot-1, and fails closed with FAILED_PRECONDITION once
    // unsatisfiable_action_timeout_s elapses.
    let non_test_spot_pin = upload_test_action(
        &fixture.cas_store,
        "compile-pinned-to-spot",
        &[("OSFamily", "linux"), ("worker-host", "az-spot-1")],
        &[],
    )
    .await?;
    let mut non_test_spot_pin_stream =
        execute_with_baggage(&fixture, non_test_spot_pin, Some("CppCompile")).await?;
    assert_empty(&mut rx_spot1);

    // Positive cases: eligible Linux TestRunner (via baggage AND via direct gRPC
    // `requestmetadata-bin` header) DO spill over onto az-spot-1!
    let valid_baggage_test = upload_test_action(
        &fixture.cas_store,
        "linux-test-baggage",
        &[("OSFamily", "linux")],
        &[],
    )
    .await?;
    let mut valid_baggage_stream =
        execute_with_baggage(&fixture, valid_baggage_test, Some("TestRunner")).await?;
    let spot_op_1 = recv_start(&mut rx_spot1);
    complete_worker_op(&fixture, &spot1, &spot_op_1.operation_id, 0).await?;
    let resp1 = read_final_execute_response(&mut valid_baggage_stream).await?;
    assert_eq!(resp1.result.unwrap().exit_code, 0);

    let valid_header_test = upload_test_action(
        &fixture.cas_store,
        "linux-test-grpc-header",
        &[("OSFamily", "linux")],
        &[],
    )
    .await?;
    let header_meta = RequestMetadata {
        action_mnemonic: "TestRunner".to_string(),
        target_id: "//pkg:header_test".to_string(),
        ..RequestMetadata::default()
    };
    let mut valid_header_stream =
        execute_with_grpc_header_bytes(&fixture, valid_header_test, &header_meta.encode_to_vec())
            .await?;
    let spot_op_2 = recv_start(&mut rx_spot1);
    complete_worker_op(&fixture, &spot1, &spot_op_2.operation_id, 0).await?;
    let resp2 = read_final_execute_response(&mut valid_header_stream).await?;
    assert_eq!(resp2.result.unwrap().exit_code, 0);

    // Advance past unsatisfiable_action_timeout_s: the non-test explicit pin to
    // az-spot-1 fails closed as FAILED_PRECONDITION without ever touching Spot.
    MockClock::advance(Duration::from_secs(fixture.unsatisfiable_timeout_s + 1));
    fixture.simple.do_try_match_for_test().await?;
    assert_empty(&mut rx_spot1);
    let pin_resp = read_final_execute_response(&mut non_test_spot_pin_stream).await?;
    assert_eq!(
        pin_resp.status.expect("Expected failure status").code,
        Code::FailedPrecondition as i32
    );

    complete_worker_op(&fixture, &local_linux, &fill_linux_op.operation_id, 0).await?;
    complete_worker_op(&fixture, &local_mac, &fill_mac_op.operation_id, 0).await?;
    assert_eq!(
        read_final_execute_response(&mut fill_linux_stream)
            .await?
            .result
            .unwrap()
            .exit_code,
        0
    );
    assert_eq!(
        read_final_execute_response(&mut fill_mac_stream)
            .await?
            .result
            .unwrap()
            .exit_code,
        0
    );
    assert_eq!(pending_streams.len(), 10);
    Ok(())
}

#[nativelink_test]
async fn forged_properties_and_property_modifier_overrides_cannot_bypass_spot_isolation()
-> Result<(), Error> {
    // Include a rogue PropertyModifierScheduler rule attempting to add
    // `spot_eligible=1` to every action: PropertyModifierScheduler must strip
    // uncertified `spot_eligible` elevations.
    let fixture =
        make_end_to_end_fixture(vec![PropertyModification::Add(PlatformPropertyAddition {
            name: "spot_eligible".to_string(),
            value: "1".to_string(),
        })])
        .await?;

    let (_local_linux, mut rx_local_linux) =
        add_worker(&fixture, "linux-local-1", "linux", "local", 1).await?;
    let (_spot1, mut rx_spot1) = add_worker(&fixture, "az-spot-1", "linux", "spot", 8).await?;

    // Saturate local_linux.
    let fill = upload_test_action(
        &fixture.cas_store,
        "fill-local",
        &[("OSFamily", "linux")],
        &[],
    )
    .await?;
    let _fill_stream = execute_with_baggage(&fixture, fill, Some("CppCompile")).await?;
    let _fill_op = recv_start(&mut rx_local_linux);
    assert_empty(&mut rx_spot1);

    // 1. Forged `spot_eligible=1` in Action.platform on CppCompile.
    let forged_action_prop = upload_test_action(
        &fixture.cas_store,
        "forged-action-spot-eligible",
        &[("OSFamily", "linux"), ("spot_eligible", "1")],
        &[],
    )
    .await?;
    let _s1 = execute_with_baggage(&fixture, forged_action_prop, Some("CppCompile")).await?;
    assert_empty(&mut rx_spot1);

    // 2. Forged `spot_eligible=1` in Command.platform (Goma fallback) on CppLink.
    let forged_cmd_prop = upload_test_action(
        &fixture.cas_store,
        "forged-cmd-spot-eligible",
        &[],
        &[("OSFamily", "linux"), ("spot_eligible", "1")],
    )
    .await?;
    let _s2 = execute_with_baggage(&fixture, forged_cmd_prop, Some("CppLink")).await?;
    assert_empty(&mut rx_spot1);

    // 3. Forged `local_only=0` on a Linux TestRunner attempting an override.
    let forged_local_zero = upload_test_action(
        &fixture.cas_store,
        "forged-local-only-zero",
        &[("OSFamily", "linux"), ("local_only", "0")],
        &[],
    )
    .await?;
    let _s3 = execute_with_baggage(&fixture, forged_local_zero, Some("TestRunner")).await?;
    assert_empty(&mut rx_spot1);

    // 4. Forged `worker_tier=spot` on both CppCompile and TestRunner.
    for (name, mnemonic) in [
        ("forged-tier-compile", "CppCompile"),
        ("forged-tier-test", "TestRunner"),
    ] {
        let forged_tier = upload_test_action(
            &fixture.cas_store,
            name,
            &[("OSFamily", "linux"), ("worker_tier", "spot")],
            &[],
        )
        .await?;
        let _s = execute_with_baggage(&fixture, forged_tier, Some(mnemonic)).await?;
        assert_empty(&mut rx_spot1);
    }

    // 5. Conflicting duplicate OSFamily properties (`macos` then `linux`) on TestRunner.
    let dup_os = upload_test_action(
        &fixture.cas_store,
        "conflicting-duplicate-os",
        &[("OSFamily", "macos"), ("OSFamily", "linux")],
        &[],
    )
    .await?;
    let _s5 = execute_with_baggage(&fixture, dup_os, Some("TestRunner")).await?;
    assert_empty(&mut rx_spot1);

    Ok(())
}

#[nativelink_test]
async fn preserves_action_digest_cache_key_inflight_dedup_and_local_pins() -> Result<(), Error> {
    let fixture = make_end_to_end_fixture(Vec::new()).await?;
    let (local1, mut rx_local1) =
        add_worker(&fixture, "linux-local-1", "linux", "local", 1).await?;
    let (spot1, mut rx_spot1) = add_worker(&fixture, "az-spot-1", "linux", "spot", 4).await?;

    // Saturate local1 so eligible unpinned tests spill over to spot1.
    let fill = upload_test_action(
        &fixture.cas_store,
        "fill-local",
        &[("OSFamily", "linux")],
        &[],
    )
    .await?;
    let _fill_stream = execute_with_baggage(&fixture, fill, Some("CppCompile")).await?;
    let fill_op = recv_start(&mut rx_local1);

    // 1. Local pins on Linux TestRunner (`local_only=1`, `worker_tier=local`,
    // and `worker-host=linux-local-1`) must NOT spill to az-spot-1 while
    // linux-local-1 is saturated.
    let pin_local_only = upload_test_action(
        &fixture.cas_store,
        "pin-local-only",
        &[("OSFamily", "linux"), ("local_only", "1")],
        &[],
    )
    .await?;
    let mut s_local_only =
        execute_with_baggage(&fixture, pin_local_only, Some("TestRunner")).await?;

    let pin_tier_local = upload_test_action(
        &fixture.cas_store,
        "pin-tier-local",
        &[("OSFamily", "linux"), ("worker_tier", "local")],
        &[],
    )
    .await?;
    let mut s_tier_local =
        execute_with_baggage(&fixture, pin_tier_local, Some("TestRunner")).await?;

    let pin_host_local = upload_test_action(
        &fixture.cas_store,
        "pin-host-local",
        &[("OSFamily", "linux"), ("worker-host", "linux-local-1")],
        &[],
    )
    .await?;
    let mut s_host_local =
        execute_with_baggage(&fixture, pin_host_local, Some("TestRunner")).await?;
    assert_empty(&mut rx_spot1);

    // 2. In-flight deduplication + unmodified action digest / AC cache key:
    // Submit the SAME cacheable Linux TestRunner digest from two concurrent
    // callers while local1 is full. Only ONE execution dispatches to spot1,
    // both callers receive exit_code=0, and storing the result in AC under the
    // original `action_digest` serves an immediate cache hit on a third call.
    let shared_test_digest = upload_test_action(
        &fixture.cas_store,
        "dedup-and-cache-linux-test",
        &[("OSFamily", "linux")],
        &[],
    )
    .await?;
    let mut stream_a =
        execute_with_baggage(&fixture, shared_test_digest, Some("TestRunner")).await?;
    let mut stream_b =
        execute_with_baggage(&fixture, shared_test_digest, Some("TestRunner")).await?;

    let spot_op = recv_start(&mut rx_spot1);
    assert_empty(&mut rx_spot1);
    assert_eq!(
        DigestInfo::try_from(
            spot_op
                .execute_request
                .expect("execute_request present")
                .action_digest
                .expect("action_digest present")
        )?,
        shared_test_digest,
        "Worker must receive the unmodified client action_digest"
    );

    // Upload the completed result to AC under `shared_test_digest` (as a worker
    // does) and complete the operation.
    let cached_proto = ProtoActionResult {
        exit_code: 0,
        ..ProtoActionResult::default()
    };
    fixture
        .ac_store
        .update_oneshot(shared_test_digest, cached_proto.encode_to_vec().into())
        .await?;
    complete_worker_op(&fixture, &spot1, &spot_op.operation_id, 0).await?;

    let resp_a = read_final_execute_response(&mut stream_a).await?;
    let resp_b = read_final_execute_response(&mut stream_b).await?;
    assert_eq!(resp_a.result.unwrap().exit_code, 0);
    assert_eq!(resp_b.result.unwrap().exit_code, 0);

    // Third Execute for `shared_test_digest` hits AC without dispatching to any worker.
    let mut stream_cached =
        execute_with_baggage(&fixture, shared_test_digest, Some("TestRunner")).await?;
    assert_empty(&mut rx_spot1);
    assert_empty(&mut rx_local1);
    let resp_cached = read_final_execute_response(&mut stream_cached).await?;
    assert!(resp_cached.cached_result);
    assert_eq!(resp_cached.result.unwrap().exit_code, 0);

    // 3. Drain local1 and verify all three locally pinned Linux tests execute
    // on linux-local-1 in order without ever touching Spot.
    complete_worker_op(&fixture, &local1, &fill_op.operation_id, 0).await?;
    for stream in [&mut s_local_only, &mut s_tier_local, &mut s_host_local] {
        let local_op = recv_start(&mut rx_local1);
        assert_empty(&mut rx_spot1);
        complete_worker_op(&fixture, &local1, &local_op.operation_id, 0).await?;
        let resp = read_final_execute_response(stream).await?;
        assert_eq!(resp.result.unwrap().exit_code, 0);
    }
    Ok(())
}

#[nativelink_test]
async fn example_spot_spillover_config_parses_with_safe_default_off_contract() -> Result<(), Error>
{
    let text = include_str!("../../nativelink-config/examples/linux_test_spot_spillover.json5");
    let config: CasConfig =
        serde_json5::from_str(text).err_tip(|| "Failed to parse example config")?;

    let schedulers = config.schedulers.expect("schedulers configured");
    let main = schedulers
        .into_iter()
        .find(|s| s.name == "MAIN_SCHEDULER")
        .expect("MAIN_SCHEDULER present");
    let SchedulerSpec::PropertyModifier(modifier) = main.spec else {
        panic!("Expected property_modifier scheduler");
    };
    let SchedulerSpec::Simple(simple) = *modifier.scheduler else {
        panic!("Expected nested simple scheduler");
    };
    let props = simple
        .supported_platform_properties
        .expect("supported_platform_properties present");
    assert_eq!(props.get("local_only"), Some(&PropertyType::Exact));
    assert_eq!(props.get("OSFamily"), Some(&PropertyType::Exact));
    assert_eq!(props.get("worker_tier"), Some(&PropertyType::Exact));
    assert_eq!(props.get("worker-host"), Some(&PropertyType::Exact));

    let spillover = simple.spot_spillover.expect("spot_spillover configured");
    assert!(
        !spillover.enabled,
        "Example config must default to disabled"
    );
    assert_eq!(spillover.spot_hosts, vec!["az-spot-1", "az-spot-2"]);
    assert!(spillover.quarantine_on_connect);

    let workers = config.workers.expect("workers configured");
    assert_eq!(workers.len(), 3);
    for worker_cfg in workers {
        let WorkerConfig::Local(local) = worker_cfg;
        let tier = local
            .platform_properties
            .get("worker_tier")
            .expect("worker_tier present");
        let nativelink_config::cas_server::WorkerProperty::Values(values) = tier else {
            panic!("Expected static Values property");
        };
        if values == &["local"] {
            assert!(local.platform_properties.contains_key("local_only"));
        } else {
            assert_eq!(values, &["spot"]);
            assert!(!local.platform_properties.contains_key("local_only"));
        }
    }
    Ok(())
}
