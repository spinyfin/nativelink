// A separate binary: the hub's instruments bind to the global meter provider on
// first use, so this must set the recorder before any cache hit.

use std::sync::Arc;

use bytes::BytesMut;
use metrics_recorder::{Recorder, Sample};
use nativelink_config::cas_server::WithInstanceName;
use nativelink_config::stores::{CompletenessCheckingSpec, MemorySpec, RefSpec, StoreSpec};
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::action_cache_server::ActionCache;
use nativelink_proto::build::bazel::remote::execution::v2::{
    ActionResult, Digest, Directory, FileNode, GetActionResultRequest, OutputDirectory, OutputFile,
    RequestMetadata, Tree, digest_function,
};
use nativelink_service::ac_server::AcServer;
use nativelink_store::default_store_factory::store_factory;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::common::DigestInfo;
use nativelink_util::origin_event::{BAZEL_METADATA_KEY, request_metadata_to_baggage};
use nativelink_util::store_trait::StoreLike;
use opentelemetry::baggage::BaggageExt;
use opentelemetry::context::FutureExt;
use opentelemetry::{KeyValue, global};
use prost::Message;
use tonic::{Code, Request};

#[path = "../../nativelink-util/tests/metrics_recorder.rs"]
mod metrics_recorder;

const MIB: i64 = 1024 * 1024;

fn digest(n: u8, size_bytes: i64) -> Digest {
    Digest {
        hash: format!("{n:02x}").repeat(32),
        size_bytes,
    }
}

fn file(n: u8, size_bytes: i64) -> OutputFile {
    OutputFile {
        path: format!("out{n}"),
        digest: Some(digest(n, size_bytes)),
        ..Default::default()
    }
}

fn output_sizes(recorder: &Recorder) -> Vec<Sample> {
    recorder
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.name == "action_cache.hit.output.size")
        .cloned()
        .collect()
}

fn labels(sample: &Sample) -> Vec<(String, String)> {
    sample
        .attrs
        .iter()
        .map(|kv| (kv.key.to_string(), kv.value.to_string()))
        .collect()
}

#[nativelink_test]
async fn hits_record_output_size_and_misses_and_incomplete_results_do_not() -> Result<(), Error> {
    let recorder = Recorder::default();
    global::set_meter_provider(recorder.clone());

    let store_manager = Arc::new(StoreManager::new());
    for name in ["main_cas", "backing_ac"] {
        store_manager.add_store(
            name,
            store_factory(
                &StoreSpec::Memory(MemorySpec::default()),
                &store_manager,
                None,
            )
            .await?,
        )?;
    }
    let ref_store = |name: &str| {
        StoreSpec::RefStore(RefSpec {
            name: name.to_string(),
        })
    };
    store_manager.add_store(
        "main_ac",
        store_factory(
            &StoreSpec::CompletenessChecking(Box::new(CompletenessCheckingSpec {
                backend: ref_store("backing_ac"),
                cas_store: ref_store("main_cas"),
            })),
            &store_manager,
            None,
        )
        .await?,
    )?;
    store_manager.run_post_init().await?;
    let ac_server = AcServer::new(
        &[WithInstanceName {
            instance_name: "main".to_string(),
            config: nativelink_config::cas_server::AcStoreConfig {
                ac_store: "main_ac".to_string(),
                read_only: false,
            },
        }],
        &store_manager,
    )?;

    // Stores `result` as action `n`, then looks it up. The CAS holds only the
    // blobs listed in `present`.
    let lookup = async |n: u8, result: Option<ActionResult>, present: &[Digest]| {
        for blob in present {
            store_manager
                .get_store("main_cas")
                .unwrap()
                .update_oneshot(DigestInfo::try_from(blob.clone())?, "x".into())
                .await?;
        }
        if let Some(result) = result {
            let mut encoded = BytesMut::new();
            result.encode(&mut encoded).unwrap();
            store_manager
                .get_store("backing_ac")
                .unwrap()
                .update_oneshot(DigestInfo::try_from(digest(n, 1))?, encoded.freeze())
                .await?;
        }
        let metadata = RequestMetadata {
            action_mnemonic: "TestRunner".into(),
            correlated_invocations_id: "nl/v1/macos/worker-pr/unique-id".into(),
            ..Default::default()
        };
        let context = opentelemetry::Context::current().with_baggage(vec![KeyValue::new(
            BAZEL_METADATA_KEY,
            request_metadata_to_baggage(&metadata),
        )]);
        Ok::<_, Error>(
            ac_server
                .get_action_result(Request::new(GetActionResultRequest {
                    instance_name: "main".to_string(),
                    action_digest: Some(digest(n, 1)),
                    digest_function: digest_function::Value::Sha256.into(),
                    ..Default::default()
                }))
                .with_context(context)
                .await,
        )
    };

    // Small: files plus stdout and stderr. The output directory, a `Tree` naming
    // a 5000-byte file, is not counted.
    let tree = Tree {
        root: Some(Directory {
            files: vec![FileNode {
                name: "nested".into(),
                digest: Some(digest(0x15, 5000)),
                ..Default::default()
            }],
            ..Default::default()
        }),
        children: vec![],
    }
    .encode_to_vec();
    let tree_digest = digest(0x12, i64::try_from(tree.len()).unwrap());
    store_manager
        .get_store("main_cas")
        .unwrap()
        .update_oneshot(DigestInfo::try_from(tree_digest.clone())?, tree.into())
        .await?;
    let small = ActionResult {
        output_files: vec![file(0x10, 1000), file(0x11, 234)],
        output_directories: vec![OutputDirectory {
            path: "dir".into(),
            tree_digest: Some(tree_digest),
            ..Default::default()
        }],
        stdout_digest: Some(digest(0x13, 10)),
        stderr_digest: Some(digest(0x14, 20)),
        ..Default::default()
    };
    let present = [
        digest(0x10, 1000),
        digest(0x11, 234),
        digest(0x13, 10),
        digest(0x14, 20),
        digest(0x15, 5000),
    ];
    lookup(1, Some(small), &present).await?.unwrap();
    // Large.
    let large = ActionResult {
        output_files: vec![file(0x20, 100 * MIB), file(0x21, MIB)],
        ..Default::default()
    };
    lookup(
        2,
        Some(large),
        &[digest(0x20, 100 * MIB), digest(0x21, MIB)],
    )
    .await?
    .unwrap();
    // No outputs at all.
    lookup(3, Some(ActionResult::default()), &[])
        .await?
        .unwrap();

    let samples = output_sizes(&recorder);
    let sizes: Vec<_> = samples.iter().map(|s| s.value.to_bits()).collect();
    assert_eq!(
        sizes,
        [1264.0, f64::from(101 * 1024 * 1024), 0.0].map(f64::to_bits)
    );
    for sample in &samples {
        assert_eq!(
            labels(sample),
            [
                ("platform".to_string(), "macos".to_string()),
                ("group".to_string(), "test".to_string()),
            ]
        );
    }

    recorder.0.lock().unwrap().clear();
    let miss = lookup(4, None, &[]).await?.unwrap_err();
    assert_eq!(miss.code(), Code::NotFound);
    let incomplete = ActionResult {
        output_files: vec![file(0x30, 500)],
        ..Default::default()
    };
    let rejected = lookup(5, Some(incomplete), &[]).await?.unwrap_err();
    assert_eq!(rejected.code(), Code::NotFound);
    assert!(recorder.0.lock().unwrap().is_empty());
    Ok(())
}
