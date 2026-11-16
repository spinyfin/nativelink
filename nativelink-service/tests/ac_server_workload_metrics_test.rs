// A separate binary: the hub's workload instruments bind to the global meter
// provider on first use, so this must set the recorder before any cache hit.

use std::sync::Arc;

use bytes::BytesMut;
use metrics_recorder::{Recorder, Sample};
use nativelink_config::cas_server::WithInstanceName;
use nativelink_config::stores::{MemorySpec, StoreSpec};
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::action_cache_server::ActionCache;
use nativelink_proto::build::bazel::remote::execution::v2::{
    ActionResult, Digest, GetActionResultRequest, RequestMetadata, digest_function,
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

const HASH: &str = "0123456789abcdef000000000000000000000000000000000123456789abcdef";
const MISSING: &str = "fedcba9876543210000000000000000000000000000000000123456789abcdef";

fn request(hash: &str, size: i64) -> Request<GetActionResultRequest> {
    Request::new(GetActionResultRequest {
        instance_name: "main".to_string(),
        action_digest: Some(Digest {
            hash: hash.to_string(),
            size_bytes: size,
        }),
        inline_stdout: false,
        inline_stderr: false,
        inline_output_files: vec![],
        digest_function: digest_function::Value::Sha256.into(),
    })
}

fn attr(sample: &Sample, key: &str) -> String {
    sample
        .attrs
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .unwrap()
        .value
        .to_string()
}

fn hits(recorder: &Recorder, projection: &str) -> Vec<Sample> {
    recorder
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.name == format!("workload.{projection}.actions"))
        .filter(|s| attr(s, "outcome") == "cache_hit")
        .cloned()
        .collect()
}

#[nativelink_test]
async fn cache_hit_reads_request_metadata_baggage_and_miss_records_nothing() -> Result<(), Error> {
    let recorder = Recorder::default();
    global::set_meter_provider(recorder.clone());

    let store_manager = Arc::new(StoreManager::new());
    for name in ["main_cas", "main_ac"] {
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
    let mut encoded = BytesMut::new();
    ActionResult::default().encode(&mut encoded).unwrap();
    let size = i64::try_from(encoded.len()).unwrap();
    store_manager
        .get_store("main_ac")
        .unwrap()
        .update_oneshot(DigestInfo::try_new(HASH, size)?, encoded.freeze())
        .await?;

    // The tracing middleware attaches this baggage around the whole handler.
    let metadata = RequestMetadata {
        action_mnemonic: "TestRunner".into(),
        target_id: "//tools/example:test".into(),
        correlated_invocations_id: "nl/v1/macos/worker-pr/unique-id".into(),
        ..Default::default()
    };
    let context = opentelemetry::Context::current().with_baggage(vec![KeyValue::new(
        BAZEL_METADATA_KEY,
        request_metadata_to_baggage(&metadata),
    )]);

    let miss = ac_server
        .get_action_result(request(MISSING, size))
        .with_context(context.clone())
        .await
        .unwrap_err();
    assert_eq!(miss.code(), Code::NotFound);
    assert!(
        recorder.0.lock().unwrap().is_empty(),
        "a miss records nothing"
    );

    ac_server
        .get_action_result(request(HASH, size))
        .with_context(context)
        .await
        .unwrap();
    for projection in ["action", "package", "target", "source"] {
        let samples = hits(&recorder, projection);
        assert_eq!(samples.len(), 1, "{projection}");
        assert_eq!(attr(&samples[0], "platform"), "macos", "{projection}");
        assert_eq!(samples[0].value.to_bits(), 1.0f64.to_bits(), "{projection}");
    }
    // Names are admitted by executed work only, so nothing is named yet; the
    // action type is a finite set and decodes from the metadata.
    assert_eq!(attr(&hits(&recorder, "action")[0], "group"), "test");
    assert_eq!(attr(&hits(&recorder, "target")[0], "group"), "other");

    // Without baggage the platform is unknown rather than guessed.
    recorder.0.lock().unwrap().clear();
    ac_server
        .get_action_result(request(HASH, size))
        .await
        .unwrap();
    assert_eq!(attr(&hits(&recorder, "action")[0], "platform"), "unknown");
    Ok(())
}
