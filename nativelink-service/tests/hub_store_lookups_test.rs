// Copyright 2026 Trace Machina, Inc. All rights reserved.
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License.
// See LICENSE file for details.

// A separate binary: the store lookup instruments bind to the global meter
// provider on first use, so the recorder must be set before any store exists.

use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use metrics_recorder::Recorder;
use nativelink_error::{Error, ResultExt};
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::action_cache_server::ActionCache;
use nativelink_proto::build::bazel::remote::execution::v2::content_addressable_storage_server::ContentAddressableStorage;
use nativelink_proto::build::bazel::remote::execution::v2::{
    ActionResult, BatchReadBlobsRequest, Digest, FindMissingBlobsRequest, GetActionResultRequest,
    OutputFile, UpdateActionResultRequest, compressor, digest_function,
};
use nativelink_proto::google::bytestream::ReadRequest;
use nativelink_proto::google::bytestream::byte_stream_server::ByteStream;
use nativelink_service::ac_server::AcServer;
use nativelink_service::bytestream_server::ByteStreamServer;
use nativelink_service::cas_server::CasServer;
use nativelink_service::wire_compression::RemoteCacheCompressionInstances;
use nativelink_store::default_store_factory::store_factory;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::{DigestHasher, DigestHasherFunc};
use nativelink_util::store_trait::StoreLike;
use opentelemetry::{KeyValue, global};
use prost::Message;
use tonic::{Code, Request};

#[path = "../../nativelink-util/tests/metrics_recorder.rs"]
mod metrics_recorder;

fn total(recorder: &Recorder, name: &str, labels: &[(&'static str, &'static str)]) -> u64 {
    let labels: Vec<_> = labels
        .iter()
        .map(|&(key, value)| KeyValue::new(key, value))
        .collect();
    let sum: f64 = recorder
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.name == name && labels.iter().all(|label| s.attrs.contains(label)))
        .map(|s| s.value)
        .sum();
    format!("{sum}").parse().unwrap()
}

/// `[exists hit, exists miss, read hit, read miss, served bytes]` of one store.
fn counts(recorder: &Recorder, store: &'static str) -> [u64; 5] {
    let looked_up = |lookup, result| {
        total(
            recorder,
            "hub.store.lookups",
            &[
                ("cache.type", store),
                ("lookup", lookup),
                ("result", result),
            ],
        )
    };
    [
        looked_up("exists", "hit"),
        looked_up("exists", "miss"),
        looked_up("read", "hit"),
        looked_up("read", "miss"),
        total(recorder, "hub.store.served.bytes", &[("cache.type", store)]),
    ]
}

fn digest_of(data: &[u8]) -> Digest {
    let mut hasher = DigestHasherFunc::Sha256.hasher();
    hasher.update(data);
    hasher.finalize_digest().into()
}

/// Returns the number of bytes the stream carried.
async fn read_blob(server: &ByteStreamServer, kind: &str, digest: &Digest) -> Result<u64, Code> {
    let response = server
        .read(Request::new(ReadRequest {
            resource_name: format!("{kind}/{}/{}", digest.hash, digest.size_bytes),
            read_offset: 0,
            read_limit: 0,
        }))
        .await
        .map_err(|status| status.code())?;
    let mut stream = response.into_inner();
    let mut length = 0;
    while let Some(message) = stream.next().await {
        length += message.map_err(|status| status.code())?.data.len() as u64;
    }
    Ok(length)
}

async fn get_action_result(server: &AcServer, action: &Digest) -> Result<ActionResult, Code> {
    server
        .get_action_result(Request::new(GetActionResultRequest {
            instance_name: String::new(),
            action_digest: Some(action.clone()),
            inline_stdout: false,
            inline_stderr: false,
            inline_output_files: vec![],
            digest_function: digest_function::Value::Sha256.into(),
        }))
        .await
        .map(tonic::Response::into_inner)
        .map_err(|status| status.code())
}

#[nativelink_test]
async fn hub_counts_lookups_hits_misses_and_bytes_per_store() -> Result<(), Error> {
    let recorder = Recorder::default();
    global::set_meter_provider(recorder.clone());

    let root = tempfile::tempdir()?;
    // Stores report their caps as gauges and the recorder holds values up to
    // u32::MAX, so every cap shrinks to 64 MiB.
    let text = include_str!("data/mono-hub.json5")
        .replace("300000000000", "67108864")
        .replace("20000000000", "67108864")
        .replace("${NL_HUB_DATA}", root.path().to_str().unwrap())
        .replace("${NL_HUB_CAS_LARGE_MAX_BYTES}", "67108864")
        .replace("${NL_HUB_CLIENT_LISTEN}", "127.0.0.1:0")
        .replace("${NL_HUB_WORKER_LISTEN}", "127.0.0.1:0")
        .replace("${NL_HUB_ADMIN_LISTEN}", "127.0.0.1:0");
    let config: nativelink_config::cas_server::CasConfig =
        serde_json5::from_str(&text).err_tip(|| "Failed to parse the hub config")?;
    let manager = Arc::new(StoreManager::new());
    for store in &config.stores {
        manager.add_store(
            &store.name,
            store_factory(&store.spec, &manager, None).await?,
        )?;
    }
    manager.run_post_init().await?;
    let services = config.servers[0].services.as_ref().unwrap();
    let compression = RemoteCacheCompressionInstances::from_capabilities_configs(
        services.capabilities.as_ref().unwrap(),
    );
    let cas = CasServer::new(services.cas.as_ref().unwrap(), &manager, &compression)?;
    let ac = AcServer::new(services.ac.as_ref().unwrap(), &manager)?;
    let bytestream = ByteStreamServer::new(
        services.bytestream.as_ref().unwrap(),
        &manager,
        &compression,
    )?;
    let cas_store = manager.get_store("CAS_MAIN_STORE").unwrap();

    // One blob each side of the 1 MiB split, plus one never uploaded per side.
    let small = vec![b's'; 1000];
    let large = vec![b'l'; 2 * 1024 * 1024];
    let present = [digest_of(&small), digest_of(&large)];
    let absent = [
        digest_of(b"never uploaded"),
        digest_of(&vec![b'n'; 3 * 1024 * 1024]),
    ];
    for (digest, data) in present.iter().zip([small, large]) {
        cas_store
            .update_oneshot(DigestInfo::try_from(digest.clone())?, Bytes::from(data))
            .await?;
    }
    let stores = ["cas_small", "cas_large"];
    for store in stores.into_iter().chain(["ac"]) {
        assert_eq!(counts(&recorder, store), [0; 5], "uploads are not lookups");
    }

    // A batch existence check counts each key in its own partition and serves
    // nothing, however large the blobs are.
    let missing = cas
        .find_missing_blobs(Request::new(FindMissingBlobsRequest {
            instance_name: String::new(),
            blob_digests: present.iter().chain(&absent).cloned().collect(),
            digest_function: digest_function::Value::Sha256.into(),
        }))
        .await
        .map_err(Error::from)?
        .into_inner()
        .missing_blob_digests;
    assert_eq!(missing.len(), 2);
    for store in stores {
        assert_eq!(counts(&recorder, store), [1, 1, 0, 0, 0], "{store}");
    }

    // Identity and compressed ByteStream reads and a batch read each count
    // once, and each serves the stored (compressed) bytes.
    for ((store, digest), absent) in stores.into_iter().zip(&present).zip(&absent) {
        let stored = read_blob(&bytestream, "compressed-blobs/zstd", digest)
            .await
            .unwrap();
        assert!(stored > 0 && stored < digest.size_bytes.unsigned_abs());
        assert_eq!(counts(&recorder, store), [1, 1, 1, 0, stored], "{store}");
        assert_eq!(
            read_blob(&bytestream, "blobs", digest).await,
            Ok(digest.size_bytes.unsigned_abs())
        );
        let batch = cas
            .batch_read_blobs(Request::new(BatchReadBlobsRequest {
                instance_name: String::new(),
                digests: vec![digest.clone(), absent.clone()],
                acceptable_compressors: vec![compressor::Value::Zstd.into()],
                digest_function: digest_function::Value::Sha256.into(),
            }))
            .await
            .map_err(Error::from)?
            .into_inner();
        assert_eq!(batch.responses.len(), 2);
        assert_eq!(
            read_blob(&bytestream, "blobs", absent).await,
            Err(Code::NotFound)
        );
        assert_eq!(
            counts(&recorder, store),
            [1, 1, 3, 2, 3 * stored],
            "{store}"
        );
    }
    assert_eq!(counts(&recorder, "ac"), [0; 5], "CAS traffic is not AC");

    // Action cache: absent, complete, and present with an output gone.
    let complete = ActionResult {
        output_files: vec![OutputFile {
            path: "out".into(),
            digest: Some(present[0].clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let incomplete = ActionResult {
        output_files: vec![OutputFile {
            path: "out".into(),
            digest: Some(absent[0].clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let actions = [digest_of(b"complete"), digest_of(b"incomplete")];
    for (action, result) in actions.iter().zip([&complete, &incomplete]) {
        ac.update_action_result(Request::new(UpdateActionResultRequest {
            instance_name: String::new(),
            action_digest: Some(action.clone()),
            action_result: Some(result.clone()),
            results_cache_policy: None,
            digest_function: digest_function::Value::Sha256.into(),
        }))
        .await
        .map_err(Error::from)?;
    }
    assert_eq!(counts(&recorder, "ac"), [0; 5], "writes are not lookups");
    let cas_small = counts(&recorder, "cas_small");

    assert_eq!(
        get_action_result(&ac, &digest_of(b"no such action")).await,
        Err(Code::NotFound)
    );
    assert_eq!(counts(&recorder, "ac"), [0, 0, 0, 1, 0]);

    let served = get_action_result(&ac, &actions[0]).await.unwrap();
    assert_eq!(served.output_files, complete.output_files);
    let entry_bytes = complete.encoded_len() as u64;
    assert_eq!(counts(&recorder, "ac"), [0, 0, 1, 1, entry_bytes]);

    assert_eq!(
        get_action_result(&ac, &actions[1]).await,
        Err(Code::NotFound),
        "an entry with a missing output is not served"
    );
    assert_eq!(counts(&recorder, "ac"), [0, 0, 1, 2, entry_bytes]);

    // Checking the outputs of those two results is an existence check on the
    // CAS, never a CAS read.
    let [hit, miss, read_hit, read_miss, bytes] = cas_small;
    assert_eq!(
        counts(&recorder, "cas_small"),
        [hit + 1, miss + 1, read_hit, read_miss, bytes]
    );
    Ok(())
}
