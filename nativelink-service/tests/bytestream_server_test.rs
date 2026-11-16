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

use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use futures::task::Poll;
use futures::{Future, poll};
use http_body_util::BodyExt;
use hyper::Uri;
use hyper::body::Frame;
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use nativelink_config::cas_server::{ByteStreamConfig, HttpListener, WithInstanceName};
use nativelink_config::stores::{
    CompressionAlgorithm, CompressionSpec, MemorySpec, StoreSpec, VerifySpec, ZstdConfig,
};
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_macro::nativelink_test;
use nativelink_metric::MetricsComponent;
use nativelink_proto::google::bytestream::byte_stream_client::ByteStreamClient;
use nativelink_proto::google::bytestream::byte_stream_server::ByteStream;
use nativelink_proto::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, WriteRequest, WriteResponse,
};
use nativelink_service::bytestream_server::ByteStreamServer;
use nativelink_service::wire_compression::RemoteCacheCompressionInstances;
use nativelink_store::default_store_factory::store_factory;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::buf_channel::{DropCloserReadHalf, DropCloserWriteHalf};
use nativelink_util::channel_body_for_tests::ChannelBody;
use nativelink_util::common::{DigestInfo, encode_stream_proto, make_temp_path};
use nativelink_util::digest_hasher::{DigestHasher, DigestHasherFunc};
use nativelink_util::health_utils::HealthStatusIndicator;
use nativelink_util::store_trait::{
    RemoveCallback, Store, StoreDriver, StoreKey, StoreLike, UploadSizeInfo, WireCompressionStore,
    WireCompressor,
};
use nativelink_util::task::JoinHandleDropGuard;
use nativelink_util::{background_spawn, default_health_status_indicator, spawn};
use pretty_assertions::assert_eq;
use sha2::{Digest as ShaDigest, Sha256};
use tokio::io::DuplexStream;
use tokio::sync::mpsc;
use tokio::sync::mpsc::unbounded_channel;
use tokio::task::yield_now;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::codec::{Codec, CompressionEncoding};
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Streaming, async_trait};
use tonic_prost::ProstCodec;
use tower::service_fn;

const INSTANCE_NAME: &str = "foo_instance_name";
const HASH1: &str = "0123456789abcdef000000000000000000000000000000000123456789abcdef";

async fn make_store_manager() -> Result<Arc<StoreManager>, Error> {
    let store_manager = Arc::new(StoreManager::new());
    store_manager.add_store(
        "main_cas",
        store_factory(
            &StoreSpec::Memory(MemorySpec::default()),
            &store_manager,
            None,
        )
        .await?,
    )?;
    Ok(store_manager)
}

#[nativelink_test]
async fn rejects_incomplete_bytestream_without_verification_wrapper()
-> Result<(), Box<dyn core::error::Error>> {
    for streaming in [false, true] {
        for payload in [Bytes::new(), Bytes::from_static(b"short")] {
            let manager = Arc::new(StoreManager::new());
            let memory_spec = StoreSpec::Memory(MemorySpec::default());
            let spec = if streaming {
                StoreSpec::FastSlow(Box::new(nativelink_config::stores::FastSlowSpec {
                    fast: memory_spec.clone(),
                    slow: memory_spec,
                    fast_direction: nativelink_config::stores::StoreDirection::default(),
                    slow_direction: nativelink_config::stores::StoreDirection::default(),
                    bypass_dedup_threshold_bytes: 0,
                    has_slow_write_wait_timeout_s: 0,
                    leader_inactivity_timeout_s: 0,
                }))
            } else {
                memory_spec
            };
            let store = store_factory(&spec, &manager, None).await?;
            manager.add_store("main_cas", store.clone())?;
            let server = Arc::new(make_bytestream_server(&manager, None)?);
            let (tx, handle) = make_stream_and_writer_spawn(server, None);
            tx.send(Frame::data(encode_stream_proto(&WriteRequest {
                resource_name: make_resource_name(78),
                write_offset: 0,
                finish_write: true,
                data: payload.clone(),
            })?))
            .await?;
            let error = handle.await?.expect_err("short uploads must fail");
            assert_eq!(error.code(), Code::InvalidArgument);
            assert_eq!(store.has(DigestInfo::try_new(HASH1, 78)?).await?, None);
        }
    }
    Ok(())
}

async fn make_verify_store_manager() -> Result<Arc<StoreManager>, Error> {
    let store_manager = Arc::new(StoreManager::new());
    store_manager.add_store(
        "main_cas",
        store_factory(
            &StoreSpec::Verify(Box::new(VerifySpec {
                verify_size: true,
                verify_hash: true,
                backend: StoreSpec::Memory(MemorySpec::default()),
            })),
            &store_manager,
            None,
        )
        .await?,
    )?;
    Ok(store_manager)
}

/// Builds a [`StoreManager`] whose `main_cas` store is a pure-passthrough
/// zstd compression over an in-memory backend, so the `ByteStream` zstd fast
/// paths are exercised end-to-end.
async fn make_zstd_store_manager() -> Result<Arc<StoreManager>, Error> {
    let store_manager = Arc::new(StoreManager::new());
    let temp_path = make_temp_path("bytestream-zstd-store");
    std::fs::create_dir_all(&temp_path)
        .map_err(|e| make_err!(Code::Internal, "Failed to create zstd temp dir: {e}"))?;
    let spec = StoreSpec::Compression(Box::new(CompressionSpec {
        backend: StoreSpec::Memory(MemorySpec::default()),
        compression_algorithm: CompressionAlgorithm::Zstd(ZstdConfig {
            temp_path,
            max_compressed_upload_size: 512 * 1024 * 1024,
            ..ZstdConfig::default()
        }),
    }));
    store_manager.add_store(
        "main_cas",
        store_factory(&spec, &store_manager, None).await?,
    )?;
    Ok(store_manager)
}

/// Gets the configured store's immediate wire-compression capability for
/// direct fast-path setup without coupling this service test to a store type.
fn wire_compression_store_of(store_manager: &StoreManager) -> Arc<dyn WireCompressionStore> {
    store_manager
        .get_store("main_cas")
        .expect("main_cas store missing")
        .wire_compression_store()
        .expect("main_cas store was not wire-compression capable")
}

fn make_bytestream_server(
    store_manager: &StoreManager,
    config: Option<Vec<WithInstanceName<ByteStreamConfig>>>,
) -> Result<ByteStreamServer, Error> {
    make_bytestream_server_with_remote_cache_compression(store_manager, config, false)
}

fn make_bytestream_server_with_remote_cache_compression(
    store_manager: &StoreManager,
    config: Option<Vec<WithInstanceName<ByteStreamConfig>>>,
    remote_cache_compression_enabled: bool,
) -> Result<ByteStreamServer, Error> {
    let config = config.unwrap_or_else(|| {
        vec![WithInstanceName {
            instance_name: "foo_instance_name".to_string(),
            config: ByteStreamConfig {
                cas_store: "main_cas".to_string(),
                persist_stream_on_disconnect_timeout_s: 0,
                compressed_upload_idle_timeout_s: 0,
                max_bytes_per_stream: 1024,
                ..Default::default()
            },
        }]
    });
    let remote_cache_compression_instances = if remote_cache_compression_enabled {
        RemoteCacheCompressionInstances::from_enabled_instance_names([
            "foo_instance_name".to_string()
        ])
    } else {
        RemoteCacheCompressionInstances::default()
    };
    ByteStreamServer::new(&config, store_manager, &remote_cache_compression_instances)
}

fn make_stream(
    encoding: Option<CompressionEncoding>,
) -> (mpsc::Sender<Frame<Bytes>>, Streaming<WriteRequest>) {
    let (tx, body) = ChannelBody::new();
    let mut codec = ProstCodec::<WriteRequest, WriteRequest>::default();
    let stream = Streaming::new_request(codec.decoder(), body, encoding, None);
    (tx, stream)
}

type JoinHandle = JoinHandleDropGuard<Result<Response<WriteResponse>, tonic::Status>>;

fn make_stream_and_writer_spawn(
    bs_server: Arc<ByteStreamServer>,
    encoding: Option<CompressionEncoding>,
) -> (mpsc::Sender<Frame<Bytes>>, JoinHandle) {
    let (tx, stream) = make_stream(encoding);
    let join_handle = spawn!("bs_server_write", async move {
        bs_server.write(Request::new(stream)).await
    });
    (tx, join_handle)
}

fn make_resource_name(data_len: impl core::fmt::Display) -> String {
    format!(
        "{}/uploads/{}/blobs/{}/{}",
        INSTANCE_NAME,
        "4dcec57e-1389-4ab5-b188-4a59f22ceb4b", // Randomly generated.
        HASH1,
        data_len,
    )
}

fn make_compressed_resource_name(
    uuid: &str,
    hash: &str,
    data_len: impl core::fmt::Display,
) -> String {
    make_compressed_resource_name_with_compressor("zstd", uuid, hash, data_len)
}

fn make_compressed_resource_name_with_compressor(
    compressor: &str,
    uuid: &str,
    hash: &str,
    data_len: impl core::fmt::Display,
) -> String {
    format!("{INSTANCE_NAME}/uploads/{uuid}/compressed-blobs/{compressor}/sha256/{hash}/{data_len}")
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn blake3_hex(data: &[u8]) -> String {
    let mut hasher = DigestHasherFunc::Blake3.hasher();
    hasher.update(data);
    hasher.finalize_digest().packed_hash().to_string()
}

async fn read_all_bytes(
    bs_server: &ByteStreamServer,
    read_request: ReadRequest,
) -> Result<Vec<u8>, tonic::Status> {
    let mut read_stream = bs_server
        .read(Request::new(read_request))
        .await?
        .into_inner();
    let mut data = Vec::new();
    while let Some(result_read_response) = read_stream.next().await {
        data.extend_from_slice(&result_read_response?.data);
    }
    Ok(data)
}

async fn server_and_client_stub(
    bs_server: ByteStreamServer,
    http_listener: HttpListener,
) -> (JoinHandleDropGuard<()>, ByteStreamClient<Channel>) {
    #[derive(Clone)]
    struct Executor;
    impl<F> hyper::rt::Executor<F> for Executor
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        fn execute(&self, fut: F) {
            background_spawn!("executor_spawn", fut);
        }
    }

    let (tx, rx) = unbounded_channel::<Result<DuplexStream, Error>>();
    let mut rx = UnboundedReceiverStream::new(rx);

    let server_spawn = spawn!("grpc_server", async move {
        let mut http = auto::Builder::new(Executor);
        http.http2()
            .initial_stream_window_size(http_listener.advanced_http.http2_stream_window())
            .initial_connection_window_size(http_listener.advanced_http.http2_connection_window())
            .max_concurrent_streams(http_listener.advanced_http.http2_concurrent_streams());
        let mut service = bs_server.into_service();
        // Done in nativelink.rs in real versions
        if http_listener.max_decoding_message_size != 0 {
            service = service.max_decoding_message_size(http_listener.max_decoding_message_size);
        }
        let grpc_service = tonic::service::Routes::new(service);

        let adapted_service = tower::ServiceBuilder::new()
            .map_request(|req: hyper::Request<hyper::body::Incoming>| {
                let (parts, body) = req.into_parts();
                let body = body
                    .map_err(|e| tonic::Status::internal(e.to_string()))
                    .boxed_unsync();
                hyper::Request::from_parts(parts, body)
            })
            .service(grpc_service);

        let hyper_service = TowerToHyperService::new(adapted_service);

        while let Some(stream) = rx.next().await {
            http.serve_connection_with_upgrades(
                TokioIo::new(stream.expect("Failed to get stream")),
                hyper_service.clone(),
            )
            .await
            .expect("Connection failed");
        }
    });

    // Note: This is a dummy address, it will not actually connect to it,
    // instead it will be connecting via mpsc.
    let channel = Endpoint::try_from("http://[::]:50051")
        .unwrap()
        .executor(Executor)
        .connect_with_connector(service_fn(move |_: Uri| {
            let tx = tx.clone();
            async move {
                const MAX_BUFFER_SIZE: usize = 4096;
                let (client, server) = tokio::io::duplex(MAX_BUFFER_SIZE);
                tx.send(Ok(server)).unwrap();
                Result::<_, Error>::Ok(TokioIo::new(client))
            }
        }))
        .await
        .unwrap();

    let client = ByteStreamClient::new(channel);

    (server_spawn, client)
}

#[nativelink_test]
pub async fn chunked_stream_receives_all_data() -> Result<(), Box<dyn core::error::Error>> {
    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    // Setup stream.
    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server, Some(CompressionEncoding::Gzip));

    // Send data.
    let raw_data = {
        // Chunk our data into two chunks to simulate something a client
        // might do.
        const BYTE_SPLIT_OFFSET: usize = 8;

        let raw_data = b"12456789abcdefghijk";

        let resource_name = format!(
            "{}/uploads/{}/blobs/{}/{}",
            INSTANCE_NAME,
            "4dcec57e-1389-4ab5-b188-4a59f22ceb4b", // Randomly generated.
            HASH1,
            raw_data.len()
        );
        let mut write_request = WriteRequest {
            resource_name,
            write_offset: 0,
            finish_write: false,
            data: vec![].into(),
        };
        // Write first chunk of data.
        write_request.write_offset = 0;
        write_request.data = raw_data[..BYTE_SPLIT_OFFSET].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;

        // Write empty set of data (clients are allowed to do this.
        write_request.write_offset = BYTE_SPLIT_OFFSET.try_into().unwrap_or(i64::MAX);
        write_request.data = vec![].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;

        // Write final bit of data.
        write_request.write_offset = BYTE_SPLIT_OFFSET.try_into().unwrap_or(i64::MAX);
        write_request.data = raw_data[BYTE_SPLIT_OFFSET..].into();
        write_request.finish_write = true;
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;

        raw_data
    };
    // Check results of server.
    {
        // One for spawn() future and one for result.
        let server_result = join_handle
            .await
            .expect("Failed to join")
            .expect("Failed write");
        let committed_size = usize::try_from(server_result.into_inner().committed_size)
            .or(Err("Cant convert i64 to usize"))?;
        assert_eq!(committed_size, raw_data.len());

        // Now lets check our store to ensure it was written with proper data.
        assert!(
            store
                .has(DigestInfo::try_new(HASH1, raw_data.len())?)
                .await?
                .is_some(),
            "Not found in store",
        );
        let store_data = store
            .get_part_unchunked(DigestInfo::try_new(HASH1, raw_data.len())?, 0, None)
            .await?;
        assert_eq!(
            core::str::from_utf8(&store_data),
            core::str::from_utf8(raw_data),
            "Expected store to have been updated to new value"
        );
    }

    Ok(())
}

#[nativelink_test]
pub async fn sha256_write_without_digest_segment_populates_cache()
-> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &[u8] = b"sha256 cache entry without a digest segment";

    let hash = sha256_hex(WRITE_DATA);
    let store_manager = make_verify_store_manager().await?;
    let bs_server = Arc::new(make_bytestream_server(&store_manager, None)?);
    let write_resource_name = format!(
        "{INSTANCE_NAME}/uploads/2dccbdca-8d6f-490c-8748-b3c723cf67a8/blobs/{hash}/{}",
        WRITE_DATA.len()
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: write_resource_name,
        write_offset: 0,
        finish_write: true,
        data: WRITE_DATA.to_vec().into(),
    })?))
    .await?;
    drop(tx);
    join_handle.await??;

    let cached_data = read_all_bytes(
        &bs_server,
        ReadRequest {
            resource_name: format!("{INSTANCE_NAME}/blobs/{hash}/{}", WRITE_DATA.len()),
            read_offset: 0,
            read_limit: 0,
        },
    )
    .await?;
    assert_eq!(cached_data, WRITE_DATA);
    Ok(())
}

#[nativelink_test]
pub async fn explicit_blake3_write_overrides_sha256_default_with_warning()
-> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &[u8] = b"content hashed with blake3";

    let hash = blake3_hex(WRITE_DATA);
    let digest = DigestInfo::try_new(&hash, WRITE_DATA.len())?;
    let store_manager = make_verify_store_manager().await?;
    let bs_server = Arc::new(make_bytestream_server(&store_manager, None)?);
    let store = store_manager.get_store("main_cas").unwrap();
    let resource_name = format!(
        "{INSTANCE_NAME}/uploads/9eb44e87-1320-40e7-9154-bf19f3fdf94a/blobs/blake3/{hash}/{}",
        WRITE_DATA.len()
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server, None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: true,
        data: WRITE_DATA.to_vec().into(),
    })?))
    .await?;
    drop(tx);

    join_handle.await??;
    assert_eq!(store.get_part_unchunked(digest, 0, None).await?, WRITE_DATA);
    assert!(logs_contain(
        "clients using different digest functions generate different cache keys and will not share cache hits"
    ));
    Ok(())
}

#[nativelink_test]
pub async fn resumed_blake3_write_keeps_declared_digest_function()
-> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &[u8] = b"resumed content hashed with blake3";
    const BYTE_SPLIT_OFFSET: usize = 12;

    let hash = blake3_hex(WRITE_DATA);
    let digest = DigestInfo::try_new(&hash, WRITE_DATA.len())?;
    let store_manager = make_verify_store_manager().await?;
    let bs_server = Arc::new(make_bytestream_server(&store_manager, None)?);
    let store = store_manager.get_store("main_cas").unwrap();
    let resource_name = format!(
        "{INSTANCE_NAME}/uploads/4dcec57e-1389-4ab5-b188-4a59f22ceb4b/blobs/blake3/{hash}/{}",
        WRITE_DATA.len()
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: false,
        data: WRITE_DATA[..BYTE_SPLIT_OFFSET].to_vec().into(),
    })?))
    .await?;
    drop(tx);
    assert!(
        join_handle.await?.is_err(),
        "the disconnected partial write should remain resumable"
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server, None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: BYTE_SPLIT_OFFSET.try_into()?,
        finish_write: true,
        data: WRITE_DATA[BYTE_SPLIT_OFFSET..].to_vec().into(),
    })?))
    .await?;
    drop(tx);

    join_handle.await??;
    assert_eq!(store.get_part_unchunked(digest, 0, None).await?, WRITE_DATA);
    Ok(())
}

#[nativelink_test]
pub async fn resume_write_success() -> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";

    // Chunk our data into two chunks to simulate something a client
    // might do.
    const BYTE_SPLIT_OFFSET: usize = 8;

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server.clone(), Some(CompressionEncoding::Gzip));

    let resource_name = format!(
        "{}/uploads/{}/blobs/{}/{}",
        INSTANCE_NAME,
        "4dcec57e-1389-4ab5-b188-4a59f22ceb4b", // Randomly generated.
        HASH1,
        WRITE_DATA.len()
    );
    let mut write_request = WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: false,
        data: vec![].into(),
    };
    {
        // Write first chunk of data.
        write_request.write_offset = 0;
        write_request.data = WRITE_DATA[..BYTE_SPLIT_OFFSET].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Now disconnect our stream.
        drop(tx);
        let result = join_handle.await.expect("Failed to join");
        assert_eq!(result.is_err(), true, "Expected error to be returned");
    }
    // Now reconnect.
    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server, Some(CompressionEncoding::Gzip));
    {
        // Write the remainder of our data.
        write_request.write_offset = BYTE_SPLIT_OFFSET.try_into().unwrap_or(i64::MAX);
        write_request.finish_write = true;
        write_request.data = WRITE_DATA[BYTE_SPLIT_OFFSET..].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Now disconnect our stream.
        drop(tx);
        join_handle
            .await
            .expect("Failed to join")
            .expect("Failed write");
    }
    {
        // Check to make sure our store recorded the data properly.
        let digest = DigestInfo::try_new(HASH1, WRITE_DATA.len())?;
        assert_eq!(
            store.get_part_unchunked(digest, 0, None).await?,
            WRITE_DATA,
            "Data written to store did not match expected data",
        );
    }
    Ok(())
}

#[nativelink_test]
pub async fn restart_write_success() -> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";

    // Chunk our data into two chunks to simulate something a client
    // might do.
    const BYTE_SPLIT_OFFSET: usize = 8;

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server.clone(), Some(CompressionEncoding::Gzip));

    let resource_name = format!(
        "{}/uploads/{}/blobs/{}/{}",
        INSTANCE_NAME,
        "4dcec57e-1389-4ab5-b188-4a59f22ceb4b", // Randomly generated.
        HASH1,
        WRITE_DATA.len()
    );
    let mut write_request = WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: false,
        data: vec![].into(),
    };
    {
        // Write first chunk of data.
        write_request.write_offset = 0;
        write_request.data = WRITE_DATA[..BYTE_SPLIT_OFFSET].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Now disconnect our stream.
        drop(tx);
        let result = join_handle.await.expect("Failed to join");
        assert_eq!(result.is_err(), true, "Expected error to be returned");
    }
    // Now reconnect.
    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server, Some(CompressionEncoding::Gzip));
    {
        // Write first chunk of data again.
        write_request.write_offset = 0;
        write_request.data = WRITE_DATA[..BYTE_SPLIT_OFFSET].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Write the remainder of our data.
        write_request.write_offset = BYTE_SPLIT_OFFSET.try_into().unwrap_or(i64::MAX);
        write_request.finish_write = true;
        write_request.data = WRITE_DATA[BYTE_SPLIT_OFFSET..].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Now disconnect our stream.
        drop(tx);
        let result = join_handle.await.expect("Failed to join");
        assert!(result.is_ok(), "Expected success to be returned");
    }
    {
        // Check to make sure our store recorded the data properly.
        let digest = DigestInfo::try_new(HASH1, WRITE_DATA.len())?;
        assert_eq!(
            store.get_part_unchunked(digest, 0, None).await?,
            WRITE_DATA,
            "Data written to store did not match expected data",
        );
    }
    Ok(())
}

#[nativelink_test]
pub async fn restart_mid_stream_write_success() -> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";

    // Chunk our data into two chunks to simulate something a client
    // might do.
    const BYTE_SPLIT_OFFSET: usize = 8;

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server.clone(), Some(CompressionEncoding::Gzip));

    let resource_name = format!(
        "{}/uploads/{}/blobs/{}/{}",
        INSTANCE_NAME,
        "4dcec57e-1389-4ab5-b188-4a59f22ceb4b", // Randomly generated.
        HASH1,
        WRITE_DATA.len()
    );
    let mut write_request = WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: false,
        data: vec![].into(),
    };
    {
        // Write first chunk of data.
        write_request.write_offset = 0;
        write_request.data = WRITE_DATA[..BYTE_SPLIT_OFFSET].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Now disconnect our stream.
        drop(tx);
        let result = join_handle.await.expect("Failed to join");
        assert_eq!(result.is_err(), true, "Expected error to be returned");
    }
    // Now reconnect.
    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server, Some(CompressionEncoding::Gzip));
    {
        // Write some of the first chunk of data again.
        write_request.write_offset = 2;
        write_request.data = WRITE_DATA[2..BYTE_SPLIT_OFFSET].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Write the remainder of our data.
        write_request.write_offset = BYTE_SPLIT_OFFSET.try_into().unwrap_or(i64::MAX);
        write_request.finish_write = true;
        write_request.data = WRITE_DATA[BYTE_SPLIT_OFFSET..].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Now disconnect our stream.
        drop(tx);
        let result = join_handle.await.expect("Failed to join");
        assert!(result.is_ok(), "Expected success to be returned");
    }
    {
        // Check to make sure our store recorded the data properly.
        let digest = DigestInfo::try_new(HASH1, WRITE_DATA.len())?;
        assert_eq!(
            store.get_part_unchunked(digest, 0, None).await?,
            WRITE_DATA,
            "Data written to store did not match expected data",
        );
    }
    Ok(())
}

#[nativelink_test]
pub async fn ensure_write_is_not_done_until_write_request_is_set()
-> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    // Setup stream.
    let (tx, stream) = make_stream(Some(CompressionEncoding::Gzip));
    let mut write_fut = bs_server.write(Request::new(stream));

    let resource_name = make_resource_name(WRITE_DATA.len());
    let mut write_request = WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: false,
        data: vec![].into(),
    };
    {
        // Write our data.
        write_request.write_offset = 0;
        write_request.data = WRITE_DATA[..].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    // Note: We have to pull multiple times because there are multiple futures
    // joined onto this one future and we need to ensure we run the state machine as
    // far as possible.
    for _ in 0..100 {
        assert!(
            poll!(&mut write_fut).is_pending(),
            "Expected the future to not be completed yet"
        );
    }
    {
        // Write our EOF.
        write_request.write_offset = WRITE_DATA.len().try_into().unwrap_or(i64::MAX);
        write_request.finish_write = true;
        write_request.data.clear();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    let mut result = None;
    for _ in 0..100 {
        if let Poll::Ready(r) = poll!(&mut write_fut) {
            result = Some(r);
            break;
        }
    }
    {
        // Check our results.
        assert_eq!(
            result
                .err_tip(|| "bs_server.write never returned a value")?
                .err_tip(|| "bs_server.write returned an error")?
                .into_inner(),
            WriteResponse {
                committed_size: WRITE_DATA.len().try_into().unwrap_or(i64::MAX)
            },
            "Expected Responses to match"
        );
    }
    {
        // Check to make sure our store recorded the data properly.
        let digest = DigestInfo::try_new(HASH1, WRITE_DATA.len())?;
        assert_eq!(
            store.get_part_unchunked(digest, 0, None).await?,
            WRITE_DATA,
            "Data written to store did not match expected data",
        );
    }
    Ok(())
}

#[nativelink_test]
pub async fn zstd_write_committed_size_matches_wire_bytes()
-> Result<(), Box<dyn core::error::Error>> {
    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let raw_data = "zstd ByteStream committed_size regression ".repeat(256);
    let compressed_data = zstd::bulk::compress(raw_data.as_bytes(), 3)?;
    assert!(
        compressed_data.len() < raw_data.len(),
        "test data must compress to reproduce the committed_size mismatch"
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server, None);
    let hash = sha256_hex(raw_data.as_bytes());
    let resource_name = make_compressed_resource_name(
        "4dcec57e-1389-4ab5-b188-4a59f22ceb4b",
        &hash,
        raw_data.len(),
    );
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: true,
        data: compressed_data.clone().into(),
    })?))
    .await?;

    let server_result = join_handle
        .await
        .expect("Failed to join")
        .expect("Failed write");

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?.as_ref(),
        raw_data.as_bytes(),
        "server should store the decompressed bytes"
    );

    let committed_size = server_result.into_inner().committed_size;
    assert!(
        committed_size == -1
            || committed_size == compressed_data.len().try_into().unwrap_or(i64::MAX),
        "compressed write committed_size must be -1 or the compressed byte count {}; got {} for uncompressed size {}",
        compressed_data.len(),
        committed_size,
        raw_data.len()
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_write_allows_wire_bytes_larger_than_digest_size()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = b"x";
    let compressed_data = zstd::bulk::compress(raw_data, 3)?;
    assert!(
        compressed_data.len() > raw_data.len(),
        "test data must expand when compressed to cover compressed wire sizes larger than the digest"
    );

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server, None);
    let hash = sha256_hex(raw_data);
    let resource_name = make_compressed_resource_name(
        "4dcec57e-1389-4ab5-b188-4a59f22ceb4c",
        &hash,
        raw_data.len(),
    );
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: true,
        data: compressed_data.clone().into(),
    })?))
    .await?;

    let server_result = join_handle
        .await
        .expect("Failed to join")
        .expect("Failed write");

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?.as_ref(),
        raw_data,
        "server should store the decompressed bytes"
    );

    assert_eq!(
        server_result.into_inner().committed_size,
        compressed_data.len().try_into().unwrap_or(i64::MAX),
        "compressed write should report the compressed wire byte count"
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_write_rejected_when_remote_cache_compression_disabled()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = b"compression disabled";
    let compressed_data = zstd::bulk::compress(raw_data, 3)?;

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server, None);
    let hash = sha256_hex(raw_data);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: make_compressed_resource_name(
            "4dcec57e-1389-4ab5-b188-4a59f22ceb54",
            &hash,
            raw_data.len(),
        ),
        write_offset: 0,
        finish_write: true,
        data: compressed_data.into(),
    })?))
    .await?;

    let Err(status) = join_handle.await.expect("Failed to join") else {
        panic!("zstd write should fail when remote cache compression is disabled");
    };
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status
            .message()
            .contains("Remote cache compression is not supported"),
        "unexpected error: {}",
        status.message()
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_write_rejects_decompressed_digest_mismatch()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = b"valid zstd payload with wrong digest";
    let compressed_data = zstd::bulk::compress(raw_data, 3)?;

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server, None);
    let wrong_hash = sha256_hex(b"different data");
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: make_compressed_resource_name(
            "4dcec57e-1389-4ab5-b188-4a59f22ceb55",
            &wrong_hash,
            raw_data.len(),
        ),
        write_offset: 0,
        finish_write: true,
        data: compressed_data.into(),
    })?))
    .await?;

    let Err(status) = join_handle.await.expect("Failed to join") else {
        panic!("zstd write should fail when decompressed digest mismatches");
    };
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status.message().contains("Decompressed digest"),
        "unexpected error: {}",
        status.message()
    );

    Ok(())
}

#[nativelink_test]
pub async fn compressed_blobs_identity_write_and_read_use_identity_path()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = Bytes::from_static(b"identity compressed-blobs payload");
    let hash = sha256_hex(raw_data.as_ref());

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: make_compressed_resource_name_with_compressor(
            "identity",
            "4dcec57e-1389-4ab5-b188-4a59f22ceb56",
            &hash,
            raw_data.len(),
        ),
        write_offset: 0,
        finish_write: true,
        data: raw_data.clone(),
    })?))
    .await?;

    let server_result = join_handle
        .await
        .expect("Failed to join")
        .expect("Failed write");
    assert_eq!(
        server_result.into_inner().committed_size,
        raw_data.len().try_into().unwrap_or(i64::MAX)
    );

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        raw_data,
        "identity compressed-blobs write should store raw bytes"
    );

    let read_data = read_all_bytes(
        bs_server.as_ref(),
        ReadRequest {
            resource_name: format!(
                "{}/compressed-blobs/identity/{}/{}",
                INSTANCE_NAME,
                hash,
                raw_data.len()
            ),
            read_offset: 0,
            read_limit: raw_data.len().try_into().unwrap_or(i64::MAX),
        },
    )
    .await?;

    assert_eq!(read_data.as_slice(), raw_data.as_ref());

    Ok(())
}

#[nativelink_test]
pub async fn zstd_write_streams_chunked_compressed_upload()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = "streamed zstd upload ".repeat(4096);
    let compressed_data = zstd::bulk::compress(raw_data.as_bytes(), 3)?;
    assert!(
        compressed_data.len() > 16,
        "test data must produce multiple compressed chunks"
    );

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server, None);
    let hash = sha256_hex(raw_data.as_bytes());
    let resource_name = make_compressed_resource_name(
        "4dcec57e-1389-4ab5-b188-4a59f22ceb4d",
        &hash,
        raw_data.len(),
    );

    let mut write_offset = 0usize;
    while write_offset < compressed_data.len() {
        let end = (write_offset + 7).min(compressed_data.len());
        tx.send(Frame::data(encode_stream_proto(&WriteRequest {
            resource_name: resource_name.clone(),
            write_offset: write_offset.try_into().unwrap_or(i64::MAX),
            finish_write: end == compressed_data.len(),
            data: Bytes::copy_from_slice(&compressed_data[write_offset..end]),
        })?))
        .await?;
        write_offset = end;
    }

    let server_result = join_handle
        .await
        .expect("Failed to join")
        .expect("Failed write");
    assert_eq!(
        server_result.into_inner().committed_size,
        compressed_data.len().try_into().unwrap_or(i64::MAX)
    );

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?.as_ref(),
        raw_data.as_bytes()
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_write_rejects_mismatched_compressed_write_offset_before_decompressing()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = b"offset check";

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server, None);
    let hash = sha256_hex(raw_data);
    let resource_name = make_compressed_resource_name(
        "4dcec57e-1389-4ab5-b188-4a59f22ceb50",
        &hash,
        raw_data.len(),
    );
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: 1,
        finish_write: true,
        data: Bytes::from_static(b"not zstd"),
    })?))
    .await?;

    let status = join_handle
        .await
        .expect("Failed to join")
        .expect_err("Expected compressed write to fail");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status.message().contains("out of order compressed data"),
        "unexpected error: {}",
        status.message()
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_write_query_status_restarts_interrupted_upload_at_zero()
-> Result<(), Box<dyn core::error::Error>> {
    check_compressed_upload_restart(make_store_manager().await?).await
}

#[nativelink_test]
async fn zstd_store_query_status_restarts_interrupted_upload_at_zero()
-> Result<(), Box<dyn core::error::Error>> {
    check_compressed_upload_restart(make_zstd_store_manager().await?).await
}

async fn check_compressed_upload_restart(
    store_manager: Arc<StoreManager>,
) -> Result<(), Box<dyn core::error::Error>> {
    let raw_data = "compressed query progress ".repeat(128);
    let compressed_data = zstd::bulk::compress(raw_data.as_bytes(), 3)?;
    let first_chunk_len = compressed_data.len() / 2;
    assert!(first_chunk_len > 0);

    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    // The first attempt sends half the blob and then goes quiet, as a client
    // whose connection dropped does before the server notices the stream ended.
    let (stalled_tx, stalled_join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    let hash = sha256_hex(raw_data.as_bytes());
    let resource_name = make_compressed_resource_name(
        "4dcec57e-1389-4ab5-b188-4a59f22ceb51",
        &hash,
        raw_data.len(),
    );
    let partial = Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: false,
        data: Bytes::copy_from_slice(&compressed_data[..first_chunk_len]),
    })?);
    stalled_tx.send(partial).await?;

    // However much of that half the server has decoded, the only offset a new
    // Write can resume a compressed upload at is 0.
    for _ in 0..100 {
        yield_now().await;
        let response = bs_server
            .query_write_status(Request::new(QueryWriteStatusRequest {
                resource_name: resource_name.clone(),
            }))
            .await?
            .into_inner();
        assert_eq!(
            response,
            QueryWriteStatusResponse {
                committed_size: 0,
                complete: false,
            }
        );
    }

    // The client retries from the offset it was given, while the first stream
    // is still open, and the retry completes.
    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    let complete = Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: true,
        data: compressed_data.clone().into(),
    })?);
    tx.send(complete).await?;
    let server_result = join_handle
        .await
        .expect("Failed to join")
        .expect("Failed write");
    assert_eq!(
        server_result.into_inner().committed_size,
        compressed_data.len().try_into().unwrap_or(i64::MAX)
    );

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?.as_ref(),
        raw_data.as_bytes()
    );

    drop(stalled_tx);
    drop(stalled_join_handle.await.expect("Failed to join"));

    Ok(())
}

#[nativelink_test]
pub async fn out_of_order_data_fails() -> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";

    // Chunk our data into two chunks to simulate something a client
    // might do.
    const BYTE_SPLIT_OFFSET: usize = 8;

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );

    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server, Some(CompressionEncoding::Gzip));

    let resource_name = make_resource_name(WRITE_DATA.len());
    let mut write_request = WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: false,
        data: vec![].into(),
    };
    {
        // Write first chunk of data.
        write_request.write_offset = 0;
        write_request.data = WRITE_DATA[..BYTE_SPLIT_OFFSET].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    {
        // Write data it already has.
        write_request.write_offset = (BYTE_SPLIT_OFFSET - 1).try_into().unwrap_or(i64::MAX);
        write_request.data = WRITE_DATA[(BYTE_SPLIT_OFFSET - 1)..].into();
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
    }
    assert!(
        join_handle.await.expect("Failed to join").is_err(),
        "Expected error to be returned"
    );
    {
        // Make sure stream was closed.
        write_request.write_offset = (BYTE_SPLIT_OFFSET - 1).try_into().unwrap_or(i64::MAX);
        write_request.data = WRITE_DATA[(BYTE_SPLIT_OFFSET - 1)..].into();
        assert!(
            tx.send(Frame::data(encode_stream_proto(&write_request)?))
                .await
                .is_err(),
            "Expected error to be returned"
        );
    }
    Ok(())
}

#[nativelink_test]
pub async fn upload_zero_byte_chunk() -> Result<(), Box<dyn core::error::Error>> {
    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server, Some(CompressionEncoding::Gzip));

    let resource_name = make_resource_name(0);
    let write_request = WriteRequest {
        resource_name,
        write_offset: 0,
        finish_write: true,
        data: vec![].into(),
    };

    {
        // Write our zero byte data.
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
        // Wait for stream to finish.
        join_handle
            .await
            .expect("Failed to join")
            .expect("Failed write");
    }
    {
        // Check to make sure our store recorded the data properly.
        let data = store
            .get_part_unchunked(DigestInfo::try_new(HASH1, 0)?, 0, None)
            .await?;
        assert_eq!(data, "", "Expected data to exist and be empty");
    }
    Ok(())
}

#[nativelink_test]
pub async fn disallow_negative_write_offset() -> Result<(), Box<dyn core::error::Error>> {
    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );

    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server, Some(CompressionEncoding::Gzip));

    let resource_name = make_resource_name(0);
    let write_request = WriteRequest {
        resource_name,
        write_offset: -1,
        finish_write: true,
        data: vec![].into(),
    };

    {
        // Write our zero byte data.
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
        // Expect the write command to fail.
        assert!(join_handle.await.expect("Failed to join").is_err());
    }
    Ok(())
}

#[nativelink_test]
pub async fn out_of_sequence_write() -> Result<(), Box<dyn core::error::Error>> {
    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );

    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server, Some(CompressionEncoding::Gzip));

    let resource_name = make_resource_name(100);
    let write_request = WriteRequest {
        resource_name,
        write_offset: 10,
        finish_write: false,
        data: "TEST".into(),
    };

    {
        // Write our zero byte data.
        tx.send(Frame::data(encode_stream_proto(&write_request)?))
            .await?;
        // Expect the write command to fail.
        assert!(join_handle.await.expect("Failed to join").is_err());
    }
    Ok(())
}

#[nativelink_test]
pub async fn chunked_stream_reads_small_set_of_data() -> Result<(), Box<dyn core::error::Error>> {
    const VALUE1: &str = "12456789abcdefghijk";

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;

    let read_request = ReadRequest {
        resource_name: format!("{}/blobs/{}/{}", INSTANCE_NAME, HASH1, VALUE1.len()),
        read_offset: 0,
        read_limit: VALUE1.len().try_into().unwrap_or(i64::MAX),
    };
    let mut read_stream = bs_server
        .read(Request::new(read_request))
        .await?
        .into_inner();
    {
        let mut roundtrip_data = Vec::with_capacity(VALUE1.len());
        while let Some(result_read_response) = read_stream.next().await {
            roundtrip_data.append(&mut result_read_response?.data.to_vec());
        }
        assert_eq!(
            roundtrip_data,
            VALUE1.as_bytes(),
            "Expected response to match what is in store"
        );
    }

    assert!(logs_contain(
        "Starting bytestream request resource_name=\"foo_instance_name/blobs/0123456789abcdef000000000000000000000000000000000123456789abcdef/19\" instance_name=\"foo_instance_name\" expected_size=19"
    ));

    logs_assert(|lines| {
        for line in lines {
            // elapsed value varies due to timing, so can't exact match
            if line.contains("Completed bytestream request elapsed=") && line.contains("resource_name=\"foo_instance_name/blobs/0123456789abcdef000000000000000000000000000000000123456789abcdef/19\" instance_name=\"foo_instance_name\" expected_size=19") {
                return Ok(());
            }
        }
        Err("No completion log!".into())
    });

    Ok(())
}

#[nativelink_test]
pub async fn zstd_read_returns_compressed_bytes_that_decompress_to_stored_blob()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = Bytes::from("zstd ByteStream compressed read ".repeat(256));
    let hash = sha256_hex(raw_data.as_ref());

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    store.update_oneshot(digest, raw_data.clone()).await?;

    let read_request = ReadRequest {
        resource_name: format!(
            "{}/compressed-blobs/zstd/{}/{}",
            INSTANCE_NAME,
            hash,
            raw_data.len()
        ),
        read_offset: 0,
        read_limit: 0,
    };
    let mut read_stream = bs_server
        .read(Request::new(read_request))
        .await?
        .into_inner();

    let mut compressed_data = Vec::new();
    while let Some(result_read_response) = read_stream.next().await {
        compressed_data.extend_from_slice(&result_read_response?.data);
    }

    assert!(
        !compressed_data.is_empty(),
        "Expected compressed read response to contain data"
    );
    assert_ne!(
        compressed_data.as_slice(),
        raw_data.as_ref(),
        "Expected compressible test data to differ from zstd wire bytes"
    );

    let decompressed_data = zstd::bulk::decompress(&compressed_data, raw_data.len())?;
    assert_eq!(
        decompressed_data.as_slice(),
        raw_data.as_ref(),
        "Expected decompressed read response to match stored raw blob"
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_read_rejected_when_remote_cache_compression_disabled()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = Bytes::from_static(b"compression disabled read");
    let hash = sha256_hex(raw_data.as_ref());

    let store_manager = make_store_manager().await?;
    let bs_server =
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server");

    let Err(status) = bs_server
        .read(Request::new(ReadRequest {
            resource_name: format!(
                "{}/compressed-blobs/zstd/{}/{}",
                INSTANCE_NAME,
                hash,
                raw_data.len()
            ),
            read_offset: 0,
            read_limit: 0,
        }))
        .await
    else {
        panic!("zstd read should fail when remote cache compression is disabled");
    };

    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status
            .message()
            .contains("Remote cache compression is not supported"),
        "unexpected error: {}",
        status.message()
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_read_chunks_compressed_wire_bytes_by_configured_stream_size()
-> Result<(), Box<dyn core::error::Error>> {
    const MAX_BYTES_PER_STREAM: usize = 1;

    let raw_data = Bytes::from("zstd ByteStream compressed chunked read ".repeat(256));
    let hash = sha256_hex(raw_data.as_ref());

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(
            store_manager.as_ref(),
            Some(vec![WithInstanceName {
                instance_name: INSTANCE_NAME.to_string(),
                config: ByteStreamConfig {
                    cas_store: "main_cas".to_string(),
                    max_bytes_per_stream: MAX_BYTES_PER_STREAM,
                    ..Default::default()
                },
            }]),
            true,
        )
        .expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    store.update_oneshot(digest, raw_data.clone()).await?;

    let read_request = ReadRequest {
        resource_name: format!(
            "{}/compressed-blobs/zstd/{}/{}",
            INSTANCE_NAME,
            hash,
            raw_data.len()
        ),
        read_offset: 0,
        read_limit: 0,
    };
    let mut read_stream = bs_server
        .read(Request::new(read_request))
        .await?
        .into_inner();

    let mut compressed_data = Vec::new();
    let mut chunk_lengths = Vec::new();
    while let Some(result_read_response) = read_stream.next().await {
        let data = result_read_response?.data;
        chunk_lengths.push(data.len());
        compressed_data.extend_from_slice(&data);
    }

    assert!(
        chunk_lengths.len() > 1,
        "Expected compressed read response to be split into multiple chunks"
    );
    assert!(
        chunk_lengths
            .iter()
            .all(|chunk_len| *chunk_len <= MAX_BYTES_PER_STREAM),
        "Expected compressed read chunks {chunk_lengths:?} to respect max_bytes_per_stream {MAX_BYTES_PER_STREAM}"
    );

    let decompressed_data = zstd::bulk::decompress(&compressed_data, raw_data.len())?;
    assert_eq!(
        decompressed_data.as_slice(),
        raw_data.as_ref(),
        "Expected decompressed chunked read response to match stored raw blob"
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_read_offset_applies_to_uncompressed_blob()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = Bytes::from(
        (0usize..4096)
            .map(|i| u8::try_from((i * 31 + i / 7) % 251).expect("modulo 251 fits in u8"))
            .collect::<Vec<_>>(),
    );
    let hash = sha256_hex(raw_data.as_ref());

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    store.update_oneshot(digest, raw_data.clone()).await?;

    let read_offset = 13usize;

    let ranged_data = read_all_bytes(
        bs_server.as_ref(),
        ReadRequest {
            resource_name: format!(
                "{}/compressed-blobs/zstd/{}/{}",
                INSTANCE_NAME,
                hash,
                raw_data.len()
            ),
            read_offset: read_offset.try_into().unwrap_or(i64::MAX),
            read_limit: 0,
        },
    )
    .await?;

    let decompressed_data = zstd::bulk::decompress(&ranged_data, raw_data.len() - read_offset)?;
    assert_eq!(
        decompressed_data.as_slice(),
        &raw_data.as_ref()[read_offset..],
        "Expected read_offset to apply to the uncompressed blob before compression"
    );

    Ok(())
}

#[nativelink_test]
pub async fn zstd_read_rejects_nonzero_read_limit() -> Result<(), Box<dyn core::error::Error>> {
    let raw_data = Bytes::from(
        (0usize..8192)
            .map(|i| u8::try_from((i * 17 + i / 3) % 251).expect("modulo 251 fits in u8"))
            .collect::<Vec<_>>(),
    );
    let hash = sha256_hex(raw_data.as_ref());

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    store.update_oneshot(digest, raw_data.clone()).await?;

    let Err(status) = bs_server
        .read(Request::new(ReadRequest {
            resource_name: format!(
                "{}/compressed-blobs/zstd/{}/{}",
                INSTANCE_NAME,
                hash,
                raw_data.len()
            ),
            read_offset: 0,
            read_limit: 1,
        }))
        .await
    else {
        panic!("compressed read with read_limit should fail");
    };

    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status.message().contains("read_limit must be 0"),
        "unexpected error: {}",
        status.message()
    );

    Ok(())
}

#[nativelink_test]
pub async fn chunked_stream_reads_10mb_of_data() -> Result<(), Box<dyn core::error::Error>> {
    const DATA_SIZE: usize = 10_000_000;

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();

    let mut raw_data = vec![41u8; DATA_SIZE];
    // Change just a few bits to ensure we don't get same packet
    // over and over.
    raw_data[5] = 42u8;
    raw_data[DATA_SIZE - 2] = 43u8;

    let data_len = raw_data.len();
    let digest = DigestInfo::try_new(HASH1, data_len)?;
    store
        .update_oneshot(digest, raw_data.clone().into())
        .await?;

    let read_request = ReadRequest {
        resource_name: format!("{}/blobs/{}/{}", INSTANCE_NAME, HASH1, raw_data.len()),
        read_offset: 0,
        read_limit: raw_data.len().try_into().unwrap_or(i64::MAX),
    };
    let mut read_stream = bs_server
        .read(Request::new(read_request))
        .await?
        .into_inner();
    {
        let mut roundtrip_data = Vec::with_capacity(raw_data.len());
        assert!(
            !raw_data.is_empty(),
            "Expected at least one byte to be sent"
        );
        while let Some(result_read_response) = read_stream.next().await {
            roundtrip_data.append(&mut result_read_response?.data.to_vec());
        }
        assert_eq!(
            roundtrip_data, raw_data,
            "Expected response to match what is in store"
        );
    }
    Ok(())
}

// An unknown instance name is a bad argument, not a server fault. Bazel
// retries INTERNAL with backoff but fails fast on INVALID_ARGUMENT.
#[nativelink_test]
pub async fn read_unknown_instance_is_invalid_argument() -> Result<(), Box<dyn core::error::Error>>
{
    let store_manager = make_store_manager().await?;
    let bs_server = make_bytestream_server(store_manager.as_ref(), None)?;
    let Err(status) = bs_server
        .read(Request::new(ReadRequest {
            resource_name: format!("unknown_instance/blobs/{HASH1}/55"),
            read_offset: 0,
            read_limit: 0,
        }))
        .await
    else {
        panic!("a read for an unknown instance must fail");
    };
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    Ok(())
}

/// A bug was found in early development where we could deadlock when reading a stream if the
/// store backend resulted in an error. This was because we were not shutting down the stream
/// when on the backend store error which caused the `AsyncReader` to block forever because the
/// stream was never shutdown.
#[nativelink_test]
pub async fn read_with_not_found_does_not_deadlock() -> Result<(), Error> {
    let store_manager = make_store_manager()
        .await
        .err_tip(|| "Couldn't get store manager")?;
    let mut read_stream = {
        let bs_server = make_bytestream_server(store_manager.as_ref(), None)
            .err_tip(|| "Couldn't make store")?;
        let read_request = ReadRequest {
            resource_name: format!(
                "{}/blobs/{}/{}",
                INSTANCE_NAME,
                HASH1,
                55, // Dummy value
            ),
            read_offset: 0,
            read_limit: 55,
        };
        // This should fail because there's no data in the store yet.
        bs_server
            .read(Request::new(read_request))
            .await
            .err_tip(|| "Couldn't send read")?
            .into_inner()
    };
    // We need to give a chance for the other spawns to do some work before we poll.
    yield_now().await;
    {
        let result_fut = read_stream.next();

        let result = result_fut.await.err_tip(|| "Expected result to be ready")?;
        let expected_err_str = "code: 'Some requested entity was not found', message: \"Key Digest(DigestInfo(\\\"0123456789abcdef000000000000000000000000000000000123456789abcdef-55\\\")) not found\"";
        assert_eq!(
            Error::from(result.unwrap_err()),
            make_err!(Code::NotFound, "{expected_err_str}"),
            "Expected error data to match"
        );
    }
    Ok(())
}

#[nativelink_test]
pub async fn test_query_write_status_smoke_test() -> Result<(), Box<dyn core::error::Error>> {
    const BYTE_SPLIT_OFFSET: usize = 8;

    let store_manager = make_store_manager()
        .await
        .expect("Failed to make store manager");
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );

    let raw_data = b"12456789abcdefghijk";
    let resource_name = make_resource_name(raw_data.len());

    {
        // If the write does not exist it should respond with a 0 size.
        // This is because the client may have tried to write, but the
        // connection closed before the payload had been received.
        let response = bs_server
            .query_write_status(Request::new(QueryWriteStatusRequest {
                resource_name: resource_name.clone(),
            }))
            .await;
        assert_eq!(
            response.unwrap().into_inner(),
            QueryWriteStatusResponse {
                committed_size: 0,
                complete: false,
            }
        );
    }

    // Setup stream.
    let (tx, join_handle) =
        make_stream_and_writer_spawn(bs_server.clone(), Some(CompressionEncoding::Gzip));

    let mut write_request = WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: false,
        data: vec![].into(),
    };

    // Write first chunk of data.
    write_request.write_offset = 0;
    write_request.data = raw_data[..BYTE_SPLIT_OFFSET].into();
    tx.send(Frame::data(encode_stream_proto(&write_request)?))
        .await?;

    {
        // Check to see if our request is active.
        yield_now().await;
        let data = bs_server
            .query_write_status(Request::new(QueryWriteStatusRequest {
                resource_name: resource_name.clone(),
            }))
            .await?;
        assert_eq!(
            data.into_inner(),
            QueryWriteStatusResponse {
                committed_size: write_request.data.len().try_into().unwrap_or(i64::MAX),
                complete: false,
            }
        );
    }

    // Finish writing our data.
    write_request.write_offset = BYTE_SPLIT_OFFSET.try_into().unwrap_or(i64::MAX);
    write_request.data = raw_data[BYTE_SPLIT_OFFSET..].into();
    write_request.finish_write = true;
    tx.send(Frame::data(encode_stream_proto(&write_request)?))
        .await?;

    {
        // Now that it's done uploading, ensure it returns a success when requested again.
        yield_now().await;
        let data = bs_server
            .query_write_status(Request::new(QueryWriteStatusRequest { resource_name }))
            .await?;
        assert_eq!(
            data.into_inner(),
            QueryWriteStatusResponse {
                committed_size: raw_data.len().try_into().unwrap_or(i64::MAX),
                complete: true,
            }
        );
    }
    join_handle
        .await
        .expect("Failed to join")
        .expect("Failed write");
    Ok(())
}

#[nativelink_test]
pub async fn max_decoding_message_size_test() -> Result<(), Box<dyn core::error::Error>> {
    const MAX_MESSAGE_SIZE: usize = 1024 * 1024; // 1MB.

    // This is the size of the wrapper proto around the data.
    const WRITE_REQUEST_MSG_WRAPPER_SIZE: usize = 150;

    let store_manager = make_store_manager().await?;
    let config = vec![WithInstanceName {
        instance_name: INSTANCE_NAME.to_string(),
        config: ByteStreamConfig {
            cas_store: "main_cas".to_string(),
            ..Default::default()
        },
    }];
    let bs_server = make_bytestream_server(store_manager.as_ref(), Some(config))
        .expect("Failed to make server");
    let (server_join_handle, mut bs_client) = server_and_client_stub(
        bs_server,
        HttpListener {
            max_decoding_message_size: MAX_MESSAGE_SIZE,
            ..Default::default()
        },
    )
    .await;

    {
        // Test to ensure if we send exactly our max message size, it will succeed.
        let data = Bytes::from(vec![0u8; MAX_MESSAGE_SIZE - WRITE_REQUEST_MSG_WRAPPER_SIZE]);
        let write_request = WriteRequest {
            resource_name: make_resource_name(data.len()),
            write_offset: 0,
            finish_write: true,
            data,
        };

        let (tx, rx) = unbounded_channel();
        let rx = UnboundedReceiverStream::new(rx);

        tx.send(write_request).expect("Failed to send data");

        let result = bs_client.write(Request::new(rx)).await;
        assert!(result.is_ok(), "Expected success, got {result:?}");
    }
    {
        // Test to ensure if we send exactly our max message size plus one, it will fail.
        let data = Bytes::from(vec![
            0u8;
            MAX_MESSAGE_SIZE - WRITE_REQUEST_MSG_WRAPPER_SIZE + 1
        ]);
        let write_request = WriteRequest {
            resource_name: make_resource_name(data.len()),
            write_offset: 0,
            finish_write: true,
            data,
        };

        let (tx, rx) = unbounded_channel();
        let rx = UnboundedReceiverStream::new(rx);

        tx.send(write_request).expect("Failed to send data");

        let result = bs_client.write(Request::new(rx)).await;
        assert!(result.is_err(), "Expected error, got {result:?}");
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Error, decoded message length too large"),
            "Message should be too large message"
        );
    }

    drop(bs_client);
    // Wait for server to shutdown. This should happen when `bs_client` is dropped.
    server_join_handle.await.expect("Failed to join");

    Ok(())
}

#[nativelink_test]
async fn write_too_many_bytes_fails() -> Result<(), Box<dyn core::error::Error>> {
    const MAX_MESSAGE_SIZE: usize = 3;
    const DATA_SIZE: usize = 4;

    let (tx, join_handle) = make_stream_and_writer_spawn(
        Arc::new(make_bytestream_server(make_store_manager().await?.as_ref(), None).unwrap()),
        None,
    );

    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: make_resource_name(MAX_MESSAGE_SIZE),
        write_offset: 0,
        finish_write: true,
        data: vec![0u8; DATA_SIZE].into(),
    })?))
    .await?;

    drop(tx);

    let err = join_handle
        .await?
        .expect_err("Expected an error for sending too many bytes");

    assert!(
        err.to_string().contains("Sent too much data"),
        "Got wrong error: {err:?}"
    );
    Ok(())
}

// NOTE: UUID collision fix has been verified manually.
// When two uploads use the same UUID and one is active, the server generates
// a unique UUID using nanosecond timestamp for the second upload.
// This prevents the "Cannot upload same UUID simultaneously" error that occurred
// in production with large C++ builds using Bazel.
// Manual testing shows the warning: "UUID collision detected, generating unique UUID"
// and both uploads complete successfully.

#[nativelink_test]
async fn uuid_collision_does_not_deadlock() -> Result<(), Box<dyn core::error::Error>> {
    // Two Write RPCs share a UUID while the first is mid-stream
    // (Entry::Occupied + idle_stream == None — Case 3 in
    // create_or_join_upload_stream). The server must release the
    // active_uploads lock before re-acquiring it for the unique-key insert,
    // otherwise it self-deadlocks on parking_lot's non-reentrant Mutex.
    //
    // A std::thread watchdog hard-exits at 5 s: tokio::time::timeout does
    // not reliably fire when a runtime worker is parked on a sync mutex.
    use core::sync::atomic::{AtomicBool, Ordering};

    struct WatchdogGuard(Arc<AtomicBool>);
    impl Drop for WatchdogGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    const DATA: &[u8] = &[0u8; 10];
    let resource_name = make_resource_name(DATA.len());

    let done = Arc::new(AtomicBool::new(false));
    let _wd = WatchdogGuard(done.clone());
    std::thread::spawn({
        let done = done.clone();
        move || {
            std::thread::sleep(core::time::Duration::from_secs(5));
            if !done.load(Ordering::SeqCst) {
                eprintln!("watchdog: timed out — UUID collision deadlock still present");
                std::process::exit(2);
            }
        }
    });

    let bs_server = Arc::new(
        make_bytestream_server(make_store_manager().await?.as_ref(), None)
            .expect("Failed to make server"),
    );

    // Write 1: keep the stream open with partial data so the UUID lands in
    // active_uploads with idle_stream == None.
    let (tx1, _join1) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx1.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: false,
        data: DATA[..5].into(),
    })?))
    .await?;
    tokio::time::sleep(core::time::Duration::from_millis(50)).await;

    // Write 2: same UUID while write 1 is active — triggers Case 3.
    let (tx2, join2) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx2.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: true,
        data: DATA.into(),
    })?))
    .await?;
    drop(tx2);

    join2.await.expect("task panicked")?;
    drop(tx1);
    Ok(())
}

#[nativelink_test]
async fn resume_while_previous_stream_still_active() -> Result<(), Box<dyn core::error::Error>> {
    // A client's Write dies on the client side (deadline, dropped proxy or
    // tunnel connection) before the server has observed the stream ending, so
    // the server still holds it as active. The client follows the ByteStream
    // resume protocol: QueryWriteStatus, then Write at the reported
    // committed_size with the same UUID. The server reported that offset, so
    // it must not reject a write there as InvalidArgument: it fails retryably
    // while the old stream is still active, and the retry joins the stream
    // once it has gone idle.
    //
    // Previously this resume hit the UUID-collision path, got a fresh UUID
    // that expects offset 0, and failed with "Received out of order data. Got
    // 5, expected 0", which clients do not retry.
    const DATA: &[u8] = b"0123456789";
    const SPLIT: usize = 5;
    let resource_name = make_resource_name(DATA.len());

    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );

    // Writer 1: first half, stream left open so the server considers it active.
    let (tx1, join1) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx1.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: false,
        data: DATA[..SPLIT].into(),
    })?))
    .await?;
    tokio::time::sleep(core::time::Duration::from_millis(50)).await;

    // The client thinks writer 1 is dead and asks where to resume.
    let status = bs_server
        .query_write_status(Request::new(QueryWriteStatusRequest {
            resource_name: resource_name.clone(),
        }))
        .await?
        .into_inner();
    assert_eq!(
        status.committed_size,
        i64::try_from(SPLIT)?,
        "QueryWriteStatus should report the bytes received so far"
    );

    // Writer 2: resume at exactly the offset the server advertised.
    let (tx2, join2) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx2.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: status.committed_size,
        finish_write: true,
        data: DATA[SPLIT..].into(),
    })?))
    .await?;
    drop(tx2);

    let result = tokio::time::timeout(core::time::Duration::from_secs(5), join2)
        .await
        .expect("resume hung")
        .expect("task panicked");
    let status_code = result
        .expect_err("resume must not join a still-active stream")
        .code();
    assert_eq!(
        status_code,
        Code::Unavailable,
        "Resume while the old stream is active must fail retryably"
    );

    // The server now observes writer 1 ending, which parks its stream as idle.
    drop(tx1);
    assert!(
        join1.await.expect("task panicked").is_err(),
        "Writer 1 ended early, so its Write should fail"
    );

    // The client retries the resume, exactly as before.
    let status = bs_server
        .query_write_status(Request::new(QueryWriteStatusRequest {
            resource_name: resource_name.clone(),
        }))
        .await?
        .into_inner();
    assert_eq!(status.committed_size, i64::try_from(SPLIT)?);
    let (tx3, join3) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx3.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: status.committed_size,
        finish_write: true,
        data: DATA[SPLIT..].into(),
    })?))
    .await?;
    drop(tx3);
    join3
        .await
        .expect("task panicked")
        .expect("Retried resume should join the idle stream and complete the upload");

    let store = store_manager.get_store("main_cas").unwrap();
    let digest = DigestInfo::try_new(HASH1, DATA.len())?;
    assert_eq!(store.get_part_unchunked(digest, 0, None).await?, DATA);
    Ok(())
}

/// A store that takes the whole upload and then holds the commit until the
/// test lets it go, the way a filesystem store waits for a write permit, or
/// with `fail_after_eof` refuses it at once, the way a commit-time check does.
#[derive(Debug, MetricsComponent)]
struct GatedStore {
    inner: Store,
    gate: Arc<tokio::sync::Notify>,
    eof_received: Arc<AtomicBool>,
    fail_after_eof: bool,
}

#[async_trait]
impl StoreDriver for GatedStore {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn has_with_results(
        self: Pin<&Self>,
        keys: &[StoreKey<'_>],
        results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        self.inner.has_with_results(keys, results).await
    }

    async fn update(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        mut reader: DropCloserReadHalf,
        _size_info: UploadSizeInfo,
    ) -> Result<u64, Error> {
        let data = reader.consume(None).await?;
        self.eof_received.store(true, Ordering::Release);
        if self.fail_after_eof {
            return Err(make_err!(Code::InvalidArgument, "commit refused"));
        }
        self.gate.notified().await;
        let len = data.len() as u64;
        self.inner.update_oneshot(key.into_owned(), data).await?;
        Ok(len)
    }

    async fn get_part(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        self.inner.get_part(key, writer, offset, length).await
    }

    fn inner_store(&self, _digest: Option<StoreKey>) -> &dyn StoreDriver {
        self
    }

    fn as_any(&self) -> &(dyn core::any::Any + Sync + Send + 'static) {
        self
    }

    fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
        self
    }

    fn register_remove_callback(self: Arc<Self>, _callback: RemoveCallback) -> Result<(), Error> {
        Ok(())
    }
}

default_health_status_indicator!(GatedStore);

/// A client that sends its last byte and gives up before the commit
/// answers leaves nothing to resume. The commit must still finish, on its
/// own, instead of sitting unpolled in the parked stream: unpolled, it
/// would keep its place in the store's commit queue, and take a permit
/// when its turn came, until the idle-stream sweeper dropped it.
#[nativelink_test]
async fn upload_abandoned_after_its_last_byte_still_commits()
-> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";
    let gate = Arc::new(tokio::sync::Notify::new());
    let eof_received = Arc::new(AtomicBool::new(false));
    let inner = store_factory(
        &StoreSpec::Memory(MemorySpec::default()),
        &Arc::new(StoreManager::new()),
        None,
    )
    .await?;
    let store = Store::new(Arc::new(GatedStore {
        inner: inner.clone(),
        gate: gate.clone(),
        eof_received: eof_received.clone(),
        fail_after_eof: false,
    }));
    let store_manager = Arc::new(StoreManager::new());
    store_manager.add_store("main_cas", store)?;
    let bs_server = Arc::new(make_bytestream_server(store_manager.as_ref(), None)?);

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: make_resource_name(WRITE_DATA.len()),
        write_offset: 0,
        finish_write: true,
        data: WRITE_DATA.into(),
    })?))
    .await?;
    // The store has every byte and is waiting at the gate.
    for _ in 0..200 {
        if eof_received.load(Ordering::Acquire) {
            break;
        }
        tokio::time::sleep(core::time::Duration::from_millis(10)).await;
    }
    assert!(
        eof_received.load(Ordering::Acquire),
        "the store never saw EOF"
    );

    // The client gives up: its deadline fires and the handler is dropped
    // mid-commit, which parks the stream.
    drop(join_handle);
    drop(tx);
    tokio::time::sleep(core::time::Duration::from_millis(50)).await;

    // The queue moves on. Before the fix the parked future was never
    // polled again, so the store never got past the gate.
    gate.notify_one();
    let digest = DigestInfo::try_new(HASH1, WRITE_DATA.len())?;
    let mut committed = None;
    for _ in 0..200 {
        committed = inner.has(digest).await?;
        if committed.is_some() {
            break;
        }
        tokio::time::sleep(core::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        committed,
        Some(WRITE_DATA.len() as u64),
        "the abandoned upload must still commit once the queue moves"
    );
    Ok(())
}

async fn make_gated_server(
    fail_after_eof: bool,
) -> Result<
    (
        Arc<ByteStreamServer>,
        Store,
        Arc<tokio::sync::Notify>,
        Arc<AtomicBool>,
    ),
    Box<dyn core::error::Error>,
> {
    let gate = Arc::new(tokio::sync::Notify::new());
    let eof_received = Arc::new(AtomicBool::new(false));
    let inner = store_factory(
        &StoreSpec::Memory(MemorySpec::default()),
        &Arc::new(StoreManager::new()),
        None,
    )
    .await?;
    let store = Store::new(Arc::new(GatedStore {
        inner: inner.clone(),
        gate: gate.clone(),
        eof_received: eof_received.clone(),
        fail_after_eof,
    }));
    let store_manager = Arc::new(StoreManager::new());
    store_manager.add_store("main_cas", store)?;
    let bs_server = Arc::new(make_bytestream_server(store_manager.as_ref(), None)?);
    Ok((bs_server, inner, gate, eof_received))
}

/// A store that refuses the upload after reading all of it fails the
/// write with its own error, and so does a retry: the finished update is
/// not parked for a resume, where polling it again would panic.
#[nativelink_test]
async fn store_failing_after_eof_reports_its_error_on_every_attempt()
-> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";
    let (bs_server, _inner, _gate, _eof_received) = make_gated_server(true).await?;
    for attempt in 0..2 {
        let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
        tx.send(Frame::data(encode_stream_proto(&WriteRequest {
            resource_name: make_resource_name(WRITE_DATA.len()),
            write_offset: 0,
            finish_write: true,
            data: WRITE_DATA.into(),
        })?))
        .await?;
        let status = join_handle
            .await
            .expect("task panicked")
            .expect_err("the store refused the upload");
        assert_eq!(
            status.code(),
            Code::InvalidArgument,
            "attempt {attempt}: {status:?}"
        );
        assert!(
            status.message().contains("commit refused"),
            "attempt {attempt}: {status:?}"
        );
    }
    Ok(())
}

/// A client that resumes after its abandoned upload committed in the
/// background, at the full size with `finish_write`, gets the committed
/// size back.
#[nativelink_test]
async fn resume_after_a_background_commit_reports_the_full_size()
-> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";
    let (bs_server, inner, gate, eof_received) = make_gated_server(false).await?;
    let resource_name = make_resource_name(WRITE_DATA.len());

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: true,
        data: WRITE_DATA.into(),
    })?))
    .await?;
    for _ in 0..200 {
        if eof_received.load(Ordering::Acquire) {
            break;
        }
        tokio::time::sleep(core::time::Duration::from_millis(10)).await;
    }
    assert!(
        eof_received.load(Ordering::Acquire),
        "the store never saw EOF"
    );
    drop(join_handle);
    drop(tx);
    tokio::time::sleep(core::time::Duration::from_millis(50)).await;

    gate.notify_one();
    let digest = DigestInfo::try_new(HASH1, WRITE_DATA.len())?;
    let mut committed = None;
    for _ in 0..200 {
        committed = inner.has(digest).await?;
        if committed.is_some() {
            break;
        }
        tokio::time::sleep(core::time::Duration::from_millis(10)).await;
    }
    assert_eq!(committed, Some(WRITE_DATA.len() as u64));

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: i64::try_from(WRITE_DATA.len())?,
        finish_write: true,
        data: Bytes::new(),
    })?))
    .await?;
    let response = tokio::time::timeout(core::time::Duration::from_secs(5), join_handle)
        .await
        .expect("resume hung")
        .expect("task panicked")?
        .into_inner();
    assert_eq!(response.committed_size, i64::try_from(WRITE_DATA.len())?);
    Ok(())
}

/// A retry that arrives while an abandoned upload commits in the background,
/// sees that commit finish, and then loses its own client, leaves nothing to
/// park: the finished update is not polled again, and the next resume gets
/// the committed size instead of an `Internal` error from a panicked task.
#[nativelink_test]
async fn retry_that_sees_the_commit_finish_and_then_disconnects_is_not_parked()
-> Result<(), Box<dyn core::error::Error>> {
    const WRITE_DATA: &str = "12456789abcdefghijk";
    let (bs_server, inner, gate, eof_received) = make_gated_server(false).await?;
    let resource_name = make_resource_name(WRITE_DATA.len());

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: true,
        data: WRITE_DATA.into(),
    })?))
    .await?;
    for _ in 0..200 {
        if eof_received.load(Ordering::Acquire) {
            break;
        }
        tokio::time::sleep(core::time::Duration::from_millis(10)).await;
    }
    assert!(
        eof_received.load(Ordering::Acquire),
        "the store never saw EOF"
    );
    drop(join_handle);
    drop(tx);
    tokio::time::sleep(core::time::Duration::from_millis(50)).await;

    // A retry resends a prefix and waits, so it is mid-stream when the
    // commit finishes.
    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_name.clone(),
        write_offset: 0,
        finish_write: false,
        data: WRITE_DATA[..5].into(),
    })?))
    .await?;
    tokio::time::sleep(core::time::Duration::from_millis(50)).await;
    gate.notify_one();
    let digest = DigestInfo::try_new(HASH1, WRITE_DATA.len())?;
    let mut committed = None;
    for _ in 0..200 {
        committed = inner.has(digest).await?;
        if committed.is_some() {
            break;
        }
        tokio::time::sleep(core::time::Duration::from_millis(10)).await;
    }
    assert_eq!(committed, Some(WRITE_DATA.len() as u64));
    tokio::time::sleep(core::time::Duration::from_millis(50)).await;
    // Then that client goes away too.
    drop(tx);
    drop(join_handle.await.expect("task panicked"));
    tokio::time::sleep(core::time::Duration::from_millis(50)).await;

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: i64::try_from(WRITE_DATA.len())?,
        finish_write: true,
        data: Bytes::new(),
    })?))
    .await?;
    let response = tokio::time::timeout(core::time::Duration::from_secs(5), join_handle)
        .await
        .expect("resume hung")
        .expect("task panicked")?
        .into_inner();
    assert_eq!(response.committed_size, i64::try_from(WRITE_DATA.len())?);
    Ok(())
}

/// A resume that lands on an instance holding no state for its UUID (several
/// instances behind a load balancer that routes each request independently)
/// must fail retryably, so the client re-queries the write status and
/// restarts, instead of the non-retryable "out of order data" error a fresh
/// stream expecting offset 0 would produce.
#[nativelink_test]
async fn unknown_uuid_resume_restarts_when_blob_is_missing()
-> Result<(), Box<dyn core::error::Error>> {
    const DATA: &[u8] = b"0123456789";
    const SPLIT: usize = 5;
    let resource_name = make_resource_name(DATA.len());
    let bs_server = Arc::new(
        make_bytestream_server(make_store_manager().await?.as_ref(), None)
            .expect("Failed to make server"),
    );

    // This instance never saw the upload begin; the client resumes here.
    let (tx, join) = make_stream_and_writer_spawn(bs_server, None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: i64::try_from(SPLIT)?,
        finish_write: true,
        data: DATA[SPLIT..].into(),
    })?))
    .await?;

    let status_code = tokio::time::timeout(core::time::Duration::from_secs(5), join)
        .await
        .expect("resume hung")
        .expect("task panicked")
        .expect_err("a resume with no local state and no stored blob must fail")
        .code();
    assert_eq!(
        status_code,
        Code::Unavailable,
        "The client must see a retryable status so it re-queries and restarts"
    );
    drop(tx);
    Ok(())
}

/// The same landing, but the blob already exists (the instance holding the
/// upload finished it): the write completes immediately with the full
/// committed size.
#[nativelink_test]
async fn unknown_uuid_resume_completes_when_blob_exists() -> Result<(), Box<dyn core::error::Error>>
{
    const DATA: &[u8] = b"0123456789";
    const SPLIT: usize = 5;
    let resource_name = make_resource_name(DATA.len());
    let store_manager = make_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );
    let store = store_manager.get_store("main_cas").unwrap();
    store
        .update_oneshot(DigestInfo::try_new(HASH1, DATA.len())?, DATA.into())
        .await?;

    let (tx, join) = make_stream_and_writer_spawn(bs_server, None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name,
        write_offset: i64::try_from(SPLIT)?,
        finish_write: true,
        data: DATA[SPLIT..].into(),
    })?))
    .await?;

    let response = tokio::time::timeout(core::time::Duration::from_secs(5), join)
        .await
        .expect("resume hung")
        .expect("task panicked")?
        .into_inner();
    assert_eq!(
        response.committed_size,
        i64::try_from(DATA.len())?,
        "An already-stored blob answers the resume as complete"
    );
    drop(tx);
    Ok(())
}

// ---------------------------------------------------------------------------
// ZstdStore instance fast path (byte-for-byte passthrough)
// ---------------------------------------------------------------------------

/// A compressed read at offset 0 from a `ZstdStore` instance must return the
/// exact stored zstd bytes, byte-for-byte, with no re-encode.
#[nativelink_test]
pub async fn zstd_store_compressed_read_is_byte_for_byte() -> Result<(), Box<dyn core::error::Error>>
{
    let raw_data = Bytes::from("byte-for-byte zstd passthrough ".repeat(256));
    let hash = sha256_hex(raw_data.as_ref());
    // A known zstd stream. With compression_level=None + max_recompression_size=0
    // the store is a pure passthrough, so these exact bytes are what is stored.
    // Two frames distinguish passthrough from a single-frame re-encode, even
    // when the service encoder uses the same level as this test.
    let mid = raw_data.len() / 2;
    let mut frames = zstd::bulk::compress(&raw_data[..mid], 3)?;
    frames.extend(zstd::bulk::compress(&raw_data[mid..], 3)?);
    let compressed = Bytes::from(frames);
    assert_ne!(
        compressed.as_ref(),
        raw_data.as_ref(),
        "test data must actually compress"
    );

    let store_manager = make_zstd_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let wire_store = wire_compression_store_of(store_manager.as_ref());

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    wire_store
        .update_compressed_oneshot(
            digest,
            DigestHasherFunc::Sha256,
            WireCompressor::Zstd,
            compressed.clone(),
        )
        .await?;

    let read_data = read_all_bytes(
        bs_server.as_ref(),
        ReadRequest {
            resource_name: format!(
                "{}/compressed-blobs/zstd/{}/{}",
                INSTANCE_NAME,
                hash,
                raw_data.len()
            ),
            read_offset: 0,
            read_limit: 0,
        },
    )
    .await?;

    assert_eq!(
        read_data.as_slice(),
        compressed.as_ref(),
        "offset-0 compressed read from a ZstdStore must be byte-for-byte identical to what was stored"
    );
    let decoded = zstd::stream::decode_all(read_data.as_slice())?;
    assert_eq!(
        decoded.as_slice(),
        raw_data.as_ref(),
        "returned zstd stream must decode to the original blob"
    );

    Ok(())
}

/// A compressed upload to a `ZstdStore` instance stores the client's zstd bytes
/// byte-for-byte, reports the compressed wire byte count as `committed_size`, and
/// a re-upload of an already-present blob still completes.
#[nativelink_test]
pub async fn zstd_store_compressed_write_round_trip() -> Result<(), Box<dyn core::error::Error>> {
    let raw_data = "zstd store compressed write round trip ".repeat(256);
    let hash = sha256_hex(raw_data.as_bytes());
    let compressed = zstd::bulk::compress(raw_data.as_bytes(), 3)?;
    assert!(compressed.len() < raw_data.len(), "test data must compress");

    let store_manager = make_zstd_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );

    // Upload the compressed blob.
    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: make_compressed_resource_name(
            "4dcec57e-1389-4ab5-b188-4a59f22ceb60",
            &hash,
            raw_data.len(),
        ),
        write_offset: 0,
        finish_write: true,
        data: compressed.clone().into(),
    })?))
    .await?;
    let server_result = join_handle
        .await
        .expect("Failed to join")
        .expect("Failed write");
    assert_eq!(
        server_result.into_inner().committed_size,
        i64::try_from(compressed.len()).unwrap(),
        "compressed write to a ZstdStore must report the compressed wire byte count"
    );

    // A subsequent compressed read returns the exact stored zstd bytes.
    let read_data = read_all_bytes(
        bs_server.as_ref(),
        ReadRequest {
            resource_name: format!(
                "{}/compressed-blobs/zstd/{}/{}",
                INSTANCE_NAME,
                hash,
                raw_data.len()
            ),
            read_offset: 0,
            read_limit: 0,
        },
    )
    .await?;
    assert_eq!(
        read_data.as_slice(),
        compressed.as_slice(),
        "read-back must be byte-for-byte identical to the uploaded zstd stream"
    );
    assert_eq!(
        zstd::bulk::decompress(&read_data, raw_data.len())?.as_slice(),
        raw_data.as_bytes()
    );

    // Re-upload an already-present blob; it must still complete (REAPI allows
    // -1 or the byte count for an already-present blob).
    let (tx2, join2) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx2.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: make_compressed_resource_name(
            "4dcec57e-1389-4ab5-b188-4a59f22ceb61",
            &hash,
            raw_data.len(),
        ),
        write_offset: 0,
        finish_write: true,
        data: compressed.clone().into(),
    })?))
    .await?;
    let committed_size = join2
        .await
        .expect("Failed to join")
        .expect("Failed re-upload write")
        .into_inner()
        .committed_size;
    assert!(
        committed_size == -1 || committed_size == i64::try_from(compressed.len()).unwrap(),
        "re-upload committed_size must be -1 or the compressed byte count {}; got {committed_size}",
        compressed.len()
    );

    Ok(())
}

/// A compressed read at offset > 0 from a `ZstdStore` instance takes the
/// fallback path (`StoreDriver::get_part` decompresses, service re-encodes) and
/// returns a valid zstd stream decoding to the uncompressed suffix.
#[nativelink_test]
pub async fn zstd_store_compressed_read_offset_uses_fallback()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = Bytes::from(
        (0usize..4096)
            .map(|i| u8::try_from((i * 31 + i / 7) % 251).expect("modulo 251 fits in u8"))
            .collect::<Vec<_>>(),
    );
    let hash = sha256_hex(raw_data.as_ref());
    let compressed = Bytes::from(zstd::bulk::compress(raw_data.as_ref(), 3)?);

    let store_manager = make_zstd_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server"),
    );
    let wire_store = wire_compression_store_of(store_manager.as_ref());

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    wire_store
        .update_compressed_oneshot(
            digest,
            DigestHasherFunc::Sha256,
            WireCompressor::Zstd,
            compressed,
        )
        .await?;

    let read_offset = 100usize;
    let ranged_data = read_all_bytes(
        bs_server.as_ref(),
        ReadRequest {
            resource_name: format!(
                "{}/compressed-blobs/zstd/{}/{}",
                INSTANCE_NAME,
                hash,
                raw_data.len()
            ),
            read_offset: i64::try_from(read_offset).unwrap(),
            read_limit: 0,
        },
    )
    .await?;

    let decoded = zstd::bulk::decompress(&ranged_data, raw_data.len() - read_offset)?;
    assert_eq!(
        decoded.as_slice(),
        &raw_data.as_ref()[read_offset..],
        "offset > 0 compressed read must decode to the uncompressed suffix"
    );

    Ok(())
}

/// An identity (non-compressed) write + read round trip through a `ZstdStore`
/// instance returns the correct raw bytes via the `StoreDriver` path.
#[nativelink_test]
pub async fn zstd_store_identity_write_and_read_round_trip()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = Bytes::from("identity round trip through a zstd store ".repeat(64));
    let hash = sha256_hex(raw_data.as_ref());

    let store_manager = make_zstd_store_manager().await?;
    let bs_server = Arc::new(
        make_bytestream_server(store_manager.as_ref(), None).expect("Failed to make server"),
    );

    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: format!(
            "{}/uploads/{}/blobs/{}/{}",
            INSTANCE_NAME,
            "4dcec57e-1389-4ab5-b188-4a59f22ceb62",
            hash,
            raw_data.len()
        ),
        write_offset: 0,
        finish_write: true,
        data: raw_data.clone(),
    })?))
    .await?;
    let server_result = join_handle
        .await
        .expect("Failed to join")
        .expect("Failed write");
    assert_eq!(
        server_result.into_inner().committed_size,
        i64::try_from(raw_data.len()).unwrap()
    );

    let read_data = read_all_bytes(
        bs_server.as_ref(),
        ReadRequest {
            resource_name: format!("{}/blobs/{}/{}", INSTANCE_NAME, hash, raw_data.len()),
            read_offset: 0,
            read_limit: i64::try_from(raw_data.len()).unwrap(),
        },
    )
    .await?;
    assert_eq!(
        read_data.as_slice(),
        raw_data.as_ref(),
        "identity round trip through a ZstdStore must return the raw bytes"
    );

    Ok(())
}

/// A compressed read with a non-zero `read_limit` against a `ZstdStore` instance
/// must be rejected with `INVALID_ARGUMENT` (regression: the guard runs before the
/// fast path).
#[nativelink_test]
pub async fn zstd_store_compressed_read_rejects_nonzero_read_limit()
-> Result<(), Box<dyn core::error::Error>> {
    let raw_data = Bytes::from("read_limit rejection over a zstd store ".repeat(64));
    let hash = sha256_hex(raw_data.as_ref());
    let compressed = Bytes::from(zstd::bulk::compress(raw_data.as_ref(), 3)?);

    let store_manager = make_zstd_store_manager().await?;
    let bs_server =
        make_bytestream_server_with_remote_cache_compression(store_manager.as_ref(), None, true)
            .expect("Failed to make server");
    let wire_store = wire_compression_store_of(store_manager.as_ref());

    let digest = DigestInfo::try_new(&hash, raw_data.len())?;
    wire_store
        .update_compressed_oneshot(
            digest,
            DigestHasherFunc::Sha256,
            WireCompressor::Zstd,
            compressed,
        )
        .await?;

    let Err(status) = bs_server
        .read(Request::new(ReadRequest {
            resource_name: format!(
                "{}/compressed-blobs/zstd/{}/{}",
                INSTANCE_NAME,
                hash,
                raw_data.len()
            ),
            read_offset: 0,
            read_limit: 1,
        }))
        .await
    else {
        panic!("compressed read with read_limit should fail");
    };

    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(
        status.message().contains("read_limit must be 0"),
        "unexpected error: {}",
        status.message()
    );

    Ok(())
}

/// Builds a [`StoreManager`] whose `main_cas` store is a pure-passthrough
/// `ZstdStore` over memory with a configurable staged-upload bound.
async fn make_zstd_store_manager_with_staging(
    max_concurrent_staged_uploads: usize,
    stage_timeout_s: u64,
) -> Result<Arc<StoreManager>, Error> {
    let store_manager = Arc::new(StoreManager::new());
    let temp_path = make_temp_path("bytestream-zstd-idle");
    std::fs::create_dir_all(&temp_path)
        .map_err(|e| make_err!(Code::Internal, "Failed to create zstd temp dir: {e}"))?;
    let spec = StoreSpec::Compression(Box::new(CompressionSpec {
        backend: StoreSpec::Memory(MemorySpec::default()),
        compression_algorithm: CompressionAlgorithm::Zstd(ZstdConfig {
            temp_path,
            max_compressed_upload_size: 512 * 1024 * 1024,
            max_concurrent_staged_uploads,
            stage_timeout_s,
            ..ZstdConfig::default()
        }),
    }));
    store_manager.add_store(
        "main_cas",
        store_factory(&spec, &store_manager, None).await?,
    )?;
    Ok(store_manager)
}

/// A compressed `ByteStream` client that acquires the single staging slot and then
/// stalls (never sends `finish_write`, never disconnects) is timed out with
/// `DeadlineExceeded`, its staging permit is released, and a subsequent valid
/// upload behind the `max_concurrent_staged_uploads = 1` bound completes.
///
/// Uses a short real-time (1s) idle timeout rather than a paused clock: the
/// stalled upload parks a `spawn_blocking` recv thread inside the store, and
/// tokio's `start_paused` auto-advance will not fire the idle timer while a
/// blocking task is outstanding — so a paused clock would deadlock here.
#[nativelink_test]
async fn zstd_compressed_upload_idle_timeout_frees_staging_slot()
-> Result<(), Box<dyn core::error::Error>> {
    let store_manager = make_zstd_store_manager_with_staging(1, 0).await?;
    // Short idle timeout; under start_paused the virtual clock advances past it.
    let config = vec![WithInstanceName {
        instance_name: INSTANCE_NAME.to_string(),
        config: ByteStreamConfig {
            cas_store: "main_cas".to_string(),
            persist_stream_on_disconnect_timeout_s: 1,
            // The knob under test: how long to wait for the next WriteRequest
            // of a compressed upload.
            compressed_upload_idle_timeout_s: 1,
            recover_unknown_uuid_resumes: true,
            max_bytes_per_stream: 1024,
        },
    }];
    let bs_server = Arc::new(make_bytestream_server_with_remote_cache_compression(
        store_manager.as_ref(),
        Some(config),
        true,
    )?);

    let raw = "idle timeout regression payload ".repeat(64);
    let compressed = zstd::bulk::compress(raw.as_bytes(), 3)?;
    let hash = sha256_hex(raw.as_bytes());

    // --- Upload A: send a partial chunk, then stall (keep tx alive). ---
    let resource_a =
        make_compressed_resource_name("aaaaaaaa-1111-2222-3333-444444444444", &hash, raw.len());
    let (tx_a, join_a) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx_a.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_a,
        write_offset: 0,
        finish_write: false,
        data: Bytes::copy_from_slice(&compressed[..compressed.len() / 2]),
    })?))
    .await?;

    // Do not send more and do not drop tx_a: the server is left waiting for the
    // next WriteRequest. The idle timeout must fire (DeadlineExceeded), not an
    // InvalidArgument "stream ended without finish_write".
    let status_a = join_a
        .await
        .expect("join A")
        .expect_err("stalled upload A must fail");
    assert_eq!(
        status_a.code(),
        Code::DeadlineExceeded,
        "an idle-stalled compressed upload must time out with DeadlineExceeded, got: {status_a:?}"
    );
    drop(tx_a);

    // --- Upload B: a full valid upload must complete (slot was released). ---
    let resource_b =
        make_compressed_resource_name("bbbbbbbb-1111-2222-3333-444444444444", &hash, raw.len());
    let (tx_b, join_b) = make_stream_and_writer_spawn(bs_server.clone(), None);
    tx_b.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_b,
        write_offset: 0,
        finish_write: true,
        data: compressed.clone().into(),
    })?))
    .await?;
    join_b
        .await
        .expect("join B")
        .expect("valid upload B behind the freed slot must succeed");

    let store = store_manager.get_store("main_cas").unwrap();
    let digest = DigestInfo::try_new(&hash, raw.len())?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?.as_ref(),
        raw.as_bytes(),
        "the recovered upload must store the decompressed bytes"
    );
    Ok(())
}

/// A client that keeps making progress is NOT idle-timed-out even when the whole
/// upload takes longer than the idle timeout: the deadline is per-WriteRequest
/// and resets on every chunk. Real-time test with sub-timeout inter-chunk gaps
/// whose sum exceeds the timeout.
#[nativelink_test]
async fn zstd_compressed_upload_making_progress_is_not_idle_timed_out()
-> Result<(), Box<dyn core::error::Error>> {
    let store_manager = make_zstd_store_manager_with_staging(1, 0).await?;
    let config = vec![WithInstanceName {
        instance_name: INSTANCE_NAME.to_string(),
        config: ByteStreamConfig {
            cas_store: "main_cas".to_string(),
            persist_stream_on_disconnect_timeout_s: 1,
            // The knob under test: how long to wait for the next WriteRequest
            // of a compressed upload.
            compressed_upload_idle_timeout_s: 1,
            recover_unknown_uuid_resumes: true,
            max_bytes_per_stream: 1024,
        },
    }];
    let bs_server = Arc::new(make_bytestream_server_with_remote_cache_compression(
        store_manager.as_ref(),
        Some(config),
        true,
    )?);

    let raw = "progress keeps the stream alive ".repeat(256);
    let compressed = zstd::bulk::compress(raw.as_bytes(), 3)?;
    let hash = sha256_hex(raw.as_bytes());
    let resource_name =
        make_compressed_resource_name("cccccccc-1111-2222-3333-444444444444", &hash, raw.len());
    let (tx, join_handle) = make_stream_and_writer_spawn(bs_server.clone(), None);

    // Five chunks, ~300ms apart: each inter-chunk gap is well under the 1s idle
    // timeout, but their sum (~1.2s) exceeds it. A per-message deadline that
    // resets on progress lets this succeed; a whole-upload deadline would not.
    let chunk_count = 5usize;
    let chunk_len = compressed.len().div_ceil(chunk_count);
    let mut offset = 0usize;
    while offset < compressed.len() {
        let end = (offset + chunk_len).min(compressed.len());
        tx.send(Frame::data(encode_stream_proto(&WriteRequest {
            resource_name: resource_name.clone(),
            write_offset: i64::try_from(offset).unwrap(),
            finish_write: end == compressed.len(),
            data: Bytes::copy_from_slice(&compressed[offset..end]),
        })?))
        .await?;
        offset = end;
        if offset < compressed.len() {
            tokio::time::sleep(core::time::Duration::from_millis(300)).await;
        }
    }

    join_handle
        .await
        .expect("join")
        .expect("a continuously-progressing upload must not be idle-timed-out");

    let store = store_manager.get_store("main_cas").unwrap();
    let digest = DigestInfo::try_new(&hash, raw.len())?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?.as_ref(),
        raw.as_bytes(),
        "the progressive upload must store the decompressed bytes"
    );
    Ok(())
}

/// A total `ZstdStore` staging deadline must terminate the `ByteStream` RPC even
/// while the client stays connected and continues sending within the service's
/// per-message idle deadline. Terminating the pump closes the store channel so
/// its detached validator can release the staging slot.
#[nativelink_test]
async fn zstd_stage_timeout_stops_a_progressing_client_and_frees_the_slot()
-> Result<(), Box<dyn core::error::Error>> {
    let store_manager = make_zstd_store_manager_with_staging(1, 1).await?;
    let config = vec![WithInstanceName {
        instance_name: INSTANCE_NAME.to_string(),
        config: ByteStreamConfig {
            cas_store: "main_cas".to_string(),
            persist_stream_on_disconnect_timeout_s: 1,
            compressed_upload_idle_timeout_s: 5,
            recover_unknown_uuid_resumes: true,
            max_bytes_per_stream: 1024,
        },
    }];
    let bs_server = Arc::new(make_bytestream_server_with_remote_cache_compression(
        store_manager.as_ref(),
        Some(config),
        true,
    )?);

    // A long valid frame ensures the byte-at-a-time prefix remains incomplete
    // until the store's total staging deadline fires.
    let mut state = 0x9E37_79B9_u32;
    let raw = (0..256 * 1024)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect::<Vec<_>>();
    let compressed = zstd::bulk::compress(&raw, 3)?;
    assert!(compressed.len() > 100);
    let hash = sha256_hex(&raw);

    let resource_a =
        make_compressed_resource_name("dddddddd-1111-2222-3333-444444444444", &hash, raw.len());
    let (tx_a, join_a) = make_stream_and_writer_spawn(bs_server.clone(), None);
    let trickle = Bytes::from(compressed.clone());
    let sender = spawn!("bytestream_zstd_stage_timeout_trickle", async move {
        let mut offset = 0usize;
        while offset < trickle.len() {
            if tx_a
                .send(Frame::data(
                    encode_stream_proto(&WriteRequest {
                        resource_name: resource_a.clone(),
                        write_offset: i64::try_from(offset).unwrap(),
                        finish_write: false,
                        data: trickle.slice(offset..=offset),
                    })
                    .unwrap(),
                ))
                .await
                .is_err()
            {
                return;
            }
            offset += 1;
            tokio::time::sleep(core::time::Duration::from_millis(100)).await;
        }
    });

    let status_a = tokio::time::timeout(core::time::Duration::from_secs(3), join_a)
        .await
        .expect("the store timeout must stop the client pump before the idle timeout")
        .expect("join A")
        .expect_err("the progressively trickling upload must hit the total staging deadline");
    assert_eq!(status_a.code(), Code::DeadlineExceeded, "got: {status_a:?}");
    drop(sender);

    // The failed RPC dropped the pump, so the blocking validator can finish
    // cleanup and a valid upload behind the single staging slot can proceed.
    let resource_b =
        make_compressed_resource_name("eeeeeeee-1111-2222-3333-444444444444", &hash, raw.len());
    let (tx_b, join_b) = make_stream_and_writer_spawn(bs_server, None);
    tx_b.send(Frame::data(encode_stream_proto(&WriteRequest {
        resource_name: resource_b,
        write_offset: 0,
        finish_write: true,
        data: compressed.into(),
    })?))
    .await?;
    tokio::time::timeout(core::time::Duration::from_secs(3), join_b)
        .await
        .expect("the valid upload must acquire the slot after cleanup")
        .expect("join B")
        .expect("valid upload B must succeed");
    Ok(())
}

/// Uses the release's actual hub.json5, copied into `compile_data` by the recipe.
/// More concurrent uploads than staging slots are essential: the old transport
/// lets queued streams consume connection credit needed by admitted uploads.
#[nativelink_test]
async fn hub_compressed_bytestream_round_trip() -> Result<(), Box<dyn core::error::Error>> {
    let root = tempfile::tempdir()?;
    let text = include_str!("data/mono-hub.json5")
        .replace("${NL_HUB_DATA}", root.path().to_str().unwrap())
        .replace("${NL_HUB_CAS_LARGE_MAX_BYTES}", "67108864")
        .replace("${NL_HUB_CLIENT_LISTEN}", "127.0.0.1:0")
        .replace("${NL_HUB_WORKER_LISTEN}", "127.0.0.1:0")
        .replace("${NL_HUB_ADMIN_LISTEN}", "127.0.0.1:0");
    let config: nativelink_config::cas_server::CasConfig = serde_json5::from_str(&text)?;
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
    let server = ByteStreamServer::new(
        services.bytestream.as_ref().unwrap(),
        &manager,
        &compression,
    )?;
    let nativelink_config::cas_server::ListenerConfig::Http(listener) =
        config.servers.into_iter().next().unwrap().listener;
    let (_server, mut client) = server_and_client_stub(server, listener).await;
    let uploads = (0u32..32).map(|index| {
        let mut client = client.clone();
        async move {
            let size = if index % 2 == 0 {
                512 * 1024
            } else {
                2 * 1024 * 1024
            };
            // Deterministic, poorly compressible bytes fill the shared window.
            let mut state = u64::from(index) + 1;
            let raw: Vec<u8> = (0..size)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()[0]
                })
                .collect();
            hub_compressed_upload_and_read(&mut client, index, &raw).await
        }
    });
    tokio::time::timeout(
        core::time::Duration::from_mins(1),
        futures::future::try_join_all(uploads),
    )
    .await
    .expect("concurrent compressed uploads must make progress")?;
    // Single-message compressed uploads, including both sides of the exact
    // partition boundary. These large logical blobs have tiny wire sizes.
    for size in [1024, 1_048_575, 1_048_576, 1_048_577] {
        hub_compressed_upload_and_read(&mut client, 100, &vec![b'x'; size]).await?;
    }
    Ok(())
}

async fn hub_compressed_upload_and_read(
    client: &mut ByteStreamClient<Channel>,
    upload: u32,
    raw: &[u8],
) -> Result<(), Box<dyn core::error::Error>> {
    let hash = sha256_hex(raw);
    let size = raw.len();
    let compressed = zstd::stream::encode_all(raw, 3)?;
    // Bazel 9.1 Chunker/ByteStreamUploader: 16 KiB compressed chunks, logical
    // digest size in the URI, resource_name only on the first request,
    // compressed offsets, finish_write on the last request, then half-close.
    let resource =
        format!("uploads/00000000-0000-0000-0000-{upload:012}/compressed-blobs/zstd/{hash}/{size}");
    let requests: Vec<_> = compressed
        .chunks(16 * 1024)
        .enumerate()
        .map(|(chunk, data)| WriteRequest {
            resource_name: if chunk == 0 {
                resource.clone()
            } else {
                String::new()
            },
            write_offset: i64::try_from(chunk * 16 * 1024).unwrap(),
            finish_write: (chunk + 1) * 16 * 1024 >= compressed.len(),
            data: Bytes::copy_from_slice(data),
        })
        .collect();
    let response = client
        .write(tokio_stream::iter(requests))
        .await?
        .into_inner();
    assert_eq!(
        response.committed_size,
        i64::try_from(compressed.len()).unwrap()
    );
    for (kind, expected) in [
        ("compressed-blobs/zstd", compressed.as_slice()),
        ("blobs", raw),
    ] {
        let mut stream = client
            .read(ReadRequest {
                resource_name: format!("{kind}/{hash}/{size}"),
                read_offset: 0,
                read_limit: 0,
            })
            .await?
            .into_inner();
        let mut actual = Vec::new();
        while let Some(message) = stream.message().await? {
            actual.extend_from_slice(&message.data);
        }
        assert_eq!(
            actual, expected,
            "{kind} read must preserve the uploaded representation"
        );
    }
    Ok(())
}

#[nativelink_test]
async fn sharded_grpc_compressed_round_trip_and_identity_remote_fallback()
-> Result<(), Box<dyn core::error::Error>> {
    use std::collections::HashMap;

    use nativelink_config::stores::{GrpcSpec, ShardConfig, ShardSpec, SizePartitioningSpec};
    use nativelink_service::capabilities_server::CapabilitiesServer;
    use nativelink_store::grpc_store::GrpcStore;
    use nativelink_store::shard_store::ShardStore;
    use nativelink_store::size_partitioning_store::SizePartitioningStore;
    use tonic::transport::Server;
    use tonic::transport::server::TcpIncoming;

    for compression in [true, false] {
        let remote_manager = if compression {
            make_zstd_store_manager().await?
        } else {
            make_store_manager().await?
        };
        let remote = make_bytestream_server_with_remote_cache_compression(
            &remote_manager,
            None,
            compression,
        )?;
        let enabled = if compression {
            RemoteCacheCompressionInstances::from_enabled_instance_names(
                [INSTANCE_NAME.to_string()],
            )
        } else {
            RemoteCacheCompressionInstances::default()
        };
        let capabilities = CapabilitiesServer::new(&[], &HashMap::default(), &enabled, &[]).await?;
        let cas = nativelink_service::cas_server::CasServer::new(
            &[WithInstanceName {
                instance_name: INSTANCE_NAME.to_string(),
                config: nativelink_config::cas_server::CasStoreConfig {
                    cas_store: "main_cas".to_string(),
                    experimental_chunking: None,
                },
            }],
            &remote_manager,
            &enabled,
        )?;
        let listener = TcpIncoming::bind("127.0.0.1:0".parse()?)?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let server_task = spawn!("grpc_wire_remote", async move {
            Server::builder()
                .add_service(capabilities.into_service())
                .add_service(cas.into_service())
                .add_service(
                    nativelink_proto::google::bytestream::byte_stream_server::ByteStreamServer::new(
                        remote,
                    ),
                )
                .serve_with_incoming(listener)
                .await
                .unwrap();
        });
        let config: GrpcSpec = serde_json::from_value(serde_json::json!({
            "instance_name": INSTANCE_NAME, "endpoints": [{"address": endpoint}], "store_type": "cas",
            "experimental_remote_cache_compression": true, "rpc_timeout_s": 10
        }))?;
        let grpc = Store::new(GrpcStore::new(&config)?);
        let memory_spec = StoreSpec::Memory(MemorySpec::default());
        let shard = Store::new(ShardStore::new(
            &ShardSpec {
                stores: vec![ShardConfig {
                    store: memory_spec.clone(),
                    weight: None,
                }],
            },
            vec![grpc],
        )?);
        let local = make_zstd_store_manager()
            .await?
            .get_store("main_cas")
            .unwrap();
        let router = Store::new(SizePartitioningStore::new(
            &SizePartitioningSpec {
                size: 1,
                lower_store: memory_spec.clone(),
                upper_store: memory_spec,
            },
            local,
            shard,
        ));
        router.clone().into_inner().post_init().await?;
        assert_eq!(router.wire_compression_store().is_some(), compression);
        let manager = StoreManager::new();
        manager.add_store("main_cas", router)?;
        let proxy = Arc::new(make_bytestream_server_with_remote_cache_compression(
            &manager, None, true,
        )?);
        let raw = vec![b'x'; 128 * 1024];
        let hash = sha256_hex(&raw);
        let mut frames = zstd::stream::encode_all(&raw[..65536], 1)?;
        frames.extend(zstd::stream::encode_all(&raw[65536..], 7)?);
        let (tx, upload) = make_stream_and_writer_spawn(proxy.clone(), None);
        tx.send(Frame::data(encode_stream_proto(&WriteRequest {
            resource_name: make_compressed_resource_name(
                "4dcec57e-1389-4ab5-b188-4a59f22ceb63",
                &hash,
                raw.len(),
            ),
            write_offset: 0,
            finish_write: true,
            data: frames.clone().into(),
        })?))
        .await?;
        assert_eq!(
            upload.await??.into_inner().committed_size,
            i64::try_from(frames.len())?
        );
        let read = read_all_bytes(
            &proxy,
            ReadRequest {
                resource_name: format!(
                    "{INSTANCE_NAME}/compressed-blobs/zstd/{hash}/{}",
                    raw.len()
                ),
                read_offset: 0,
                read_limit: 0,
            },
        )
        .await?;
        if compression {
            assert_eq!(read, frames);
        }
        assert_eq!(zstd::stream::decode_all(read.as_slice())?, raw);
        let stored = remote_manager
            .get_store("main_cas")
            .unwrap()
            .get_part_unchunked(DigestInfo::try_new(&hash, raw.len())?, 0, None)
            .await?;
        assert_eq!(stored.as_ref(), raw.as_slice());
        drop(server_task);
    }
    Ok(())
}
