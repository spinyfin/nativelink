// Copyright 2026 Trace Machina, Inc. All rights reserved.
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
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt, stream};
use nativelink_config::stores::{GrpcSpec, Retry};
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::capabilities_server::{
    Capabilities, CapabilitiesServer,
};
use nativelink_proto::build::bazel::remote::execution::v2::{
    CacheCapabilities, FindMissingBlobsRequest, GetCapabilitiesRequest, ServerCapabilities,
};
use nativelink_proto::google::bytestream::byte_stream_server::{ByteStream, ByteStreamServer};
use nativelink_proto::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse,
};
use nativelink_store::grpc_store::GrpcStore;
use nativelink_util::buf_channel::make_buf_channel_pair;
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::{DigestHasher, DigestHasherFunc};
use nativelink_util::store_trait::{StoreDriver, StoreLike, WireCompressor};
use tokio::sync::Mutex;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, Streaming};

#[derive(Clone, Debug)]
struct Remote {
    advertised: Option<bool>,
    capability_failures: Arc<Mutex<Vec<tonic::Code>>>,
    capability_calls: Arc<AtomicUsize>,
    read_failures: usize,
    empty_before_failure: bool,
    raw: Bytes,
    frames: Bytes,
    writes: Arc<Mutex<Vec<WriteRequest>>>,
    reads: Arc<Mutex<Vec<String>>>,
    stall: usize,
    early_complete: bool,
    require_auth: bool,
}

impl Remote {
    fn new(advertised: Option<bool>) -> Self {
        let raw = Bytes::from(vec![b'x'; 128 * 1024]);
        // Distinct concatenated frames detect any decode/re-encode.
        let mut frames = zstd::stream::encode_all(&raw[..65536], 1).unwrap();
        frames.extend(zstd::stream::encode_all(&raw[65536..], 7).unwrap());
        Self {
            advertised,
            capability_failures: Arc::default(),
            capability_calls: Arc::default(),
            read_failures: 0,
            empty_before_failure: false,
            raw,
            frames: frames.into(),
            writes: Arc::default(),
            reads: Arc::default(),
            stall: 0,
            early_complete: false,
            require_auth: false,
        }
    }

    fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if self.require_auth
            && request
                .metadata()
                .get("authorization")
                .is_none_or(|value| value != "Bearer client")
        {
            return Err(Status::unauthenticated("client token required"));
        }
        Ok(())
    }

    fn digest(&self) -> DigestInfo {
        let mut hasher = DigestHasherFunc::Sha256.hasher();
        hasher.update(&self.raw);
        hasher.finalize_digest()
    }

    async fn start(&self) -> (String, nativelink_util::task::JoinHandleDropGuard<()>) {
        let listener = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let remote = self.clone();
        let task = nativelink_util::spawn!("grpc_wire_remote", async move {
            Server::builder()
                .add_service(CapabilitiesServer::new(remote.clone()))
                .add_service(ByteStreamServer::new(remote.clone()))
                .add_service(ContentAddressableStorageServer::new(remote))
                .serve_with_incoming(listener)
                .await
                .unwrap();
        });
        (endpoint, task)
    }
}

#[tonic::async_trait]
impl Capabilities for Remote {
    async fn get_capabilities(
        &self,
        request: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        self.capability_calls.fetch_add(1, Ordering::Relaxed);
        self.authorize(&request)?;
        let failure = self.capability_failures.lock().await.pop();
        if let Some(code) = failure {
            return Err(Status::new(code, "transient capability failure"));
        }
        let Some(advertised) = self.advertised else {
            return Err(Status::unimplemented("no capabilities service"));
        };
        Ok(Response::new(ServerCapabilities {
            cache_capabilities: Some(CacheCapabilities {
                supported_compressors: if advertised { vec![1] } else { vec![] },
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl ByteStream for Remote {
    type ReadStream = Pin<Box<dyn Stream<Item = Result<ReadResponse, Status>> + Send>>;
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let mut reads = self.reads.lock().await;
        reads.push(request.resource_name.clone());
        let fail = reads.len() <= self.read_failures;
        drop(reads);
        if fail {
            if self.empty_before_failure {
                return Ok(Response::new(Box::pin(stream::iter([
                    Ok(ReadResponse { data: Bytes::new() }),
                    Err(Status::unavailable("reset before payload")),
                ]))));
            }
            return Err(Status::unavailable("first read failed"));
        }
        let compressed = request.resource_name.contains("/compressed-blobs/zstd/");
        if compressed && self.advertised != Some(true) {
            return Err(Status::unimplemented("identity only"));
        }
        let data = if compressed {
            self.frames.clone()
        } else {
            self.raw.clone()
        };
        let stream: Self::ReadStream = match self.stall {
            1 => return futures::future::pending().await,
            2 => Box::pin(stream::pending()),
            3 => Box::pin(
                stream::iter([Ok(ReadResponse {
                    data: data.slice(..1),
                })])
                .chain(stream::pending()),
            ),
            4 => Box::pin(stream::iter([
                Ok(ReadResponse {
                    data: data.slice(..1),
                }),
                Err(Status::unavailable("interrupted frame")),
            ])),
            5 => Box::pin(stream::unfold((data, 0), |(data, offset)| async move {
                if offset == data.len() {
                    return None;
                }
                // Each wait is below rpc_timeout_s, but the transfer exceeds it.
                tokio::time::sleep(Duration::from_millis(400)).await;
                let end = (offset + data.len().div_ceil(4)).min(data.len());
                Some((
                    Ok(ReadResponse {
                        data: data.slice(offset..end),
                    }),
                    (data, end),
                ))
            })),
            _ => Box::pin(stream::iter([Ok(ReadResponse { data })])),
        };
        Ok(Response::new(stream))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.authorize(&request)?;
        if self.early_complete {
            return Ok(Response::new(WriteResponse { committed_size: -1 }));
        }
        let mut stream = request.into_inner();
        let mut bytes = BytesMut::new();
        let mut compressed = false;
        let mut finished = false;
        while let Some(request) = stream.message().await? {
            compressed = request.resource_name.contains("/compressed-blobs/zstd/");
            if compressed && self.advertised != Some(true) {
                return Err(Status::unimplemented("identity only"));
            }
            assert_eq!(request.write_offset, i64::try_from(bytes.len()).unwrap());
            bytes.extend_from_slice(&request.data);
            finished = request.finish_write;
            self.writes.lock().await.push(request);
            if finished {
                break;
            }
        }
        if !finished {
            return Err(Status::invalid_argument("missing EOF"));
        }
        let decoded = if compressed {
            zstd::stream::decode_all(bytes.as_ref())
                .map_err(|_| Status::invalid_argument("invalid zstd"))?
        } else {
            bytes.to_vec()
        };
        if decoded != self.raw {
            return Err(Status::invalid_argument("digest mismatch"));
        }
        Ok(Response::new(WriteResponse {
            committed_size: i64::try_from(bytes.len()).unwrap(),
        }))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("no resumable compressed uploads"))
    }
}

#[nativelink_test]
async fn grpc_unreachable_remote_initializes_without_wire_compression() -> Result<(), Error> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let store = GrpcStore::new(&spec(&endpoint))?;
    store.clone().post_init().await?;
    assert!(store.wire_compression_store().is_none());
    Ok(())
}

#[nativelink_test]
async fn grpc_forwards_client_credentials_after_unauthenticated_discovery() -> Result<(), Error> {
    use std::collections::HashMap;

    use nativelink_util::telemetry::ClientHeaders;
    use opentelemetry::Context;

    let mut remote = Remote::new(Some(true));
    remote.require_auth = true;
    let (endpoint, task) = remote.start().await;
    let mut config = spec(&endpoint);
    config.forward_headers.push("authorization".into());
    let store = GrpcStore::new(&config)?;
    store.clone().post_init().await?;
    assert!(store.clone().wire_compression_store().is_none());
    let guard = Context::map_current(|cx| {
        cx.with_value(ClientHeaders(Arc::new(HashMap::from([(
            "authorization".to_string(),
            "Bearer client".to_string(),
        )]))))
    })
    .attach();
    store
        .update_oneshot(remote.digest(), remote.raw.clone())
        .await?;
    assert_eq!(
        store.get_part_unchunked(remote.digest(), 0, None).await?,
        remote.raw
    );
    assert!(
        remote
            .reads
            .lock()
            .await
            .iter()
            .all(|name| name.contains("/blobs/"))
    );
    assert!(
        remote
            .writes
            .lock()
            .await
            .iter()
            .all(|request| request.resource_name.contains("/blobs/"))
    );
    drop(guard);
    drop(task);
    Ok(())
}

#[nativelink_test]
async fn grpc_requires_compression_on_every_endpoint() -> Result<(), Error> {
    let compressed = Remote::new(Some(true));
    let identity = Remote::new(Some(false));
    let (first, first_task) = compressed.start().await;
    let (second, second_task) = identity.start().await;
    let mut config = spec(&first);
    config.endpoints.extend(spec(&second).endpoints);
    let store = GrpcStore::new(&config)?;
    store.clone().post_init().await?;
    assert!(store.wire_compression_store().is_none());
    drop(first_task);
    drop(second_task);
    Ok(())
}

#[nativelink_test]
async fn grpc_chunks_large_frames_and_counts_early_completed_uploads() -> Result<(), Error> {
    use rand::{RngCore, SeedableRng};
    for early_complete in [false, true] {
        let mut remote = Remote::new(Some(true));
        let mut raw = vec![0; 5 * 1024 * 1024];
        rand::rngs::SmallRng::seed_from_u64(7).fill_bytes(&mut raw);
        remote.frames = zstd::stream::encode_all(raw.as_slice(), 1).unwrap().into();
        remote.raw = raw.into();
        remote.early_complete = early_complete;
        let (endpoint, task) = remote.start().await;
        let mut config = spec(&endpoint);
        config.rpc_timeout_s = 30;
        let store = GrpcStore::new(&config)?;
        store.clone().post_init().await?;
        let wire = store.clone().wire_compression_store().unwrap();
        let (mut tx, rx) = make_buf_channel_pair();
        let (count, ()) = tokio::try_join!(
            wire.update_compressed(
                remote.digest(),
                DigestHasherFunc::Sha256,
                WireCompressor::Zstd,
                rx
            ),
            async {
                tx.send(remote.frames.clone()).await?;
                tx.send_eof()
            }
        )?;
        assert_eq!(count, remote.frames.len() as u64);
        if !early_complete {
            let writes = remote.writes.lock().await;
            assert!(writes.len() > 2);
            assert!(writes.iter().all(|request| request.data.len()
                <= nativelink_util::proto_stream_utils::MAX_WRITE_REQUEST_DATA_BYTES));
            let bytes: Vec<u8> = writes
                .iter()
                .flat_map(|request| request.data.iter().copied())
                .collect();
            assert_eq!(bytes, remote.frames);
        }
        // The same framing helper also handles local encoding and identity uploads.
        if !early_complete {
            for compression in [true, false] {
                remote.writes.lock().await.clear();
                config.experimental_remote_cache_compression = Some(compression);
                let store = GrpcStore::new(&config)?;
                store.clone().post_init().await?;
                store
                    .update_oneshot(remote.digest(), remote.raw.clone())
                    .await?;
                if !early_complete {
                    let writes = remote.writes.lock().await;
                    assert!(writes.len() > 2);
                    assert!(writes.last().unwrap().finish_write);
                    assert!(writes.iter().all(|request| request.data.len()
                        <= nativelink_util::proto_stream_utils::MAX_WRITE_REQUEST_DATA_BYTES));
                }
            }
        }
        drop(task);
    }
    Ok(())
}

fn spec(endpoint: &str) -> GrpcSpec {
    let mut spec: GrpcSpec = serde_json::from_value(serde_json::json!({
        "instance_name": "remote", "store_type": "cas", "endpoints": [{"address": endpoint}],
        "experimental_remote_cache_compression": true, "rpc_timeout_s": 1
    }))
    .unwrap();
    spec.retry = Retry {
        max_retries: 0,
        ..Retry::default()
    };
    spec
}

#[nativelink_test]
async fn grpc_passthrough_preserves_frames_and_identity_batch_labels() -> Result<(), Error> {
    for legacy in [false, true] {
        let remote = Remote::new(Some(true));
        let (endpoint, task) = remote.start().await;
        let mut spec = spec(&endpoint);
        spec.use_legacy_resource_names = legacy;
        let store = GrpcStore::new(&spec)?;
        store.clone().post_init().await?;
        let wire = store.clone().wire_compression_store().unwrap();
        let digest = remote.digest();
        wire.clone()
            .update_compressed_oneshot(
                digest,
                DigestHasherFunc::Sha256,
                WireCompressor::Zstd,
                remote.frames.clone(),
            )
            .await?;
        let uploaded: Vec<u8> = remote
            .writes
            .lock()
            .await
            .iter()
            .flat_map(|r| r.data.iter().copied())
            .collect();
        assert_eq!(uploaded, remote.frames);
        let (tx, mut rx) = make_buf_channel_pair();
        let ((), streamed) = tokio::try_join!(
            wire.clone()
                .get_compressed(digest, WireCompressor::Zstd, tx),
            rx.consume(None)
        )?;
        assert_eq!(streamed, remote.frames);
        assert_eq!(
            wire.clone()
                .get_for_batch(digest, &[WireCompressor::Zstd])
                .await?,
            (remote.frames.clone(), Some(WireCompressor::Zstd))
        );
        assert_eq!(
            wire.clone().get_for_batch(digest, &[]).await?,
            (remote.raw.clone(), None)
        );
        let error = wire
            .update_compressed_oneshot(
                digest,
                DigestHasherFunc::Sha256,
                WireCompressor::Zstd,
                Bytes::from_static(b"invalid"),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, tonic::Code::InvalidArgument);
        drop(task);
    }
    Ok(())
}

#[nativelink_test]
async fn grpc_without_advertised_compression_uses_identity() -> Result<(), Error> {
    futures::future::try_join_all(
        [None, Some(false)]
            .into_iter()
            .map(|advertised| async move {
                let remote = Remote::new(advertised);
                let (endpoint, task) = remote.start().await;
                let store = GrpcStore::new(&spec(&endpoint))?;
                store.clone().post_init().await?;
                assert!(store.clone().wire_compression_store().is_none());
                // Live HTTP/2 transports use real-time keepalive bookkeeping.
                // Let their I/O run while the capability retry interval elapses.
                tokio::time::sleep(Duration::from_secs(61)).await;
                assert!(store.clone().wire_compression_store().is_none());
                assert_eq!(remote.capability_calls.load(Ordering::Relaxed), 1);
                store
                    .update_oneshot(remote.digest(), remote.raw.clone())
                    .await?;
                assert_eq!(
                    store.get_part_unchunked(remote.digest(), 0, None).await?,
                    remote.raw
                );
                assert!(
                    remote
                        .reads
                        .lock()
                        .await
                        .iter()
                        .all(|name| name.contains("/blobs/"))
                );
                assert!(
                    remote
                        .writes
                        .lock()
                        .await
                        .iter()
                        .all(|request| request.resource_name.contains("/blobs/"))
                );
                drop(task);
                Ok::<(), Error>(())
            }),
    )
    .await?;
    Ok(())
}

#[nativelink_test]
async fn grpc_reads_bound_headers_first_chunk_and_partial_stream() -> Result<(), Error> {
    for stall in 1..=3 {
        let mut remote = Remote::new(Some(true));
        remote.stall = stall;
        let (endpoint, task) = remote.start().await;
        let store = GrpcStore::new(&spec(&endpoint))?;
        store.clone().post_init().await?;
        let wire = store.clone().wire_compression_store().unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            wire.get_for_batch(remote.digest(), &[WireCompressor::Zstd]),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().code, tonic::Code::DeadlineExceeded);
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            store.read(ReadRequest {
                resource_name: format!(
                    "remote/blobs/{}/{}",
                    remote.digest().packed_hash(),
                    remote.raw.len()
                ),
                read_offset: 0,
                read_limit: 0,
            }),
        )
        .await
        .unwrap();
        match result {
            Err(error) => assert_eq!(error.code, tonic::Code::DeadlineExceeded),
            Ok(mut stream) => {
                assert!(stream.next().await.unwrap().is_ok());
                assert_eq!(
                    stream.next().await.unwrap().unwrap_err().code(),
                    tonic::Code::DeadlineExceeded
                );
            }
        }
        drop(task);
    }
    let mut remote = Remote::new(Some(true));
    remote.stall = 5;
    let (endpoint, task) = remote.start().await;
    let store = GrpcStore::new(&spec(&endpoint))?;
    store.clone().post_init().await?;
    let wire = store.clone().wire_compression_store().unwrap();
    let start = tokio::time::Instant::now();
    assert_eq!(
        wire.get_for_batch(remote.digest(), &[WireCompressor::Zstd])
            .await?
            .0,
        remote.frames
    );
    assert!(start.elapsed() > Duration::from_secs(1));
    let mut stream = store
        .read(ReadRequest {
            resource_name: format!(
                "remote/blobs/{}/{}",
                remote.digest().packed_hash(),
                remote.raw.len()
            ),
            read_offset: 0,
            read_limit: 0,
        })
        .await?;
    let mut received = BytesMut::new();
    while let Some(response) = stream.next().await {
        received.extend_from_slice(&response?.data);
        // The consumer may also pause longer than the remote idle bound.
        tokio::time::sleep(Duration::from_millis(1100)).await;
    }
    assert_eq!(received.freeze(), remote.raw);
    drop(task);
    Ok(())
}

#[nativelink_test]
async fn grpc_partial_compressed_failure_never_restarts_identity() -> Result<(), Error> {
    let mut remote = Remote::new(Some(true));
    remote.stall = 4;
    let (endpoint, task) = remote.start().await;
    let mut config = spec(&endpoint);
    config.retry.max_retries = 2;
    let store = GrpcStore::new(&config)?;
    store.clone().post_init().await?;
    let wire = store.wire_compression_store().unwrap();
    assert!(
        wire.get_for_batch(remote.digest(), &[WireCompressor::Zstd])
            .await
            .is_err()
    );
    let reads = remote.reads.lock().await;
    assert_eq!(reads.len(), 1);
    assert!(reads[0].contains("/compressed-blobs/zstd/"));
    drop(task);
    Ok(())
}

#[nativelink_test]
async fn grpc_find_missing_blobs_has_deadline() -> Result<(), Error> {
    let remote = Remote::new(Some(true));
    let (endpoint, task) = remote.start().await;
    let store = GrpcStore::new(&spec(&endpoint))?;
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        store.find_missing_blobs(Request::new(FindMissingBlobsRequest {
            instance_name: String::new(),
            blob_digests: vec![remote.digest().into()],
            digest_function: 1,
        })),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().code, tonic::Code::DeadlineExceeded);
    drop(task);
    Ok(())
}

use nativelink_proto::build::bazel::remote::execution::v2::content_addressable_storage_server::{
    ContentAddressableStorage, ContentAddressableStorageServer,
};
use nativelink_proto::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, FindMissingBlobsResponse, GetTreeRequest, GetTreeResponse,
    SpliceBlobRequest, SpliceBlobResponse, SplitBlobRequest, SplitBlobResponse,
};

#[tonic::async_trait]
impl ContentAddressableStorage for Remote {
    type GetTreeStream = Pin<Box<dyn Stream<Item = Result<GetTreeResponse, Status>> + Send>>;
    async fn find_missing_blobs(
        &self,
        _: Request<FindMissingBlobsRequest>,
    ) -> Result<Response<FindMissingBlobsResponse>, Status> {
        futures::future::pending().await
    }
    async fn batch_read_blobs(
        &self,
        _: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        Err(Status::unimplemented("unused RPC"))
    }
    async fn batch_update_blobs(
        &self,
        _: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        Err(Status::unimplemented("unused RPC"))
    }
    async fn get_tree(
        &self,
        _: Request<GetTreeRequest>,
    ) -> Result<Response<Self::GetTreeStream>, Status> {
        Ok(Response::new(Box::pin(
            stream::iter([Ok(GetTreeResponse::default())]).chain(stream::pending()),
        )))
    }
    async fn split_blob(
        &self,
        _: Request<SplitBlobRequest>,
    ) -> Result<Response<SplitBlobResponse>, Status> {
        Err(Status::unimplemented("unused RPC"))
    }
    async fn splice_blob(
        &self,
        _: Request<SpliceBlobRequest>,
    ) -> Result<Response<SpliceBlobResponse>, Status> {
        Err(Status::unimplemented("unused RPC"))
    }
}

#[nativelink_test]
async fn grpc_retries_compressed_reads_only_before_payload() -> Result<(), Error> {
    for empty_before_failure in [false, true] {
        let mut remote = Remote::new(Some(true));
        remote.read_failures = 1;
        remote.empty_before_failure = empty_before_failure;
        let (endpoint, task) = remote.start().await;
        let mut config = spec(&endpoint);
        config.retry.max_retries = 1;
        config.retry.delay = 0.0;
        let store = GrpcStore::new(&config)?;
        store.clone().post_init().await?;
        let result = store
            .wire_compression_store()
            .unwrap()
            .get_for_batch(remote.digest(), &[WireCompressor::Zstd])
            .await?;
        assert_eq!(result, (remote.frames.clone(), Some(WireCompressor::Zstd)));
        assert_eq!(remote.reads.lock().await.len(), 2);
        drop(task);
    }
    Ok(())
}

#[nativelink_test]
async fn grpc_capability_reprobe_recovers_and_is_rate_limited() -> Result<(), Error> {
    let codes = [
        tonic::Code::Unavailable,
        tonic::Code::Cancelled,
        tonic::Code::DeadlineExceeded,
        tonic::Code::Unknown,
        tonic::Code::Internal,
    ];
    futures::future::try_join_all(codes.into_iter().map(|code| async move {
        let remote = Remote::new(Some(true));
        remote.capability_failures.lock().await.push(code);
        let (endpoint, task) = remote.start().await;
        let store = GrpcStore::new(&spec(&endpoint))?;
        store.clone().post_init().await?;
        for _ in 0..20 {
            assert!(store.clone().wire_compression_store().is_none());
        }
        assert_eq!(remote.capability_calls.load(Ordering::Relaxed), 1);
        // Live HTTP/2 transports use real-time keepalive bookkeeping.
        // Let their I/O run while the capability retry interval elapses.
        tokio::time::sleep(Duration::from_secs(61)).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if store.clone().wire_compression_store().is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(remote.capability_calls.load(Ordering::Relaxed), 2);
        assert_eq!(
            store
                .wire_compression_store()
                .unwrap()
                .get_for_batch(remote.digest(), &[WireCompressor::Zstd])
                .await?
                .0,
            remote.frames
        );
        drop(task);
        Ok::<(), Error>(())
    }))
    .await?;
    Ok(())
}

#[nativelink_test]
async fn grpc_get_tree_bounds_message_stalls() -> Result<(), Error> {
    let remote = Remote::new(Some(true));
    let (endpoint, task) = remote.start().await;
    let store = GrpcStore::new(&spec(&endpoint))?;
    let stream = store
        .get_tree(Request::new(GetTreeRequest::default()))
        .await?
        .into_inner();
    tokio::pin!(stream);
    assert!(stream.next().await.unwrap().is_ok());
    let error = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    drop(task);
    Ok(())
}
