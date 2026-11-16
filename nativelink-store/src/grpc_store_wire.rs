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

//! Wire representation transport. The upstream CAS validates compressed uploads.

use core::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::unfold;
use nativelink_config::stores::StoreType;
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_proto::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient;
use nativelink_proto::build::bazel::remote::execution::v2::{GetCapabilitiesRequest, compressor};
use nativelink_proto::google::bytestream::ReadRequest;
use nativelink_util::buf_channel::{
    DropCloserReadHalf, DropCloserWriteHalf, make_buf_channel_pair,
};
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::{DigestHasherFunc, default_digest_hasher_func};
use nativelink_util::proto_stream_utils::WriteRequestStreamWrapper;
use nativelink_util::retry::RetryResult;
use nativelink_util::store_trait::{StoreLike, WireCompressionStore, WireCompressor};
use opentelemetry::Context;
use tokio::sync::Mutex;
use tonic::Request;
use uuid::Uuid;

use super::{GrpcStore, enrich_request};

impl GrpcStore {
    pub(super) fn maybe_probe_wire_compression(&self) {
        let Ok(permit) = self.capability_probe_slot.clone().try_acquire_owned() else {
            return;
        };
        if self
            .capability_retry_at
            .lock()
            .is_none_or(|at| tokio::time::Instant::now() < at)
        {
            return;
        }
        let Some(store) = self.weak_self.upgrade() else {
            return;
        };
        nativelink_util::background_spawn!("grpc_store_capability_retry", async move {
            if let Err(err) = store.negotiate_wire_compression().await {
                tracing::warn!(?err, "Retrying remote CAS capability discovery failed");
            }
            drop(permit);
        });
    }

    pub(super) async fn negotiate_wire_compression(&self) -> Result<(), Error> {
        if !self.remote_cache_compression_enabled || !matches!(self.store_type, StoreType::Cas) {
            return Ok(());
        }
        // Retry only on a later request, at most once per minute and one probe
        // at a time. Definitive answers below clear this deadline permanently.
        *self.capability_retry_at.lock() =
            Some(tokio::time::Instant::now() + core::time::Duration::from_mins(1));
        // The pool may select any endpoint. Probe all of them before promising
        // a representation; one unsupported endpoint disables the optimization.
        for endpoint in &self.capability_endpoints {
            let response = tokio::time::timeout(self.read_timeout(), async {
                let channel = endpoint.clone().connect().await.map_err(|err| {
                    make_err!(Code::Unavailable, "Connecting for capabilities: {err:?}")
                })?;
                CapabilitiesClient::new(channel)
                    .get_capabilities(enrich_request(
                        Request::new(GetCapabilitiesRequest {
                            instance_name: self.instance_name.clone(),
                        }),
                        &self.headers,
                        &self.forward_headers,
                    ))
                    .await
                    .err_tip(|| "Negotiating GrpcStore compression")
            })
            .await
            .unwrap_or_else(|_| {
                Err(make_err!(
                    Code::DeadlineExceeded,
                    "GrpcStore capability deadline exceeded"
                ))
            });
            let supported = match response {
                Ok(response) => response
                    .into_inner()
                    .cache_capabilities
                    .is_some_and(|caps| {
                        caps.supported_compressors
                            .contains(&i32::from(compressor::Value::Zstd))
                    }),
                Err(err) if err.code == Code::Unimplemented => false,
                Err(err)
                    if matches!(
                        err.code,
                        Code::Unavailable
                            | Code::Cancelled
                            | Code::Unknown
                            | Code::Internal
                            | Code::DeadlineExceeded
                            | Code::Unauthenticated
                            | Code::PermissionDenied
                    ) =>
                {
                    tracing::warn!(
                        ?err,
                        "Remote CAS compression capability not established; using identity transfers"
                    );
                    self.remote_compression_unavailable
                        .store(true, Ordering::Release);
                    return Ok(());
                }
                Err(err) => return Err(err),
            };
            if !supported {
                *self.capability_retry_at.lock() = None;
                tracing::info!("Remote CAS does not advertise zstd; using identity transfers");
                self.remote_compression_unavailable
                    .store(true, Ordering::Release);
                return Ok(());
            }
        }
        *self.capability_retry_at.lock() = None;
        self.remote_compression_unavailable
            .store(false, Ordering::Release);
        self.wire_compression_ready.store(true, Ordering::Release);
        Ok(())
    }

    pub(super) fn compressed_resource(
        &self,
        digest: DigestInfo,
        digest_function: DigestHasherFunc,
        upload: bool,
    ) -> String {
        let prefix = if upload {
            format!("{}/uploads/{}", self.instance_name, Uuid::new_v4())
        } else {
            self.instance_name.clone()
        };
        let function = if self.use_legacy_resource_names {
            String::new()
        } else {
            format!(
                "{}/",
                digest_function
                    .proto_digest_func()
                    .as_str_name()
                    .to_ascii_lowercase()
            )
        };
        format!(
            "{prefix}/compressed-blobs/zstd/{function}{}/{}",
            digest.packed_hash(),
            digest.size_bytes()
        )
    }
}

#[async_trait]
impl WireCompressionStore for GrpcStore {
    async fn update_compressed(
        self: Arc<Self>,
        digest: DigestInfo,
        digest_function: DigestHasherFunc,
        compressor: WireCompressor,
        reader: DropCloserReadHalf,
    ) -> Result<u64, Error> {
        let WireCompressor::Zstd = compressor;
        let resource = self.compressed_resource(digest, digest_function, true);
        let reader = Arc::new(Mutex::new(reader));
        let received = Arc::new(AtomicU64::new(0));
        let stream = Self::write_requests(resource, reader.clone(), received.clone(), None);
        // Compressed offsets cannot resume after failure. Delegate verification
        // to the remote CAS and propagate its errors without replaying a suffix.
        self.write_internal(WriteRequestStreamWrapper::from(stream).await?, false)
            .await?;
        // A duplicate upload may finish before the remote consumes all bytes.
        // Drain locally so callers still receive the complete wire byte count.
        let remaining = reader.lock().await.drain().await?;
        Ok(received.load(Ordering::Relaxed) + remaining)
    }

    async fn get_compressed(
        self: Arc<Self>,
        digest: DigestInfo,
        compressor: WireCompressor,
        writer: DropCloserWriteHalf,
    ) -> Result<(), Error> {
        let WireCompressor::Zstd = compressor;
        let digest_function = Context::current()
            .get::<DigestHasherFunc>()
            .map_or_else(default_digest_hasher_func, |value| *value);
        let request = ReadRequest {
            resource_name: self.compressed_resource(digest, digest_function, false),
            read_offset: 0,
            read_limit: 0,
        };
        let store = &self;
        self.retrier
            .retry(unfold(writer, move |mut writer| {
                let request = request.clone();
                async move {
                    let mut stream = match store.read_internal(request).await {
                        Ok(stream) => stream,
                        Err(err) => return Some((RetryResult::Retry(err), writer)),
                    };
                    let mut forwarded = false;
                    while let Some(message) = stream.next().await {
                        let data = match message {
                            Ok(message) => message.data,
                            Err(status) => {
                                let err = status.into();
                                let result = if forwarded {
                                    RetryResult::Err(err)
                                } else {
                                    RetryResult::Retry(err)
                                };
                                return Some((result, writer));
                            }
                        };
                        if !data.is_empty() {
                            if let Err(err) = writer.send(data).await {
                                return Some((RetryResult::Err(err), writer));
                            }
                            forwarded = true;
                        }
                    }
                    Some((
                        writer
                            .send_eof()
                            .map_or_else(RetryResult::Err, RetryResult::Ok),
                        writer,
                    ))
                }
            }))
            .await
            .err_tip(|| "in GrpcStore::get_compressed()")
    }

    async fn update_compressed_oneshot(
        self: Arc<Self>,
        digest: DigestInfo,
        digest_function: DigestHasherFunc,
        compressor: WireCompressor,
        data: Bytes,
    ) -> Result<(), Error> {
        let (mut tx, rx) = make_buf_channel_pair();
        let upload =
            WireCompressionStore::update_compressed(self, digest, digest_function, compressor, rx);
        let send = async {
            if !data.is_empty() {
                tx.send(data).await?;
            }
            tx.send_eof()
        };
        tokio::try_join!(upload, send)?;
        Ok(())
    }

    async fn get_for_batch(
        self: Arc<Self>,
        digest: DigestInfo,
        acceptable_compressors: &[WireCompressor],
    ) -> Result<(Bytes, Option<WireCompressor>), Error> {
        if !acceptable_compressors.contains(&WireCompressor::Zstd) {
            return Ok((self.get_part_unchunked(digest, 0, None).await?, None));
        }
        let (tx, mut rx) = make_buf_channel_pair();
        let ((), data) = tokio::try_join!(
            self.get_compressed(digest, WireCompressor::Zstd, tx),
            rx.consume(None)
        )?;
        Ok((data, Some(WireCompressor::Zstd)))
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use nativelink_macro::nativelink_test;

    use super::*;

    #[nativelink_test(start_paused = true)]
    async fn zero_write_deadline_allows_long_requests_but_reads_and_configured_writes_expire()
    -> Result<(), Error> {
        for seconds in [0, 1] {
            let mut spec: nativelink_config::stores::GrpcSpec = serde_json::from_value(serde_json::json!({
                "instance_name": "remote", "store_type": "cas", "endpoints": [{"address": "http://127.0.0.1:1"}], "rpc_timeout_s": seconds
            })).unwrap();
            spec.retry.max_retries = 0;
            let store = GrpcStore::new(&spec)?;
            let long_request = |()| async {
                tokio::time::sleep(Duration::from_secs(61)).await;
                Ok(())
            };
            let write = store
                .perform_request((), store.rpc_timeout, long_request)
                .await;
            if seconds == 0 {
                write?;
            } else {
                assert_eq!(write.unwrap_err().code, Code::DeadlineExceeded);
            }
            let read = store
                .perform_request((), store.read_timeout(), long_request)
                .await;
            assert_eq!(read.unwrap_err().code, Code::DeadlineExceeded);
        }
        Ok(())
    }
}
