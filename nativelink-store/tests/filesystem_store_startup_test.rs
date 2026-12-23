// Copyright 2026 Trace Machina, Inc. All rights reserved.
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License.
// See LICENSE file for details.

use core::pin::Pin;
use core::time::Duration;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use nativelink_config::stores::{EvictionPolicy, FilesystemSpec};
use nativelink_error::{Code, Error};
use nativelink_macro::nativelink_test;
use nativelink_store::filesystem_store::{
    DIGEST_FOLDER_V2, FileEntryImpl, FilesystemStore, FilesystemStoreTestHooks,
};
use nativelink_util::common::{DigestInfo, make_temp_path};
use nativelink_util::health_utils::{HealthStatus, HealthStatusIndicator};
use nativelink_util::store_trait::{StoreDriver, StoreKey, StoreLike};
use opentelemetry::metrics::{
    Counter, Histogram, HistogramBuilder, InstrumentBuilder, InstrumentProvider, Meter,
    MeterProvider, SyncInstrument,
};
use opentelemetry::{InstrumentationScope, KeyValue, global};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use tokio::time::{sleep, timeout};

type Observations = Arc<Mutex<Vec<(String, u64, Vec<KeyValue>)>>>;

#[derive(Clone, Debug, Default)]
struct Recorder(Observations);

#[derive(Debug)]
struct Instrument(String, Observations);

impl SyncInstrument<u64> for Instrument {
    fn measure(&self, value: u64, attrs: &[KeyValue]) {
        self.1.lock().push((self.0.clone(), value, attrs.to_vec()));
    }
}

impl MeterProvider for Recorder {
    fn meter_with_scope(&self, _scope: InstrumentationScope) -> Meter {
        Meter::new(Arc::new(self.clone()))
    }
}

impl InstrumentProvider for Recorder {
    fn u64_counter(&self, builder: InstrumentBuilder<'_, Counter<u64>>) -> Counter<u64> {
        Counter::new(Arc::new(Instrument(
            builder.name.to_string(),
            self.0.clone(),
        )))
    }

    fn u64_histogram(&self, builder: HistogramBuilder<'_, Histogram<u64>>) -> Histogram<u64> {
        Histogram::new(Arc::new(Instrument(
            builder.name.to_string(),
            self.0.clone(),
        )))
    }
}

impl Recorder {
    fn events(&self, cache: &'static str, event: &'static str, reason: &'static str) -> u64 {
        self.0
            .lock()
            .iter()
            .filter(|(n, _, labels)| {
                n == "hub.store.events"
                    && [
                        KeyValue::new("cache.type", cache),
                        KeyValue::new("event", event),
                        KeyValue::new("reason", reason),
                    ]
                    .iter()
                    .all(|a| labels.contains(a))
            })
            .map(|(_, value, _)| *value)
            .sum()
    }
}

const fn digest_for(id: u8, logical_size: u64) -> DigestInfo {
    DigestInfo::new([id; 32], logical_size)
}

/// Two `s2` files overflow `eager_scan_max_entries = 1` during the V2 probe, so
/// `d2` is opened but not consumed. The background scan's first readdir is then
/// a fresh `d2` iterator that is guaranteed to see files published after
/// `wait_until_cold_scan_paused`.
async fn seed_with_s2_probe_overflow(
    spec: &FilesystemSpec,
    digests: impl IntoIterator<Item = DigestInfo>,
    payload: Bytes,
) -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(spec).await?;
    store
        .update_oneshot(
            StoreKey::new_str("s2-overflow-a"),
            Bytes::from_static(b"aa"),
        )
        .await?;
    store
        .update_oneshot(
            StoreKey::new_str("s2-overflow-b"),
            Bytes::from_static(b"bb"),
        )
        .await?;
    for digest in digests {
        store.update_oneshot(digest, payload.clone()).await?;
    }
    Ok(())
}

fn highest_on_disk_generation(content_path: &str, digest: DigestInfo) -> u64 {
    let prefix = format!("{digest}-");
    std::fs::read_dir(format!("{content_path}/{DIGEST_FOLDER_V2}"))
        .unwrap()
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            name.strip_prefix(&prefix)?.parse().ok()
        })
        .max()
        .expect("digest has no on-disk generation file")
}

fn digest_generation_path(content_path: &str, digest: DigestInfo, generation: u64) -> String {
    format!("{content_path}/{DIGEST_FOLDER_V2}/{digest}-{generation}")
}

// magic(8) + block_size(8) + next_generation(8) + fingerprints(5*64) = 344
const DIGEST_COUNT_OFFSET: usize = 344;

#[nativelink_test]
async fn persisted_index_serves_on_demand_before_hydration_and_preserves_lru() -> Result<(), Error>
{
    let metrics = Recorder::default();
    global::set_meter_provider(metrics.clone());

    let spec = FilesystemSpec {
        content_path: make_temp_path("persisted-content"),
        temp_path: make_temp_path("persisted-temp"),
        eviction_policy: Some(EvictionPolicy {
            max_bytes: 4 * 4096 + 1,
            ..Default::default()
        }),
        ..Default::default()
    };

    // Stored byte lengths deliberately differ from digest logical sizes, matching
    // compressed CAS storage under `ZstdStore`.
    let k1 = digest_for(1, 100);
    let k2 = digest_for(2, 200);
    let k3 = digest_for(3, 300);
    let s1 = StoreKey::new_str("str-action-key");

    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        store.update_oneshot(k1, Bytes::from_static(b"c11")).await?;
        store
            .update_oneshot(k2, Bytes::from_static(b"c2222"))
            .await?;
        store
            .update_oneshot(k3, Bytes::from_static(b"c333333"))
            .await?;
        store
            .update_oneshot(s1.borrow(), Bytes::from_static(b"str-payload"))
            .await?;
        // Refresh `k1` via an existence check (`has`), which only updates
        // in-memory recency and does not touch filesystem `atime`. `k2` is now LRU.
        assert_eq!(store.has(k1).await?, Some(3));
        store.persist_index_on_shutdown().await;
    }

    let index_file = format!("{}/content.index", spec.temp_path);
    assert!(
        Path::new(&index_file).exists(),
        "clean shutdown must write content.index"
    );

    // Reopen with `eager_scan_max_entries = 1` so hydration runs in background
    // while immediate queries exercise on-demand persisted-snapshot promotion.
    let reopened = FilesystemStore::<FileEntryImpl>::new_with_eager_scan_limit(&spec, 1).await?;
    reopened.enable_cache_size_metrics(&[KeyValue::new("cache.type", "persisted")]);
    assert!(
        !Path::new(&index_file).exists(),
        "startup must consume content.index on open so crashes cannot reuse stale state"
    );

    // Immediate reads, existence checks, replacement, and deletion before waiting.
    assert_eq!(reopened.has(k3).await?, Some(7));
    assert_eq!(
        reopened.get_part_unchunked(s1.borrow(), 0, None).await?,
        Bytes::from_static(b"str-payload")
    );
    assert_eq!(
        reopened.get_part_unchunked(k1, 0, None).await?,
        Bytes::from_static(b"c11")
    );

    // Byte-identical duplicate upload against a persisted entry must be detected.
    reopened
        .update_oneshot(k3, Bytes::from_static(b"c333333"))
        .await?;
    assert_eq!(
        metrics.events("persisted", "duplicate", "byte_identical"),
        1
    );

    // Explicit deletion before or during hydration must never resurrect after hydration completes.
    assert!(Pin::new(reopened.as_ref()).remove(s1.borrow()).await?);

    // Rapid second clean shutdown (draining any remaining in-memory hydration) followed by reopen.
    reopened.persist_index_on_shutdown().await;
    drop(reopened);

    let third = FilesystemStore::<FileEntryImpl>::new_with_eager_scan_limit(&spec, 1).await?;
    third.enable_cache_size_metrics(&[KeyValue::new("cache.type", "third")]);
    third.wait_for_background_scan().await;

    assert_eq!(
        metrics.events("third", "inserted", "committed"),
        0,
        "persisted-index hydration must not emit upload commit events"
    );
    assert_eq!(third.has(s1.borrow()).await?, None);

    // Do not call `has(k2)` before triggering eviction (`has` refreshes LRU recency).
    // Inserting two more 4 KiB blocks pushes the 4-block cap over by one entry;
    // `k2` was the least-recently-used entry before shutdown and must be evicted first.
    let k4 = digest_for(4, 400);
    let k5 = digest_for(5, 500);
    third
        .update_oneshot(k4, Bytes::from_static(b"new-four"))
        .await?;
    third
        .update_oneshot(k5, Bytes::from_static(b"new-five"))
        .await?;
    assert_eq!(
        third.has(k2).await?,
        None,
        "persisted LRU victim k2 should be evicted before recently touched k1"
    );
    assert_eq!(third.has(k1).await?, Some(3));
    assert_eq!(third.has(k3).await?, Some(7));
    assert_eq!(third.has(k4).await?, Some(8));
    assert_eq!(third.has(k5).await?, Some(8));
    Ok(())
}

#[nativelink_test]
async fn external_change_or_corrupt_index_falls_back_to_cold_background_scan() -> Result<(), Error>
{
    let spec = FilesystemSpec {
        content_path: make_temp_path("fallback-content"),
        temp_path: make_temp_path("fallback-temp"),
        block_size: 1,
        ..Default::default()
    };
    let k1 = digest_for(11, 4);
    let k2 = digest_for(12, 4);
    let k3 = digest_for(13, 4);
    let extra = digest_for(14, 5);

    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        store
            .update_oneshot(k1, Bytes::from_static(b"aaaa"))
            .await?;
        store
            .update_oneshot(k2, Bytes::from_static(b"bbbb"))
            .await?;
        store
            .update_oneshot(k3, Bytes::from_static(b"cccc"))
            .await?;
        store.persist_index_on_shutdown().await;
    }

    // Mutate `content_path/d2` externally while the store is stopped so directory
    // fingerprints no longer match `content.index`.
    let extra_path = format!("{}/{DIGEST_FOLDER_V2}/{extra}-99", spec.content_path);
    std::fs::write(&extra_path, b"extra")?;

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_cold_scan_before_readdir();
    hooks.set_cold_scan_readdir_chunk(2);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_cold_scan_paused().await;
    // Replace `k2` and delete `k3` while the scan is paused. Deletion records a
    // tombstone so the scan retires the on-disk file without a per-key readdir.
    store
        .update_oneshot(k2, Bytes::from_static(b"BBBB"))
        .await?;
    assert!(Pin::new(store.as_ref()).remove(k3.into()).await?);

    hooks.release_cold_scan();
    store.wait_for_background_scan().await;
    assert_eq!(
        store.get_part_unchunked(k1, 0, None).await?,
        Bytes::from_static(b"aaaa")
    );
    assert_eq!(
        store.get_part_unchunked(k2, 0, None).await?,
        Bytes::from_static(b"BBBB")
    );
    assert_eq!(store.has(k3).await?, None);
    assert_eq!(
        store.get_part_unchunked(extra, 0, None).await?,
        Bytes::from_static(b"extra")
    );

    // Corrupt `content.index` bytes and verify checksum failure also falls back cleanly.
    store.persist_index_on_shutdown().await;
    drop(store);
    let index_path = format!("{}/content.index", spec.temp_path);
    let mut raw = std::fs::read(&index_path)?;
    let last = raw.len() - 1;
    raw[last] ^= 0xff;
    std::fs::write(&index_path, raw)?;

    let recovered = FilesystemStore::<FileEntryImpl>::new_with_eager_scan_limit(&spec, 1).await?;
    recovered.wait_for_background_scan().await;
    assert_eq!(
        recovered.get_part_unchunked(k2, 0, None).await?,
        Bytes::from_static(b"BBBB")
    );
    assert_eq!(
        recovered.get_part_unchunked(extra, 0, None).await?,
        Bytes::from_static(b"extra")
    );
    Ok(())
}

#[nativelink_test]
async fn upload_during_paused_cold_scan_stays_readable() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c1-upload-content"),
        temp_path: make_temp_path("c1-upload-temp"),
        block_size: 1,
        ..Default::default()
    };
    let existing = [
        digest_for(21, 4),
        digest_for(22, 4),
        digest_for(23, 4),
        digest_for(24, 4),
    ];
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for (i, digest) in existing.iter().enumerate() {
            store
                .update_oneshot(
                    *digest,
                    Bytes::from(vec![b'a' + u8::try_from(i).unwrap(); 4]),
                )
                .await?;
        }
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_cold_scan_before_readdir();
    hooks.set_cold_scan_readdir_chunk(2);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_cold_scan_paused().await;

    let uploaded = digest_for(25, 5);
    store
        .update_oneshot(uploaded, Bytes::from_static(b"fresh"))
        .await?;
    assert_eq!(
        store.get_part_unchunked(uploaded, 0, None).await?,
        Bytes::from_static(b"fresh")
    );

    hooks.release_cold_scan();
    store.wait_for_background_scan().await;
    assert_eq!(
        store.get_part_unchunked(uploaded, 0, None).await?,
        Bytes::from_static(b"fresh"),
        "cold scan must not unref a blob uploaded while it was running"
    );
    Ok(())
}

#[nativelink_test]
async fn remove_then_reupload_during_paused_cold_scan_keeps_new_bytes() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c1-reupload-content"),
        temp_path: make_temp_path("c1-reupload-temp"),
        block_size: 1,
        ..Default::default()
    };
    let k1 = digest_for(31, 4);
    let k2 = digest_for(32, 4);
    let k3 = digest_for(33, 4);
    let k4 = digest_for(34, 4);
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in [k1, k2, k3, k4] {
            store
                .update_oneshot(digest, Bytes::from_static(b"old!"))
                .await?;
        }
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_cold_scan_before_readdir();
    hooks.set_cold_scan_readdir_chunk(2);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_cold_scan_paused().await;
    assert!(Pin::new(store.as_ref()).remove(k3.into()).await?);
    store
        .update_oneshot(k3, Bytes::from_static(b"new!"))
        .await?;
    hooks.release_cold_scan();
    store.wait_for_background_scan().await;
    assert_eq!(
        store.get_part_unchunked(k3, 0, None).await?,
        Bytes::from_static(b"new!")
    );
    Ok(())
}

#[nativelink_test]
async fn paused_cold_scan_has_does_not_wait() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c2-content"),
        temp_path: make_temp_path("c2-temp"),
        block_size: 1,
        ..Default::default()
    };
    let keys = [
        digest_for(41, 4),
        digest_for(42, 4),
        digest_for(43, 4),
        digest_for(44, 4),
    ];
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in keys {
            store
                .update_oneshot(digest, Bytes::from_static(b"disk"))
                .await?;
        }
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_cold_scan_before_readdir();
    hooks.set_cold_scan_readdir_chunk(2);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_cold_scan_paused().await;

    let missing = digest_for(99, 4);
    assert_eq!(
        timeout(Duration::from_millis(200), store.has(missing))
            .await
            .expect("missing-key has() waited for the paused cold scan")?,
        None,
        "FindMissingBlobs of an absent key must not wait for the cold scan"
    );
    let mut unscanned = None;
    for digest in keys {
        let found = timeout(Duration::from_millis(200), store.has(digest))
            .await
            .expect("existing-key has() waited for the paused cold scan")?;
        if found.is_none() {
            unscanned = Some(digest);
        }
    }
    let existing = unscanned.expect(
        "unscanned on-disk keys must be reported missing during a cold scan so the client can re-upload",
    );

    let reading = store.clone();
    let read_task =
        tokio::spawn(async move { reading.get_part_unchunked(existing, 0, None).await });
    sleep(Duration::from_millis(50)).await;
    assert!(
        !read_task.is_finished(),
        "blob reads of not-yet-indexed keys must wait for the cold scan"
    );
    hooks.release_cold_scan();
    assert_eq!(
        timeout(Duration::from_secs(10), read_task)
            .await
            .expect("blob read hung")
            .expect("read task panicked")?,
        Bytes::from_static(b"disk")
    );
    store.wait_for_background_scan().await;
    assert_eq!(store.has(missing).await?, None);
    Ok(())
}

#[nativelink_test]
async fn shutdown_during_hydration_does_not_deadlock() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c3-content"),
        temp_path: make_temp_path("c3-temp"),
        eviction_policy: Some(EvictionPolicy {
            max_bytes: 16 * 4096,
            ..Default::default()
        }),
        ..Default::default()
    };
    let keys: Vec<_> = (1_u8..=8).map(|id| digest_for(id, u64::from(id))).collect();
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in &keys {
            store
                .update_oneshot(*digest, Bytes::from_static(b"payload"))
                .await?;
        }
        store.persist_index_on_shutdown().await;
    }

    let hooks = FilesystemStoreTestHooks::default();
    // Several small batches, so shutdown lands with hydration unfinished.
    hooks.set_hydration_insert_chunk(2);
    hooks.hold_hydration_after_prepare();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_hydration_after_prepare_paused().await;
    hooks.hold_persist_after_freeze();
    let persisting = store.clone();
    let persist_task = tokio::spawn(async move {
        persisting.persist_index_on_shutdown().await;
    });
    sleep(Duration::from_millis(100)).await;
    assert!(
        !persist_task.is_finished(),
        "persist must wait for the hydrator's in-flight claimed batch"
    );
    // Releasing hydration lets the batch finish; persist then reaches the
    // post-freeze barrier.
    hooks.release_hydration_after_prepare();
    hooks.wait_until_persist_after_freeze_paused().await;
    hooks.release_persist_after_freeze();
    timeout(Duration::from_secs(10), persist_task)
        .await
        .expect("persist_index_on_shutdown deadlocked")
        .expect("persist task panicked");
    drop(store);

    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    reopened.wait_for_background_scan().await;
    for digest in keys {
        assert_eq!(
            reopened.has(digest).await?,
            Some(7),
            "shutdown during hydration must persist every claimed key"
        );
    }
    Ok(())
}

#[nativelink_test]
async fn hydration_does_not_resurrect_removed_key() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c4-content"),
        temp_path: make_temp_path("c4-temp"),
        ..Default::default()
    };
    let k1 = digest_for(51, 4);
    let k2 = digest_for(52, 4);
    let k3 = digest_for(53, 4);
    let s1 = StoreKey::new_str("hydrate-remove");
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        store
            .update_oneshot(k1, Bytes::from_static(b"aaaa"))
            .await?;
        store
            .update_oneshot(k2, Bytes::from_static(b"bbbb"))
            .await?;
        store
            .update_oneshot(k3, Bytes::from_static(b"cccc"))
            .await?;
        store
            .update_oneshot(s1.borrow(), Bytes::from_static(b"str"))
            .await?;
        store.persist_index_on_shutdown().await;
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_hydration_after_prepare();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_hydration_after_prepare_paused().await;
    let _removed = Pin::new(store.as_ref()).remove(s1.borrow()).await?;
    hooks.release_hydration_after_prepare();
    store.wait_for_background_scan().await;
    assert_eq!(store.has(s1.borrow()).await?, None);
    store.persist_index_on_shutdown().await;
    drop(store);
    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    reopened.wait_for_background_scan().await;
    assert_eq!(reopened.has(s1.borrow()).await?, None);
    Ok(())
}

#[nativelink_test]
async fn shutdown_snapshot_includes_upload_paused_after_rename() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c5-content"),
        temp_path: make_temp_path("c5-temp"),
        block_size: 1,
        ..Default::default()
    };
    let hooks = FilesystemStoreTestHooks::default();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 4_096, hooks.clone()).await?;
    hooks.hold_emplace_after_rename();
    let uploaded = digest_for(61, 4);
    let updating = store.clone();
    let update_task = tokio::spawn(async move {
        updating
            .update_oneshot(uploaded, Bytes::from_static(b"live"))
            .await
    });
    hooks.wait_until_emplace_after_rename_paused().await;
    let persisting = store.clone();
    let persist_task = tokio::spawn(async move {
        persisting.persist_index_on_shutdown().await;
    });
    hooks.release_emplace_after_rename();
    update_task.await.expect("update task panicked")?;
    timeout(Duration::from_secs(10), persist_task)
        .await
        .expect("persist waited forever for in-flight upload")
        .expect("persist task panicked");
    drop(store);

    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    reopened.wait_for_background_scan().await;
    assert_eq!(
        reopened.get_part_unchunked(uploaded, 0, None).await?,
        Bytes::from_static(b"live")
    );
    Ok(())
}

#[nativelink_test]
async fn cold_scan_evicts_by_recency_across_readdir_chunks() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c6-content"),
        temp_path: make_temp_path("c6-temp"),
        eviction_policy: Some(EvictionPolicy {
            max_bytes: 4 * 4096 + 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let older = [
        digest_for(71, 100),
        digest_for(72, 200),
        digest_for(73, 300),
        digest_for(74, 400),
    ];
    let newest = digest_for(75, 500);
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in older {
            store
                .update_oneshot(digest, Bytes::from_static(b"older!!"))
                .await?;
        }
        sleep(Duration::from_secs(1)).await;
        store
            .update_oneshot(newest, Bytes::from_static(b"newest!"))
            .await?;
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.set_cold_scan_readdir_chunk(2);
    let store = FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks).await?;
    store.wait_for_background_scan().await;
    assert_eq!(
        store.has(newest).await?,
        Some(7),
        "newest atime must survive post-scan eviction even if readdir returned it last"
    );
    Ok(())
}

#[nativelink_test]
async fn complete_cold_scan_writes_index_before_shutdown() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c7-content"),
        temp_path: make_temp_path("c7-temp"),
        block_size: 1,
        ..Default::default()
    };
    let keys = [
        digest_for(81, 4),
        digest_for(82, 4),
        digest_for(83, 4),
        digest_for(84, 4),
    ];
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in keys {
            store
                .update_oneshot(digest, Bytes::from_static(b"idx!"))
                .await?;
        }
    }

    let store = FilesystemStore::<FileEntryImpl>::new_with_eager_scan_limit(&spec, 1).await?;
    store.wait_for_background_scan().await;
    let index_file = format!("{}/content.index", spec.temp_path);
    store.wait_for_post_scan_index_persist().await;
    assert!(
        Path::new(&index_file).exists(),
        "post-scan persist must write {index_file}"
    );
    Ok(())
}

#[nativelink_test]
async fn incomplete_cold_scan_does_not_write_index() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c8-content"),
        temp_path: make_temp_path("c8-temp"),
        block_size: 1,
        ..Default::default()
    };
    let keys = [
        digest_for(91, 4),
        digest_for(92, 4),
        digest_for(93, 4),
        digest_for(94, 4),
    ];
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in keys {
            store
                .update_oneshot(digest, Bytes::from_static(b"idx!"))
                .await?;
        }
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_cold_scan_before_readdir();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_cold_scan_paused().await;
    let persisting = store.clone();
    let persist_task = tokio::spawn(async move {
        persisting.persist_index_on_shutdown().await;
    });
    hooks.release_cold_scan();
    timeout(Duration::from_secs(10), persist_task)
        .await
        .expect("shutdown waited forever for an interrupted cold scan")
        .expect("persist task panicked");
    let index_file = format!("{}/content.index", spec.temp_path);
    assert!(
        !Path::new(&index_file).exists(),
        "an interrupted cold scan must not persist content.index"
    );
    Ok(())
}

#[nativelink_test]
async fn shutdown_at_capacity_upload_paused_after_rename_does_not_deadlock() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c3-cap-content"),
        temp_path: make_temp_path("c3-cap-temp"),
        eviction_policy: Some(EvictionPolicy {
            max_bytes: 2 * 4096 + 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let hooks = FilesystemStoreTestHooks::default();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 4_096, hooks.clone()).await?;
    store
        .update_oneshot(digest_for(1, 4), Bytes::from_static(b"one!"))
        .await?;
    store
        .update_oneshot(digest_for(2, 4), Bytes::from_static(b"two!"))
        .await?;
    hooks.hold_emplace_after_rename();
    let updating = store.clone();
    let update_task = tokio::spawn(async move {
        updating
            .update_oneshot(digest_for(3, 4), Bytes::from_static(b"evict"))
            .await
    });
    hooks.wait_until_emplace_after_rename_paused().await;
    let persisting = store.clone();
    let persist_task = tokio::spawn(async move {
        persisting.persist_index_on_shutdown().await;
    });
    hooks.release_emplace_after_rename();
    timeout(Duration::from_secs(10), persist_task)
        .await
        .expect("persist_index_on_shutdown deadlocked behind an evicting upload")
        .expect("persist task panicked");
    timeout(Duration::from_secs(10), update_task)
        .await
        .expect("capacity upload hung")
        .expect("update task panicked")?;
    Ok(())
}

#[nativelink_test]
async fn shutdown_replace_same_key_upload_paused_after_rename_does_not_deadlock()
-> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c3-repl-content"),
        temp_path: make_temp_path("c3-repl-temp"),
        block_size: 1,
        ..Default::default()
    };
    let hooks = FilesystemStoreTestHooks::default();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 4_096, hooks.clone()).await?;
    let key = digest_for(7, 4);
    store
        .update_oneshot(key, Bytes::from_static(b"old!"))
        .await?;
    hooks.hold_emplace_after_rename();
    let updating = store.clone();
    let update_task = tokio::spawn(async move {
        updating
            .update_oneshot(key, Bytes::from_static(b"new!"))
            .await
    });
    hooks.wait_until_emplace_after_rename_paused().await;
    let persisting = store.clone();
    let persist_task = tokio::spawn(async move {
        persisting.persist_index_on_shutdown().await;
    });
    hooks.release_emplace_after_rename();
    timeout(Duration::from_secs(10), persist_task)
        .await
        .expect("persist_index_on_shutdown deadlocked behind a replacing upload")
        .expect("persist task panicked");
    timeout(Duration::from_secs(10), update_task)
        .await
        .expect("replace upload hung")
        .expect("update task panicked")?;
    drop(store);
    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    reopened.wait_for_background_scan().await;
    assert_eq!(
        reopened.get_part_unchunked(key, 0, None).await?,
        Bytes::from_static(b"new!")
    );
    Ok(())
}

#[nativelink_test]
async fn hydration_remove_then_reupload_keeps_new_bytes() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c11-content"),
        temp_path: make_temp_path("c11-temp"),
        ..Default::default()
    };
    let k1 = digest_for(11, 4);
    let k2 = digest_for(12, 4);
    let k3 = digest_for(13, 4);
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in [k1, k2, k3] {
            store
                .update_oneshot(digest, Bytes::from_static(b"old!"))
                .await?;
        }
        store.persist_index_on_shutdown().await;
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_hydration_after_prepare();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_hydration_after_prepare_paused().await;
    assert!(Pin::new(store.as_ref()).remove(k2.into()).await?);
    store
        .update_oneshot(k2, Bytes::from_static(b"new!"))
        .await?;
    hooks.release_hydration_after_prepare();
    store.wait_for_background_scan().await;
    assert_eq!(
        store.get_part_unchunked(k2, 0, None).await?,
        Bytes::from_static(b"new!"),
        "hydration must not evict a key that was removed and re-uploaded"
    );
    Ok(())
}

#[nativelink_test]
async fn shutdown_reuses_live_index_from_cold_scan() -> Result<(), Error> {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;

    let spec = FilesystemSpec {
        content_path: make_temp_path("c7-reuse-content"),
        temp_path: make_temp_path("c7-reuse-temp"),
        ..Default::default()
    };
    let keys: Vec<DigestInfo> = (0u8..4).map(|i| digest_for(70 + i, 4)).collect();
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for &digest in &keys {
            store
                .update_oneshot(digest, Bytes::from_static(b"keep"))
                .await?;
        }
    }

    let index_file = format!("{}/content.index", spec.temp_path);
    assert!(!Path::new(&index_file).exists());

    let store = FilesystemStore::<FileEntryImpl>::new_with_eager_scan_limit(&spec, 1).await?;
    store.wait_for_background_scan().await;
    timeout(
        Duration::from_secs(5),
        store.wait_for_post_scan_index_persist(),
    )
    .await
    .expect("cold-scan index persist did not finish");
    assert!(
        Path::new(&index_file).exists(),
        "post-scan persist must write {index_file}"
    );
    #[cfg(unix)]
    let ino_before = std::fs::metadata(&index_file)
        .expect("index metadata before shutdown")
        .ino();
    let live_index_valid_before = store.live_index_is_valid();
    let mutation_epoch_before = store.mutation_epoch();
    assert!(
        live_index_valid_before,
        "NATIVELINK_INDEX_REUSE_RACE live_index_valid={live_index_valid_before} mutation_epoch={mutation_epoch_before}; post-scan persist must mark the live index valid before shutdown"
    );

    store.persist_index_on_shutdown().await;
    let live_index_valid_after = store.live_index_is_valid();
    let mutation_epoch_after = store.mutation_epoch();
    #[cfg(unix)]
    {
        let ino_after = std::fs::metadata(&index_file)
            .expect("index metadata after shutdown")
            .ino();
        assert_eq!(
            ino_before, ino_after,
            "NATIVELINK_INDEX_REUSE_RACE live_index_valid={live_index_valid_before}->{live_index_valid_after} mutation_epoch={mutation_epoch_before}->{mutation_epoch_after} ino_before={ino_before} ino_after={ino_after}; shutdown should reuse an unmutated live index written after cold scan"
        );
    }
    assert!(
        live_index_valid_after,
        "NATIVELINK_INDEX_REUSE_RACE live_index_valid={live_index_valid_before}->{live_index_valid_after} mutation_epoch={mutation_epoch_before}->{mutation_epoch_after}; reuse must leave the live index valid"
    );
    drop(store);

    let reopened = FilesystemStore::<FileEntryImpl>::new_with_eager_scan_limit(&spec, 1).await?;
    reopened.wait_for_background_scan().await;
    for digest in keys {
        assert_eq!(
            reopened.get_part_unchunked(digest, 0, None).await?,
            Bytes::from_static(b"keep")
        );
    }
    Ok(())
}

/// Force shutdown after the cold-scan index file exists and before
/// `live_index_valid` is published. Expect the inode to change.
#[nativelink_test]
async fn shutdown_before_live_index_valid_rewrites() -> Result<(), Error> {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;

    let spec = FilesystemSpec {
        content_path: make_temp_path("c7-force-rewrite-content"),
        temp_path: make_temp_path("c7-force-rewrite-temp"),
        ..Default::default()
    };
    let keys: Vec<DigestInfo> = (0u8..4).map(|i| digest_for(70 + i, 4)).collect();
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for &digest in &keys {
            store
                .update_oneshot(digest, Bytes::from_static(b"keep"))
                .await?;
        }
    }

    let index_file = format!("{}/content.index", spec.temp_path);
    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_persist_before_live();
    hooks.hold_persist_after_freeze();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    store.wait_for_background_scan().await;
    hooks.wait_until_persist_before_live_paused().await;
    assert!(
        Path::new(&index_file).exists(),
        "index file must exist before live_index_valid"
    );
    // Keep the old index open until the inodes are compared. The stale-index
    // unlink can run before the shutdown rewrite, and a freed inode number may
    // be reused for the new file.
    #[cfg(unix)]
    let old_index = std::fs::File::open(&index_file).expect("open index before shutdown");
    #[cfg(unix)]
    let ino_before = old_index
        .metadata()
        .expect("index metadata before shutdown")
        .ino();

    let shutting_down = store.clone();
    let shutdown_task =
        tokio::spawn(async move { shutting_down.persist_index_on_shutdown().await });
    hooks.wait_until_persist_after_freeze_paused().await;
    hooks.release_persist_before_live();
    hooks.release_persist_after_freeze();
    timeout(Duration::from_secs(10), shutdown_task)
        .await
        .expect("shutdown deadlocked while forcing pre-valid persist")
        .expect("shutdown task panicked");

    #[cfg(unix)]
    {
        let ino_after = std::fs::metadata(&index_file)
            .expect("index metadata after shutdown")
            .ino();
        assert_ne!(
            ino_before,
            ino_after,
            "NATIVELINK_INDEX_REUSE_RACE live_index_valid={} mutation_epoch={} ino_before={ino_before} ino_after={ino_after}; shutdown before live_index_valid must rewrite",
            store.live_index_is_valid(),
            store.mutation_epoch()
        );
        drop(old_index);
    }
    drop(store);
    Ok(())
}

#[nativelink_test]
async fn claimed_snapshot_key_returns_after_claiming_batch() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c5-claim-content"),
        temp_path: make_temp_path("c5-claim-temp"),
        ..Default::default()
    };
    let keys: Vec<_> = (1_u8..=6).map(|id| digest_for(80 + id, 4)).collect();
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in &keys {
            store
                .update_oneshot(*digest, Bytes::from_static(b"slot"))
                .await?;
        }
        store.persist_index_on_shutdown().await;
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.set_hydration_insert_chunk(2);
    hooks.hold_hydration_after_prepare();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_hydration_after_prepare_paused().await;

    let mru = keys[keys.len() - 1];
    let reading = store.clone();
    let read_task = tokio::spawn(async move { reading.get_part_unchunked(mru, 0, None).await });
    sleep(Duration::from_millis(50)).await;
    assert!(
        !read_task.is_finished(),
        "a claimed snapshot key must wait for the claiming batch"
    );
    hooks.pulse_hydration_after_prepare().await;
    // The hydrator pauses again on the next chunk. The waiter must return
    // after the claiming batch, not after the rest of hydration.
    hooks.wait_until_hydration_after_prepare_paused().await;
    assert_eq!(
        timeout(Duration::from_secs(10), read_task)
            .await
            .expect("claimed-slot waiter spun until hydration finished")
            .expect("read task panicked")?,
        Bytes::from_static(b"slot")
    );
    hooks.release_hydration_after_prepare();
    store.wait_for_background_scan().await;
    Ok(())
}

#[nativelink_test]
async fn claimed_snapshot_key_evicted_after_insert_does_not_wait_for_other_batches()
-> Result<(), Error> {
    // One entry fits, so each two-key batch evicts one of its keys right after
    // inserting it. A waiter on an evicted key must return when its own batch
    // is done, even while a later batch is still in flight.
    let spec = FilesystemSpec {
        content_path: make_temp_path("c5-evict-content"),
        temp_path: make_temp_path("c5-evict-temp"),
        ..Default::default()
    };
    let keys: Vec<_> = (1_u8..=6).map(|id| digest_for(120 + id, 4)).collect();
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in &keys {
            store
                .update_oneshot(*digest, Bytes::from_static(b"slot"))
                .await?;
        }
        store.persist_index_on_shutdown().await;
    }
    // Reopen with room for a single entry so each batch evicts on insert.
    let spec = FilesystemSpec {
        eviction_policy: Some(EvictionPolicy {
            max_bytes: 4096,
            ..Default::default()
        }),
        ..spec
    };
    let hooks = FilesystemStoreTestHooks::default();
    hooks.set_hydration_insert_chunk(2);
    hooks.hold_hydration_after_prepare();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_hydration_after_prepare_paused().await;

    // The two most recent keys form the first batch.
    let first_batch = [keys[keys.len() - 1], keys[keys.len() - 2]];
    let readers: Vec<_> = first_batch
        .into_iter()
        .map(|digest| {
            let reading = store.clone();
            tokio::spawn(async move { reading.get_part_unchunked(digest, 0, None).await })
        })
        .collect();
    sleep(Duration::from_millis(50)).await;
    assert!(
        readers.iter().all(|reader| !reader.is_finished()),
        "claimed snapshot keys must wait for the claiming batch"
    );
    hooks.pulse_hydration_after_prepare().await;
    // The next batch is now claimed and held in flight.
    hooks.wait_until_hydration_after_prepare_paused().await;
    let mut missing = 0;
    for reader in readers {
        let result = timeout(Duration::from_secs(10), reader)
            .await
            .expect("waiter on a claimed slot waited for an unrelated in-flight batch")
            .expect("read task panicked");
        match result {
            Ok(bytes) => assert_eq!(bytes, Bytes::from_static(b"slot")),
            Err(err) => {
                assert_eq!(err.code, Code::NotFound);
                missing += 1;
            }
        }
    }
    assert!(
        missing >= 1,
        "the batch must have evicted a key right after inserting it"
    );
    hooks.release_hydration_after_prepare();
    store.wait_for_background_scan().await;
    Ok(())
}

#[nativelink_test]
async fn paused_cold_scan_action_cache_read_of_absent_key_does_not_wait() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c1-ac-content"),
        temp_path: make_temp_path("c1-ac-temp"),
        block_size: 1,
        ..Default::default()
    };
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for id in 61_u8..=64 {
            store
                .update_oneshot(digest_for(id, 4), Bytes::from_static(b"disk"))
                .await?;
        }
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_cold_scan_before_readdir();
    hooks.set_cold_scan_readdir_chunk(2);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    store.set_cold_scan_reads_miss(true);
    hooks.wait_until_cold_scan_paused().await;

    let err = timeout(
        Duration::from_millis(500),
        store.get_part_unchunked(digest_for(99, 4), 0, None),
    )
    .await
    .expect("an action-cache read of an absent key waited for the cold scan")
    .expect_err("an absent key cannot be read");
    assert_eq!(err.code, Code::NotFound);

    hooks.release_cold_scan();
    store.wait_for_background_scan().await;
    assert_eq!(
        store.get_part_unchunked(digest_for(62, 4), 0, None).await?,
        Bytes::from_static(b"disk"),
        "once the scan is done the on-disk entry is readable"
    );
    Ok(())
}

#[nativelink_test]
async fn cold_scan_keeps_file_published_by_concurrent_reupload_of_removed_key() -> Result<(), Error>
{
    let spec = FilesystemSpec {
        content_path: make_temp_path("c3-live-content"),
        temp_path: make_temp_path("c3-live-temp"),
        block_size: 1,
        ..Default::default()
    };
    let keys = [
        digest_for(71, 4),
        digest_for(72, 4),
        digest_for(73, 4),
        digest_for(74, 4),
    ];
    seed_with_s2_probe_overflow(&spec, keys, Bytes::from_static(b"old!")).await?;

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_cold_scan_before_readdir();
    hooks.reopen_cold_scan_dir_on_resume();
    hooks.hold_emplace_after_rename();
    hooks.set_cold_scan_readdir_chunk(16);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_cold_scan_paused().await;

    // Remove, then re-upload: the upload publishes its file and stops before
    // its map insert, while the scan has not yet read the directory.
    let target = keys[1];
    assert!(Pin::new(store.as_ref()).remove(target.into()).await?);
    let uploading = store.clone();
    let upload_task = tokio::spawn(async move {
        uploading
            .update_oneshot(target, Bytes::from_static(b"new!"))
            .await
    });
    hooks.wait_until_emplace_after_rename_paused().await;

    // The scan now reads the published file and inserts it before the upload
    // does.
    hooks.release_cold_scan();
    timeout(Duration::from_secs(10), store.wait_for_background_scan())
        .await
        .expect("cold scan did not finish");
    hooks.release_emplace_after_rename();
    timeout(Duration::from_secs(10), upload_task)
        .await
        .expect("upload hung")
        .expect("upload task panicked")?;

    assert_eq!(
        store.get_part_unchunked(target, 0, None).await?,
        Bytes::from_static(b"new!"),
        "the scan must not retire the file a live re-upload just published"
    );
    Ok(())
}

#[nativelink_test]
async fn cold_scan_does_not_resurrect_key_removed_before_insert() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c7-tombstone-content"),
        temp_path: make_temp_path("c7-tombstone-temp"),
        block_size: 1,
        ..Default::default()
    };
    let keys = [
        digest_for(91, 4),
        digest_for(92, 4),
        digest_for(93, 4),
        digest_for(94, 4),
    ];
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in keys {
            store
                .update_oneshot(digest, Bytes::from_static(b"old!"))
                .await?;
        }
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_cold_scan_before_insert();
    hooks.set_cold_scan_readdir_chunk(16);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_cold_scan_before_insert_paused().await;
    assert!(Pin::new(store.as_ref()).remove(keys[2].into()).await?);
    hooks.release_cold_scan_before_insert();
    store.wait_for_background_scan().await;
    assert_eq!(
        store.has(keys[2]).await?,
        None,
        "a remove that races the scan insert must not be resurrected"
    );
    Ok(())
}

#[nativelink_test]
async fn cold_scan_retries_transient_readdir_failure() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c8-retry-content"),
        temp_path: make_temp_path("c8-retry-temp"),
        block_size: 1,
        ..Default::default()
    };
    let keys = [
        digest_for(101, 4),
        digest_for(102, 4),
        digest_for(103, 4),
        digest_for(104, 4),
    ];
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in keys {
            store
                .update_oneshot(digest, Bytes::from_static(b"ok!!"))
                .await?;
        }
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.fail_next_cold_scan_readdirs(1);
    let store = FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks).await?;
    store.wait_for_background_scan().await;
    for digest in keys {
        assert_eq!(
            store.get_part_unchunked(digest, 0, None).await?,
            Bytes::from_static(b"ok!!")
        );
    }
    match HealthStatusIndicator::check_health(&*store, "".into()).await {
        HealthStatus::Ok { .. } => {}
        other => panic!("retrying scan should leave health ok, got {other:?}"),
    }
    Ok(())
}

#[nativelink_test]
async fn exhausted_cold_scan_retries_mark_health_failed() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c8-fail-content"),
        temp_path: make_temp_path("c8-fail-temp"),
        block_size: 1,
        ..Default::default()
    };
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        store
            .update_oneshot(digest_for(111, 4), Bytes::from_static(b"keep"))
            .await?;
    }

    let hooks = FilesystemStoreTestHooks::default();
    hooks.fail_next_cold_scan_readdirs(32);
    // Eager limit 0 so the single on-disk entry is not fully consumed during
    // construction; the injected readdir failures must hit the background scan.
    let store = FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 0, hooks).await?;
    store.wait_for_background_scan().await;
    match HealthStatusIndicator::check_health(&*store, "".into()).await {
        HealthStatus::Failed { message, .. } => {
            assert!(
                message.contains("background directory scan failed"),
                "unexpected health message: {message}"
            );
        }
        other => panic!("exhausted retries should fail health, got {other:?}"),
    }
    Ok(())
}

#[nativelink_test]
async fn oversized_index_counts_fall_back_to_scan_instead_of_allocating() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c9-content"),
        temp_path: make_temp_path("c9-temp"),
        block_size: 1,
        ..Default::default()
    };
    let k1 = digest_for(121, 4);
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        store
            .update_oneshot(k1, Bytes::from_static(b"data"))
            .await?;
        store.persist_index_on_shutdown().await;
    }

    let index_path = format!("{}/content.index", spec.temp_path);
    let mut raw = std::fs::read(&index_path)?;
    raw[DIGEST_COUNT_OFFSET..DIGEST_COUNT_OFFSET + 8].copy_from_slice(&u64::MAX.to_le_bytes());
    std::fs::write(&index_path, raw)?;

    let recovered = FilesystemStore::<FileEntryImpl>::new_with_eager_scan_limit(&spec, 1).await?;
    recovered.wait_for_background_scan().await;
    assert_eq!(
        recovered.get_part_unchunked(k1, 0, None).await?,
        Bytes::from_static(b"data")
    );
    Ok(())
}

#[nativelink_test]
async fn shutdown_snapshot_rejects_removal_after_path_extraction() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("snapshot-removal-content"),
        temp_path: make_temp_path("snapshot-removal-temp"),
        ..Default::default()
    };
    let hooks = FilesystemStoreTestHooks::default();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 100, hooks.clone()).await?;
    let key = digest_for(91, 4);
    store
        .update_oneshot(key, Bytes::from_static(b"data"))
        .await?;
    hooks.hold_persist_after_snapshot();
    let saving = store.clone();
    let task = tokio::spawn(async move {
        saving.persist_index_on_shutdown().await;
    });
    hooks.wait_until_persist_after_snapshot_paused().await;
    // Remove the already-copied content file before the writer starts. The
    // fingerprints must cover extraction as well as serialization.
    let path = std::fs::read_dir(format!("{}/d2", spec.content_path))?
        .next()
        .unwrap()?
        .path();
    std::fs::remove_file(path)?;
    hooks.release_persist_after_snapshot();
    task.await.unwrap();
    assert!(!Path::new(&format!("{}/content.index", spec.temp_path)).exists());
    drop(store);
    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    reopened.wait_for_background_scan().await;
    assert_eq!(reopened.has(key).await?, None);
    Ok(())
}

#[nativelink_test]
async fn delayed_unlink_preserves_newer_shutdown_index() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("live-race-content"),
        temp_path: make_temp_path("live-race-temp"),
        ..Default::default()
    };
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for id in 1..=4 {
            store
                .update_oneshot(digest_for(id, 4), Bytes::from_static(b"data"))
                .await?;
        }
    }
    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_persist_after_live();
    hooks.hold_unlink_before_lock();
    hooks.hold_unlink_finished();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_persist_after_live_paused().await;
    let added = digest_for(95, 4);
    store
        .update_oneshot(added, Bytes::from_static(b"more"))
        .await?;
    hooks.wait_until_unlink_before_lock_paused().await;
    hooks.release_persist_after_live();
    store.persist_index_on_shutdown().await;
    // An invalidation scheduled for the cold-scan index must not delete the
    // newer clean-shutdown index when it finally runs.
    hooks.release_unlink_before_lock();
    hooks.wait_until_unlink_finished_paused().await;
    assert!(Path::new(&format!("{}/content.index", spec.temp_path)).exists());
    hooks.release_unlink_finished();
    drop(store);
    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    assert_eq!(reopened.has(added).await?, Some(4));
    Ok(())
}

#[nativelink_test]
async fn mutation_before_live_publication_forces_shutdown_rewrite() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("live-before-content"),
        temp_path: make_temp_path("live-before-temp"),
        ..Default::default()
    };
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for id in 1..=4 {
            store
                .update_oneshot(digest_for(id, 4), Bytes::from_static(b"data"))
                .await?;
        }
    }
    let hooks = FilesystemStoreTestHooks::default();
    hooks.hold_persist_before_live();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_persist_before_live_paused().await;
    let added = digest_for(96, 4);
    store
        .update_oneshot(added, Bytes::from_static(b"more"))
        .await?;
    hooks.release_persist_before_live();
    store.persist_index_on_shutdown().await;
    drop(store);
    // Force index hydration to pause: a fresh cold scan cannot hide a missing
    // entry in the shutdown index by discovering it before the assertion.
    let reopen_hooks = FilesystemStoreTestHooks::default();
    reopen_hooks.hold_cold_scan_before_readdir();
    reopen_hooks.hold_hydration_after_prepare();
    let reopened =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, reopen_hooks.clone())
            .await?;
    assert_eq!(reopened.has(added).await?, Some(4));
    reopen_hooks.release_cold_scan();
    reopen_hooks.release_hydration_after_prepare();
    Ok(())
}

#[nativelink_test]
async fn cold_scan_does_not_retire_live_upload_when_removed_after_rename() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c1-live-remove-content"),
        temp_path: make_temp_path("c1-live-remove-temp"),
        block_size: 1,
        ..Default::default()
    };
    let keys = [
        digest_for(81, 4),
        digest_for(82, 4),
        digest_for(83, 4),
        digest_for(84, 4),
    ];
    seed_with_s2_probe_overflow(&spec, keys, Bytes::from_static(b"old!")).await?;

    let hooks = FilesystemStoreTestHooks::default();
    hooks.capture_cold_scan_observations();
    hooks.hold_cold_scan_before_readdir();
    hooks.reopen_cold_scan_dir_on_resume();
    hooks.hold_cold_scan_after_insert();
    hooks.hold_emplace_after_rename();
    hooks.set_cold_scan_readdir_chunk(16);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&spec, 1, hooks.clone()).await?;
    hooks.wait_until_cold_scan_paused().await;

    // Upload publishes generation G and pauses before its map insert.
    let target = keys[1];
    let uploading = store.clone();
    let upload_task = tokio::spawn(async move {
        uploading
            .update_oneshot(target, Bytes::from_static(b"new!"))
            .await
    });
    hooks.wait_until_emplace_after_rename_paused().await;
    let published_generation = highest_on_disk_generation(&spec.content_path, target);
    let published_path = digest_generation_path(&spec.content_path, target, published_generation);
    let target_key = StoreKey::from(target);

    // A concurrent remove records tombstone G + 1 while generation G is still
    // in live_emplaced. The cold scan must not unref the file on disk.
    assert!(Pin::new(store.as_ref()).remove(target.into()).await?);
    hooks.release_cold_scan();
    timeout(
        Duration::from_secs(10),
        hooks.wait_until_cold_scan_after_insert_paused(),
    )
    .await
    .expect("cold scan did not reach post-insert");
    assert!(
        hooks.cold_scan_observed(&target_key, published_generation),
        "cold scan must observe the published generation while the upload is paused; saw {:?}",
        hooks.cold_scan_observed_entries()
    );
    assert!(
        hooks.cold_scan_skipped_live(&target_key, published_generation),
        "cold scan must skip the live-emplaced generation rather than insert a second Arc; saw {:?}",
        hooks.cold_scan_observed_entries()
    );
    assert!(
        !upload_task.is_finished(),
        "upload must still be paused after the scan inserted its batch"
    );

    hooks.release_emplace_after_rename();
    timeout(Duration::from_secs(10), upload_task)
        .await
        .expect("upload hung")
        .expect("upload task panicked")?;
    assert!(
        Path::new(&published_path).exists(),
        "completing the live upload must not lose the published file before drop_scanned"
    );

    hooks.release_cold_scan_after_insert();
    timeout(Duration::from_secs(10), store.wait_for_background_scan())
        .await
        .expect("cold scan did not finish");

    assert!(
        Path::new(&published_path).exists(),
        "drop_scanned_if_superseded must not unref the file emplace_file returned Ok for"
    );
    assert_eq!(
        store.get_part_unchunked(target, 0, None).await?,
        Bytes::from_static(b"new!"),
        "cold scan must not unref a live emplaced file"
    );
    Ok(())
}

#[nativelink_test]
async fn remove_unhydrated_snapshot_key_does_not_evict_live_entry() -> Result<(), Error> {
    let spec = FilesystemSpec {
        content_path: make_temp_path("c3-remove-no-evict-content"),
        temp_path: make_temp_path("c3-remove-no-evict-temp"),
        block_size: 4096,
        ..Default::default()
    };
    let k1 = digest_for(101, 4);
    let k2 = digest_for(102, 4);
    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        for digest in [k1, k2] {
            store
                .update_oneshot(digest, Bytes::from_static(b"data"))
                .await?;
        }
        store.persist_index_on_shutdown().await;
    }

    let reopen_spec = FilesystemSpec {
        eviction_policy: Some(EvictionPolicy {
            max_bytes: 4096 + 1,
            ..Default::default()
        }),
        ..spec
    };
    let hooks = FilesystemStoreTestHooks::default();
    hooks.set_hydration_insert_chunk(1);
    hooks.hold_hydration_after_prepare();
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_test_hooks(&reopen_spec, 1, hooks.clone())
            .await?;
    timeout(
        Duration::from_secs(10),
        hooks.wait_until_hydration_after_prepare_paused(),
    )
    .await
    .expect("hydration did not pause");

    // Upload a fresh live key so the map is at max_bytes while k1 (LRU) remains
    // unhydrated (hydration processes MRU-to-LRU with chunk size 1, so only k2
    // is claimed by the paused batch).
    let live = digest_for(103, 4);
    store
        .update_oneshot(live, Bytes::from_static(b"live"))
        .await?;
    assert_eq!(store.has(live).await?, Some(4));

    // Removing the unhydrated k1 must not evict `live` just to remove k1 moments later.
    assert!(Pin::new(store.as_ref()).remove(k1.into()).await?);
    assert_eq!(
        store.has(live).await?,
        Some(4),
        "removing an unhydrated snapshot key must not evict a live entry"
    );

    hooks.release_hydration_after_prepare();
    timeout(Duration::from_secs(10), store.wait_for_background_scan())
        .await
        .expect("hydration did not finish");
    Ok(())
}
