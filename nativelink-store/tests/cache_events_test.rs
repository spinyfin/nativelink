// Copyright 2026 Trace Machina, Inc. All rights reserved.
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License.
// See LICENSE file for details.

use std::fs::FileTimes;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use nativelink_config::stores::{EvictionPolicy, FilesystemSpec};
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_store::filesystem_store::{DIGEST_FOLDER_V2, FileEntryImpl, FilesystemStore};
use nativelink_util::buf_channel::make_buf_channel_pair;
use nativelink_util::common::{DigestInfo, make_temp_path};
use nativelink_util::store_trait::{StoreDriver, StoreLike, UploadSizeInfo};
use opentelemetry::metrics::{
    Counter, Histogram, HistogramBuilder, InstrumentBuilder, InstrumentProvider, Meter,
    MeterProvider, SyncInstrument,
};
use opentelemetry::{InstrumentationScope, KeyValue, global};
use parking_lot::Mutex;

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
    fn total(&self, name: &str, attrs: &[KeyValue]) -> u64 {
        self.0
            .lock()
            .iter()
            .filter(|(n, _, labels)| n == name && attrs.iter().all(|a| labels.contains(a)))
            .map(|(_, value, _)| value)
            .sum()
    }
    fn events(&self, cache: &'static str, event: &'static str, reason: &'static str) -> u64 {
        self.total(
            "hub.store.events",
            &[
                KeyValue::new("cache.type", cache),
                KeyValue::new("event", event),
                KeyValue::new("reason", reason),
            ],
        )
    }
}

// Own test binary: install the meter provider before any instruments initialize.
#[nativelink_test]
async fn real_files_classify_replacements_duplicates_and_capacity_removals() -> Result<(), Error> {
    let metrics = Recorder::default();
    global::set_meter_provider(metrics.clone());
    let config = FilesystemSpec {
        content_path: make_temp_path("events-content"),
        temp_path: make_temp_path("events-temp"),
        eviction_policy: Some(EvictionPolicy {
            max_bytes: 3 * 4096,
            ..Default::default()
        }),
        ..Default::default()
    };
    let store = FilesystemStore::<FileEntryImpl>::new(&config).await?;
    store.enable_cache_size_metrics(&[KeyValue::new("cache.type", "small")]);
    let a = DigestInfo::new([1; 32], 3);
    let b = DigestInfo::new([2; 32], 3);
    let c = DigestInfo::new([3; 32], 3);
    store.update_oneshot(a, "abc".into()).await?;
    store.update_oneshot(a, "abc".into()).await?; // Byte-identical: rejected before publish.
    store.update_oneshot(a, "xyz".into()).await?; // Same key, different stored bytes.
    assert_eq!(metrics.events("small", "duplicate", "byte_identical"), 1);
    assert_eq!(metrics.events("small", "removed", "replaced"), 1);
    assert_eq!(metrics.events("small", "removed", "lru"), 0);
    store.update_oneshot(b, "abc".into()).await?;
    store.update_oneshot(c, "abc".into()).await?; // Three blocks meet max_bytes; remove a.
    assert_eq!(store.has(a).await?, None);
    assert_eq!(metrics.events("small", "removed", "lru"), 1);
    let labels = [
        KeyValue::new("cache.type", "small"),
        KeyValue::new("reason", "lru"),
        KeyValue::new("representation", "allocated"),
    ];
    assert_eq!(metrics.total("hub.store.event.bytes", &labels), 4096);
    let labels = [
        KeyValue::new("cache.type", "small"),
        KeyValue::new("reason", "lru"),
        KeyValue::new("representation", "stored"),
    ];
    assert_eq!(metrics.total("hub.store.event.bytes", &labels), 3);
    assert!(store.get_evicting_map().remove(&b.into()).await);
    assert_eq!(metrics.events("small", "removed", "explicit"), 1);
    assert_eq!(metrics.events("small", "removed", "lru"), 1);
    // Only the one capacity victim emits an access and an insertion-age sample.
    let ages = metrics
        .0
        .lock()
        .iter()
        .filter(|(name, _, _)| name == "hub.store.lru.age.seconds")
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(ages.len(), 2);
    assert!(
        ages.iter()
            .any(|(_, _, labels)| labels.contains(&KeyValue::new("since", "insert")))
    );

    let race_config = FilesystemSpec {
        content_path: make_temp_path("race-content"),
        temp_path: make_temp_path("race-temp"),
        ..Default::default()
    };
    let race = FilesystemStore::<FileEntryImpl>::new(&race_config).await?;
    race.enable_cache_size_metrics(&[KeyValue::new("cache.type", "large")]);
    let (mut tx, rx) = make_buf_channel_pair();
    let older_store = race.clone();
    let older = nativelink_util::spawn!("older_cache_event_upload", async move {
        older_store
            .update(a, rx, UploadSizeInfo::ExactSize(3))
            .await
    });
    tx.send("abc".into()).await?;
    // Wait for the older upload to own a generation before completing the newer one.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut dir =
                tokio::fs::read_dir(format!("{}/{}", race_config.temp_path, DIGEST_FOLDER_V2))
                    .await
                    .unwrap();
            if dir.next_entry().await.unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("older upload did not create its staging file");
    race.update_oneshot(a, "xyz".into()).await?;
    tx.send_eof()?;
    older.await.unwrap()?;
    assert_eq!(race.get_part_unchunked(a, 0, None).await?, "xyz");
    assert_eq!(metrics.events("large", "duplicate", "generation_race"), 1);
    assert_eq!(metrics.events("large", "inserted", "committed"), 1);
    assert_eq!(metrics.events("large", "removed", "replaced"), 0);
    assert_eq!(metrics.events("large", "removed", "lru"), 0);

    // Restart over existing content: startup discovery is not a mutation, and files that
    // predate the process carry their persisted access and insertion ages into eviction.
    let restart_config = FilesystemSpec {
        content_path: make_temp_path("restart-content"),
        temp_path: make_temp_path("restart-temp"),
        eviction_policy: Some(EvictionPolicy {
            max_bytes: 2 * 4096,
            ..Default::default()
        }),
        ..Default::default()
    };
    let first = FilesystemStore::<FileEntryImpl>::new(&restart_config).await?;
    first.update_oneshot(a, "abc".into()).await?;
    drop(first);
    let past = SystemTime::now() - Duration::from_hours(1);
    let mut dir = tokio::fs::read_dir(format!(
        "{}/{}",
        restart_config.content_path, DIGEST_FOLDER_V2
    ))
    .await
    .unwrap();
    while let Some(entry) = dir.next_entry().await.unwrap() {
        // Content files are read-only; the owner may still set their times.
        let file = std::fs::File::open(entry.path()).unwrap();
        file.set_times(FileTimes::new().set_accessed(past).set_modified(past))
            .unwrap();
    }
    let age_samples = || {
        metrics
            .0
            .lock()
            .iter()
            .filter(|(name, _, _)| name == "hub.store.lru.age.seconds")
            .cloned()
            .collect::<Vec<_>>()
    };
    let events_before = metrics.total("hub.store.events", &[]);
    let ages_before = age_samples().len();
    let restarted = FilesystemStore::<FileEntryImpl>::new(&restart_config).await?;
    restarted.enable_cache_size_metrics(&[KeyValue::new("cache.type", "restart")]);
    assert_eq!(metrics.total("hub.store.events", &[]), events_before);
    // The second block meets max_bytes, so the pre-existing file is the LRU victim.
    restarted.update_oneshot(b, "abc".into()).await?;
    assert_eq!(metrics.events("restart", "removed", "lru"), 1);
    let fresh = age_samples().split_off(ages_before);
    assert_eq!(fresh.len(), 2);
    assert!(fresh.iter().all(|(_, age, _)| *age >= 3000));
    Ok(())
}
