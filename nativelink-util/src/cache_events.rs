// Copyright 2026 Trace Machina, Inc. All rights reserved.
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License.
// See LICENSE file for details.

//! Mutation observations from the owning map, never inferred from file renames.

use std::sync::LazyLock;

use opentelemetry::metrics::{Counter, Gauge, Histogram};
use opentelemetry::{KeyValue, global};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    Lru,
    Expired,
    Explicit,
    Replaced,
}

impl Removal {
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Lru => "lru",
            Self::Expired => "expired",
            Self::Explicit => "explicit",
            Self::Replaced => "replaced",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct StoreEvent {
    pub event: &'static str,
    pub reason: &'static str,
    pub stored: u64,
    pub allocated: u64,
    pub age: Option<(u64, Option<u64>)>,
}

struct Instruments {
    events: Counter<u64>,
    bytes: Counter<u64>,
    age: Histogram<u64>,
    unknown_insert_age: Counter<u64>,
    cap: Gauge<u64>,
}

static INSTRUMENTS: LazyLock<Instruments> = LazyLock::new(|| {
    let meter = global::meter("nativelink");
    Instruments {
        events: meter.u64_counter("hub.store.events")
            .with_description("Committed inserts, resident removals by reason, and discarded duplicate uploads; excludes startup inventory")
            .build(),
        bytes: meter.u64_counter("hub.store.event.bytes")
            .with_description("Event bytes: stored file length or allocated block-rounded size; duplicates never reduce resident occupancy")
            .build(),
        age: meter.u64_histogram("hub.store.lru.age.seconds")
            .with_description("Age at capacity/LRU removal since last access (including has), or file insertion; startup access is seeded from filesystem atime")
            .with_boundaries(vec![0.0, 1.0, 10.0, 60.0, 300.0, 900.0, 3600.0, 10800.0, 21600.0, 43200.0, 86400.0, 172_800.0, 604_800.0])
            .build(),
        unknown_insert_age: meter.u64_counter("hub.store.lru.unknown.insert.age")
            .with_description("Capacity removals without a known insertion time; excluded from insertion-age observations")
            .build(),
        cap: meter.u64_gauge("hub.store.cap.bytes")
            .with_description("Running map capacity in block-rounded bytes; zero means unlimited")
            .build(),
    }
});

/// Seed counters at zero so Prometheus can observe the first rare removal.
/// Age histograms deliberately have no observations until a capacity eviction.
pub fn initialize(cap: u64, attrs: &[KeyValue]) {
    INSTRUMENTS.cap.record(cap, attrs);
    for (event, reason) in [
        ("inserted", "committed"),
        ("removed", Removal::Lru.reason()),
        ("removed", Removal::Expired.reason()),
        ("removed", Removal::Explicit.reason()),
        ("removed", Removal::Replaced.reason()),
        ("duplicate", "byte_identical"),
        ("duplicate", "generation_race"),
    ] {
        let mut labels = attrs.to_vec();
        labels.push(KeyValue::new("event", event));
        labels.push(KeyValue::new("reason", reason));
        INSTRUMENTS.events.add(0, &labels);
        for representation in ["stored", "allocated"] {
            let mut labels = labels.clone();
            labels.push(KeyValue::new("representation", representation));
            INSTRUMENTS.bytes.add(0, &labels);
        }
    }
}

/// Called after releasing the eviction-map lock, like existing cache-size metrics.
pub fn publish(events: impl IntoIterator<Item = StoreEvent>, attrs: &[KeyValue]) {
    for event in events {
        let mut labels = attrs.to_vec();
        labels.push(KeyValue::new("event", event.event));
        labels.push(KeyValue::new("reason", event.reason));
        INSTRUMENTS.events.add(1, &labels);
        labels.push(KeyValue::new("representation", "stored"));
        INSTRUMENTS.bytes.add(event.stored, &labels);
        *labels.last_mut().unwrap() = KeyValue::new("representation", "allocated");
        INSTRUMENTS.bytes.add(event.allocated, &labels);
        if let Some((access, insert)) = event.age {
            let mut labels = attrs.to_vec();
            labels.push(KeyValue::new("since", "access"));
            INSTRUMENTS.age.record(access, &labels);
            if let Some(insert) = insert {
                *labels.last_mut().unwrap() = KeyValue::new("since", "insert");
                INSTRUMENTS.age.record(insert, &labels);
            } else {
                INSTRUMENTS.unknown_insert_age.add(1, attrs);
            }
        }
    }
}
