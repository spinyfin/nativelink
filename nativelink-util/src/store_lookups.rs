// Copyright 2026 Trace Machina, Inc. All rights reserved.
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License.
// See LICENSE file for details.

//! Per-store lookup outcomes and bytes served, counted by the store that
//! answers the lookup.

use std::sync::LazyLock;

use opentelemetry::metrics::Counter;
use opentelemetry::{KeyValue, global};

/// Why a store was consulted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup {
    /// An existence check (`has`): no content is returned.
    Exists,
    /// A read of the entry's content (`get_part`).
    Read,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LookupResult {
    Hit,
    Miss,
    Error,
}

const LOOKUPS: [(Lookup, &str); 2] = [(Lookup::Exists, "exists"), (Lookup::Read, "read")];
const RESULTS: [(LookupResult, &str); 3] = [
    (LookupResult::Hit, "hit"),
    (LookupResult::Miss, "miss"),
    (LookupResult::Error, "error"),
];

struct Instruments {
    lookups: Counter<u64>,
    served: Counter<u64>,
}

static INSTRUMENTS: LazyLock<Instruments> = LazyLock::new(|| {
    let meter = global::meter("nativelink");
    Instruments {
        lookups: meter
            .u64_counter("hub.store.lookups")
            .with_description(
                "Keys looked up in a store, by lookup (exists or read) and result (hit, miss or error)",
            )
            .build(),
        served: meter
            .u64_counter("hub.store.served.bytes")
            .with_description("Stored bytes returned by reads that hit; existence checks add nothing")
            .build(),
    }
});

/// The lookup counters of one store. Label values are fixed at construction.
#[derive(Clone, Debug)]
pub struct StoreLookups {
    store: [KeyValue; 1],
    lookups: [[[KeyValue; 3]; 3]; 2],
}

impl StoreLookups {
    /// Seeds every series at zero, so the first hit or miss is a visible increase.
    pub fn new(cache_type: &KeyValue) -> Self {
        let lookups = LOOKUPS.map(|(_, lookup)| {
            RESULTS.map(|(_, result)| {
                [
                    cache_type.clone(),
                    KeyValue::new("lookup", lookup),
                    KeyValue::new("result", result),
                ]
            })
        });
        for attrs in lookups.iter().flatten() {
            INSTRUMENTS.lookups.add(0, attrs);
        }
        let store = [cache_type.clone()];
        INSTRUMENTS.served.add(0, &store);
        Self { store, lookups }
    }

    /// Counts `keys` lookups that ended the same way.
    pub fn record(&self, lookup: Lookup, result: LookupResult, keys: u64) {
        if keys > 0 {
            INSTRUMENTS
                .lookups
                .add(keys, &self.lookups[lookup as usize][result as usize]);
        }
    }

    /// Counts the outcome of a batch existence check, one lookup per key.
    pub fn record_exists(&self, results: Result<&[Option<u64>], ()>, keys: usize) {
        let Ok(results) = results else {
            self.record(Lookup::Exists, LookupResult::Error, keys as u64);
            return;
        };
        let hits = results.iter().filter(|result| result.is_some()).count();
        self.record(Lookup::Exists, LookupResult::Hit, hits as u64);
        self.record(
            Lookup::Exists,
            LookupResult::Miss,
            (results.len() - hits) as u64,
        );
    }

    /// Counts one read; `bytes` is what it returned and is only counted on a hit.
    pub fn record_read(&self, result: LookupResult, bytes: u64) {
        self.record(Lookup::Read, result, 1);
        if result == LookupResult::Hit {
            INSTRUMENTS.served.add(bytes, &self.store);
        }
    }
}
