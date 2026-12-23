//! Bounded hub workload accounting. Each projection is a separate instrument,
//! never a cross product of action, package, target and invocation source.
//! No digest, invocation UUID, shard, retry number or worker UUID is a label.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use std::time::{Instant, SystemTime};

use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
use opentelemetry::{KeyValue, global, metrics};
use parking_lot::Mutex;

use crate::metrics::EXECUTION_METRICS;

/// Labels admitted during this hub process never get evicted/reused: `OTel`
/// cumulative instruments retain old attribute sets even after an LRU eviction.
/// Overflow stays in "other"; missing/invalid metadata stays in "unknown".
/// At most (256 + 2) * 3 platforms * 2 outcomes = 1548 sets per instrument.
#[derive(Debug)]
pub struct LabelSet {
    limit: usize,
    names: HashSet<String>,
}

impl LabelSet {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            names: HashSet::new(),
        }
    }

    fn normalize(value: &str) -> Result<&str, &'static str> {
        if value.is_empty()
            || value.len() > 256
            || !value.is_ascii()
            || value.bytes().any(|c| c.is_ascii_control())
        {
            return Err("unknown");
        }
        Ok(value)
    }

    /// Admit `value` if there is room. The fallback literals never occupy a
    /// named slot.
    pub fn label(&mut self, value: &str) -> String {
        let value = match Self::normalize(value) {
            Ok(value) if value != "unknown" && value != "other" => value,
            Ok(reserved) => return reserved.into(),
            Err(fallback) => return fallback.into(),
        };
        if self.names.contains(value) {
            return value.into();
        }
        if self.names.len() >= self.limit {
            return "other".into();
        }
        self.names.insert(value.into());
        value.into()
    }

    /// Lookup only: an admitted name, else "other". Never admits, so work that
    /// consumes no slot time cannot use up the names reserved for consumers.
    pub fn lookup(&self, value: &str) -> String {
        match Self::normalize(value) {
            Err(fallback) => fallback.into(),
            Ok(value) if value == "unknown" || value == "other" || self.names.contains(value) => {
                value.into()
            }
            Ok(_) => "other".into(),
        }
    }
}

/// Only routed execution platforms are accepted. Cache lookups have no Action;
/// their platform comes from the correlated invocation tag, never the worker
/// stored in a cached `ActionResult` (which may belong to a different client).
pub fn platform(value: &str) -> &'static str {
    match value {
        "macos" => "macos",
        "linux" => "linux",
        _ => "unknown",
    }
}

/// Eight finite action types, classified from REAPI `action_mnemonic`. Bazel
/// sends `TestRunner` for the whole test action: the test-setup.sh wrapper, the
/// test body and the separate XML-generation spawn are all "test", and this is
/// whole-action time, not separate shell overhead. `rules_apple` signs under
/// `SignBinary`, `ProcessAndSign` and `BundleTreeApp` (which also bundles).
pub fn action_type(mnemonic: &str) -> &'static str {
    let name = mnemonic.to_ascii_lowercase();
    if name.contains("test") {
        "test"
    } else if name.contains("codesign")
        || name.contains("code_sign")
        || matches!(
            name.as_str(),
            "signbinary" | "processandsign" | "bundletreeapp"
        )
    {
        "codesign"
    } else if name.contains("compile") || name.contains("linkstamp") {
        // Before "link": CppLinkstampCompile is a compilation.
        "compile"
    } else if name.contains("link") {
        "link"
    } else if name.contains("rustc") {
        "compile"
    } else if name.contains("archive") || name.contains("package") {
        "archive"
    } else if name.contains("genrule") || name.contains("generate") {
        "generate"
    } else if name.is_empty() {
        "unknown"
    } else {
        "other"
    }
}

/// tools/bazel tags `correlated_invocations_id` as
/// `nl/v1/<platform>/<source>/<UUID>`. `tool_invocation_id` stays Bazel's UUID.
/// Source is `ci:<pipeline>:<step>`, worker-pr, or `developer:<machine>`.
/// Untagged clients are unknown, never silently called developer builds.
pub fn invocation_source(metadata: &RequestMetadata) -> (&'static str, String) {
    let parts: Vec<_> = metadata.correlated_invocations_id.split('/').collect();
    if parts.len() != 5 || parts[0] != "nl" || parts[1] != "v1" {
        return ("unknown", "unknown".into());
    }
    let source = parts[3];
    if source.len() > 160
        || !(source == "worker-pr" || source.starts_with("ci:") || source.starts_with("developer:"))
    {
        return ("unknown", "unknown".into());
    }
    (platform(parts[2]), source.into())
}

#[derive(Debug)]
struct Projection {
    labels: Mutex<LabelSet>,
    actions: metrics::Counter<u64>,
    slot_seconds: metrics::Counter<f64>,
    duration: metrics::Histogram<f64>,
}

impl Projection {
    fn new(name: &str, limit: usize) -> Self {
        let meter = global::meter("nativelink");
        Self {
            labels: Mutex::new(LabelSet::new(limit)),
            actions: meter.u64_counter(format!("workload.{name}.actions"))
                .with_description("Released worker slot reservations (executed), or successful remote cache responses (cache_hit); retries are separate attempts; bounded platform/group/outcome labels")
                .build(),
            slot_seconds: meter.f64_counter(format!("workload.{name}.slot"))
                .with_unit("s")
                .with_description("Monotonic dispatch-to-release wall seconds summed once per worker slot reservation, including failed/retried/lost-worker attempts; charged at release; cache hits consume zero slots")
                .build(),
            duration: meter.f64_histogram(format!("workload.{name}.duration"))
                .with_unit("s")
                .with_description("Dispatch-to-slot-release seconds per attempt, including staging and upload; excludes queue and cache hits; bounded platform/group labels")
                .with_boundaries(vec![0.001, 0.01, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0,
                    30.0, 60.0, 120.0, 180.0, 240.0, 300.0, 600.0, 1800.0, 3600.0])
                .build(),
        }
    }

    fn attrs(&self, os: &'static str, value: &str, admit: bool) -> Vec<KeyValue> {
        let mut labels = self.labels.lock();
        let group = if admit {
            labels.label(value)
        } else {
            labels.lookup(value)
        };
        vec![KeyValue::new("platform", os), KeyValue::new("group", group)]
    }

    fn count_attrs(attrs: &[KeyValue], outcome: &'static str) -> Vec<KeyValue> {
        let mut count_attrs = attrs.to_vec();
        count_attrs.push(KeyValue::new("outcome", outcome));
        count_attrs
    }

    /// Export a reservation's counters at zero when it is admitted, so a new
    /// series usually exists before its first value is charged at release.
    /// Prometheus `increase()` cannot see a series' first sample. Histograms have
    /// no equivalent: recording zero would add a sample.
    fn declare(&self, attrs: &[KeyValue]) {
        self.actions.add(0, &Self::count_attrs(attrs, "executed"));
        self.slot_seconds.add(0.0, attrs);
    }

    fn record(&self, attrs: &[KeyValue], seconds: Option<f64>) {
        let outcome = if seconds.is_some() {
            "executed"
        } else {
            "cache_hit"
        };
        self.actions.add(1, &Self::count_attrs(attrs, outcome));
        if let Some(seconds) = seconds {
            self.slot_seconds.add(seconds, attrs);
            self.duration.record(seconds, attrs);
        }
    }
}

static PROJECTIONS: LazyLock<[Projection; 4]> = LazyLock::new(|| {
    [
        Projection::new("action", 8),
        Projection::new("package", 128),
        Projection::new("target", 256),
        Projection::new("source", 64),
    ]
});

/// `admit` is true only for reservations, which spend slot time. Cache hits
/// spend none, so they only look up names already admitted by executed work
/// (the action projection is a finite set of ten types and always admits).
fn attributes(
    os: &'static str,
    metadata: Option<&RequestMetadata>,
    admit: bool,
) -> [Vec<KeyValue>; 4] {
    let empty = RequestMetadata::default();
    let metadata = metadata.unwrap_or(&empty);
    let target = &metadata.target_id;
    let package = target
        .rsplit_once(':')
        .map_or(target.as_str(), |(package, _)| package);
    let (_, source) = invocation_source(metadata);
    let values = [
        action_type(&metadata.action_mnemonic),
        package,
        target,
        &source,
    ];
    std::array::from_fn(|i| PROJECTIONS[i].attrs(os, values[i], admit || i == 0))
}

/// Owned by one scheduler worker-ledger entry. A successful dispatch creates
/// exactly one guard. Removal, retry, eviction and disconnect all drop it once;
/// a failed send creates none. A hub crash loses in-flight samples, as do the
/// existing process-local counters. Memory is proportional to occupied slots.
#[derive(Debug)]
pub struct SlotReservation {
    started: Instant,
    attrs: [Vec<KeyValue>; 4],
}

impl SlotReservation {
    pub fn new(properties: &HashMap<String, String>, metadata: Option<&RequestMetadata>) -> Self {
        let attrs = attributes(
            platform(properties.get("OSFamily").map_or("", String::as_str)),
            metadata,
            true,
        );
        for (projection, attrs) in PROJECTIONS.iter().zip(&attrs) {
            projection.declare(attrs);
        }
        Self {
            started: Instant::now(),
            attrs,
        }
    }
}

impl Drop for SlotReservation {
    fn drop(&mut self) {
        let seconds = self.started.elapsed().as_secs_f64();
        for (projection, attrs) in PROJECTIONS.iter().zip(&self.attrs) {
            projection.record(attrs, Some(seconds));
        }
    }
}

/// Count a successful cache response, never its old execution timestamps.
/// Cache requests are requests, not unique actions; repeated lookups count
/// separately. No cache response contributes duration or slot seconds.
pub fn cache_hit(metadata: Option<&RequestMetadata>) {
    let os = metadata.map_or("unknown", |md| invocation_source(md).0);
    for (projection, attrs) in PROJECTIONS.iter().zip(attributes(os, metadata, false)) {
        projection.record(&attrs, None);
    }
}

/// Record the output size of an action-cache hit, labeled with the `platform`
/// and action-type `group` of `workload.action.actions`.
pub fn cache_hit_output_size(metadata: Option<&RequestMetadata>, bytes: u64) {
    let os = metadata.map_or("unknown", |md| invocation_source(md).0);
    let mnemonic = metadata.map_or("", |md| md.action_mnemonic.as_str());
    // The action types are a finite set, so this projection always admits.
    let attrs = PROJECTIONS[0].attrs(os, action_type(mnemonic), true);
    EXECUTION_METRICS
        .action_cache_hit_output_size
        .record(bytes, &attrs);
}

static QUEUE_WAIT: LazyLock<metrics::Histogram<f64>> = LazyLock::new(|| {
    global::meter("nativelink").f64_histogram("workload.queue.wait")
        .with_description("Seconds from entering Queued to committed Executing per dispatch attempt, including requeues; excludes cache hits; three platform label values")
        .with_unit("s")
        .with_boundaries(vec![0.001, 0.01, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0,
            60.0, 120.0, 180.0, 240.0, 300.0, 600.0, 1800.0, 3600.0])
        .build()
});

pub fn queue_wait<S: std::hash::BuildHasher>(
    properties: &HashMap<String, String, S>,
    since: SystemTime,
    now: SystemTime,
) {
    if since > SystemTime::UNIX_EPOCH
        && let Ok(duration) = now.duration_since(since)
    {
        QUEUE_WAIT.record(
            duration.as_secs_f64(),
            &[KeyValue::new(
                "platform",
                platform(properties.get("OSFamily").map_or("", String::as_str)),
            )],
        );
    }
}

static QUEUE_DEPTH: LazyLock<metrics::Gauge<u64>> = LazyLock::new(|| {
    global::meter("nativelink").u64_gauge("workload.queue.depth")
        .with_description("Queued actions observed during the last scheduler matching pass, by routed platform; zero emitted for empty pools; snapshot can include actions dispatched during the pass")
        .build()
});
static QUEUE_OLDEST: LazyLock<metrics::Gauge<f64>> = LazyLock::new(|| {
    global::meter("nativelink").f64_gauge("workload.queue.oldest_age")
        .with_description("Age since initial submission of the oldest queued action observed during the last matching pass, including requeues; zero for an empty pool; three platform values")
        .with_unit("s").build()
});

/// One pass-local observation, with no extra store reads or background task.
#[derive(Debug, Default)]
pub struct QueueSnapshot {
    pools: HashMap<&'static str, (u64, f64)>,
}

impl QueueSnapshot {
    pub fn observe(
        &mut self,
        properties: &HashMap<String, String>,
        since: SystemTime,
        now: SystemTime,
    ) {
        let os = platform(properties.get("OSFamily").map_or("", String::as_str));
        let (count, oldest) = self.pools.entry(os).or_default();
        *count += 1;
        *oldest = oldest.max(now.duration_since(since).unwrap_or_default().as_secs_f64());
    }

    pub fn record(&self) {
        for os in ["macos", "linux", "unknown"] {
            let (count, oldest) = self.pools.get(os).copied().unwrap_or_default();
            let attrs = [KeyValue::new("platform", os)];
            QUEUE_DEPTH.record(count, &attrs);
            QUEUE_OLDEST.record(oldest, &attrs);
        }
    }
}
