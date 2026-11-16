use std::collections::{HashMap, HashSet};
use std::time::{Duration, SystemTime};

use metrics_recorder::{Recorder, Sample};
use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
use nativelink_util::workload_metrics::{
    LabelSet, QueueSnapshot, SlotReservation, action_type, cache_hit, invocation_source, queue_wait,
};
use opentelemetry::global;

mod metrics_recorder;

fn attr(sample: &Sample, key: &str) -> String {
    sample
        .attrs
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .unwrap()
        .value
        .to_string()
}

#[test]
fn label_overflow_does_not_replace_old_cumulative_series() {
    let mut labels = LabelSet::new(2);
    assert_eq!(labels.label("//a:test"), "//a:test");
    assert_eq!(labels.label("//b:test"), "//b:test");
    for i in 0..10_000 {
        assert_eq!(labels.label(&format!("//new:{i}")), "other");
    }
    assert_eq!(labels.label("//a:test"), "//a:test");
    assert_eq!(labels.label(""), "unknown");
    assert_eq!(labels.label(&"x".repeat(257)), "unknown");
}

#[test]
fn type_and_source_do_not_leak_client_ids() {
    assert_eq!(action_type("Rustc"), "compile");
    assert_eq!(action_type("CppLink"), "link");
    assert_eq!(action_type("TestRunner"), "test");
    for mnemonic in [
        "SignBinary",
        "ProcessAndSign",
        "BundleTreeApp",
        "GenerateCodesigningDossier",
    ] {
        assert_eq!(action_type(mnemonic), "codesign", "{mnemonic}");
    }
    assert_eq!(action_type("CppLinkstampCompile"), "compile");
    assert_eq!(action_type("unrecognised-123"), "other");
    let mut md = RequestMetadata {
        tool_invocation_id: "private-invocation".into(),
        correlated_invocations_id: "nl/v1/linux/ci:mono:checks/unique-id".into(),
        ..Default::default()
    };
    assert_eq!(invocation_source(&md), ("linux", "ci:mono:checks".into()));
    md.correlated_invocations_id = "arbitrary-uuid".into();
    assert_eq!(invocation_source(&md), ("unknown", "unknown".into()));
}

#[test]
fn reservations_cache_queue_and_high_cardinality_traffic() {
    let recorder = Recorder::default();
    global::set_meter_provider(recorder.clone());
    let mac = HashMap::from([("OSFamily".into(), "macos".into())]);
    let linux = HashMap::from([("OSFamily".into(), "linux".into())]);
    let mut md = RequestMetadata {
        action_mnemonic: "TestRunner".into(),
        target_id: "//tools/example:test".into(),
        tool_invocation_id: "private-id".into(),
        correlated_invocations_id: "nl/v1/macos/worker-pr/unique-id".into(),
        ..Default::default()
    };
    let reservation = SlotReservation::new(&mac, Some(&md));
    // Admission exports the executed counters at zero, and nothing else.
    {
        let mut samples = recorder.0.lock().unwrap();
        for projection in ["action", "package", "target", "source"] {
            for instrument in ["actions", "slot"] {
                let name = format!("workload.{projection}.{instrument}");
                let zeros: Vec<_> = samples.iter().filter(|s| s.name == name).collect();
                assert_eq!(zeros.len(), 1, "{name}");
                assert_eq!(zeros[0].value.to_bits(), 0.0f64.to_bits(), "{name}");
            }
        }
        assert_eq!(samples.len(), 8, "no duration sample before release");
        assert!(
            samples
                .iter()
                .filter(|s| s.name.ends_with(".actions"))
                .all(|s| attr(s, "outcome") == "executed")
        );
        samples.clear();
    }
    drop(reservation);
    cache_hit(Some(&md));
    let samples = recorder.0.lock().unwrap().clone();
    let counts: Vec<_> = samples
        .iter()
        .filter(|s| s.name == "workload.action.actions")
        .collect();
    assert_eq!(
        counts.iter().map(|s| s.value).sum::<f64>().to_bits(),
        2.0f64.to_bits()
    );
    assert_eq!(attr(counts[0], "outcome"), "executed");
    assert_eq!(attr(counts[1], "outcome"), "cache_hit");
    assert_eq!(
        samples
            .iter()
            .filter(|s| s.name == "workload.action.duration")
            .count(),
        1
    );
    let slot = samples
        .iter()
        .find(|s| s.name == "workload.action.slot")
        .unwrap();
    let duration = samples
        .iter()
        .find(|s| s.name == "workload.action.duration")
        .unwrap();
    assert_eq!(slot.value.to_bits(), duration.value.to_bits());
    assert!(slot.value >= 0.0);

    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
    let mut queue = QueueSnapshot::default();
    queue.observe(&mac, now - Duration::from_secs(20), now);
    queue.observe(&mac, now - Duration::from_secs(5), now);
    queue.observe(&linux, now - Duration::from_secs(3), now);
    queue.record();
    queue_wait(&mac, now - Duration::from_secs(7), now);
    queue_wait(&mac, now + Duration::from_secs(1), now); // invalid clock sample
    QueueSnapshot::default().record();
    let samples = recorder.0.lock().unwrap().clone();
    let mac_depth: Vec<_> = samples
        .iter()
        .filter(|s| s.name == "workload.queue.depth" && attr(s, "platform") == "macos")
        .map(|s| s.value)
        .collect();
    assert_eq!(mac_depth, vec![2.0, 0.0]);
    let oldest: Vec<_> = samples
        .iter()
        .filter(|s| s.name == "workload.queue.oldest_age" && attr(s, "platform") == "macos")
        .map(|s| s.value)
        .collect();
    assert_eq!(oldest, vec![20.0, 0.0]);
    let waits: Vec<_> = samples
        .iter()
        .filter(|s| s.name == "workload.queue.wait")
        .map(|s| s.value)
        .collect();
    assert_eq!(waits, vec![7.0]);

    // More than the SDK's 2,000-set limit: every sample must still be counted,
    // with excess identities combined into other rather than OTel overflow.
    recorder.0.lock().unwrap().clear();
    for i in 0..5_000 {
        md.target_id = format!("//package_{i}:target_{i}");
        md.tool_invocation_id = format!("invocation-{i}");
        md.correlated_invocations_id = format!("nl/v1/linux/ci:pipeline:step_{i}/id-{i}");
        drop(SlotReservation::new(&linux, Some(&md)));
        cache_hit(Some(&md));
    }
    let samples = recorder.0.lock().unwrap();
    for projection in ["action", "package", "target", "source"] {
        let name = format!("workload.{projection}.actions");
        let points: Vec<_> = samples.iter().filter(|s| s.name == name).collect();
        assert_eq!(
            points.iter().map(|s| s.value).sum::<f64>().to_bits(),
            10_000.0f64.to_bits()
        );
        let sets: HashSet<_> = points.iter().map(|s| format!("{:?}", s.attrs)).collect();
        assert!(sets.len() < 2_000, "{name}: {}", sets.len());
        assert!(points.iter().all(|s| {
            s.attrs
                .iter()
                .all(|kv| !kv.value.to_string().contains("invocation-"))
        }));
    }
}
