use std::collections::HashMap;

use metrics_recorder::{Recorder, Sample};
use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
use nativelink_util::workload_metrics::{LabelSet, SlotReservation, cache_hit};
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

fn metadata(target: &str, source: &str) -> RequestMetadata {
    RequestMetadata {
        action_mnemonic: "TestRunner".into(),
        target_id: target.into(),
        correlated_invocations_id: format!("nl/v1/linux/{source}/unique-id"),
        ..Default::default()
    }
}

#[test]
fn lookup_never_admits_and_fallback_literals_use_no_slot() {
    let mut labels = LabelSet::new(2);
    assert_eq!(labels.lookup("//a:test"), "other");
    assert_eq!(labels.label("//a:test"), "//a:test");
    assert_eq!(labels.lookup("//a:test"), "//a:test");
    assert_eq!(labels.lookup("//b:test"), "other");
    assert_eq!(labels.lookup(""), "unknown");
    // Fallback literals pass through without consuming either slot.
    assert_eq!(labels.label("unknown"), "unknown");
    assert_eq!(labels.label("other"), "other");
    assert_eq!(labels.label("//b:test"), "//b:test");
    assert_eq!(labels.label("//c:test"), "other");
}

#[test]
fn cache_only_identities_do_not_crowd_out_a_dominant_executed_consumer() {
    let recorder = Recorder::default();
    global::set_meter_provider(recorder.clone());
    let linux = HashMap::from([("OSFamily".into(), "linux".into())]);

    // More identities than any projection admits, none of which ran anything.
    for i in 0..500 {
        cache_hit(Some(&metadata(
            &format!("//cached_{i}:target_{i}"),
            &format!("ci:cached:step_{i}"),
        )));
    }
    let hot = metadata("//hot:test", "ci:hot:step");
    drop(SlotReservation::new(&linux, Some(&hot)));
    cache_hit(Some(&hot));

    let samples = recorder.0.lock().unwrap();
    for (projection, expected) in [
        ("package", "//hot"),
        ("target", "//hot:test"),
        ("source", "ci:hot:step"),
    ] {
        let slots: Vec<_> = samples
            .iter()
            .filter(|s| s.name == format!("workload.{projection}.slot"))
            .collect();
        // Zero at admission, then the elapsed time at release.
        assert_eq!(slots.len(), 2, "{projection}");
        assert!(
            slots.iter().all(|s| attr(s, "group") == expected),
            "{projection}"
        );

        let counts: Vec<_> = samples
            .iter()
            .filter(|s| s.name == format!("workload.{projection}.actions"))
            .collect();
        assert_eq!(
            counts.iter().map(|s| s.value).sum::<f64>().to_bits(),
            502.0f64.to_bits(),
            "{projection}: every request is counted"
        );
        // Cache-only identities are folded into other, never named.
        assert!(counts.iter().all(|s| {
            let group = attr(s, "group");
            group == expected || group == "other"
        }));
        // The executed consumer's later cache hit now carries its name.
        assert!(
            counts
                .iter()
                .any(|s| { attr(s, "group") == expected && attr(s, "outcome") == "cache_hit" })
        );
    }
}
