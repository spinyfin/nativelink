//! Recording meter for behavioural tests; no global SDK timers or network.
use std::sync::{Arc, Mutex};

use opentelemetry::metrics::{
    Counter, Gauge, Histogram, HistogramBuilder, InstrumentBuilder, InstrumentProvider, Meter,
    MeterProvider, SyncInstrument,
};
use opentelemetry::{InstrumentationScope, KeyValue};

#[derive(Clone, Debug)]
pub(crate) struct Sample {
    pub(crate) name: String,
    pub(crate) value: f64,
    pub(crate) attrs: Vec<KeyValue>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Recorder(pub(crate) Arc<Mutex<Vec<Sample>>>);

impl MeterProvider for Recorder {
    fn meter_with_scope(&self, _scope: InstrumentationScope) -> Meter {
        Meter::new(Arc::new(self.clone()))
    }
}

struct RecordingInstrument {
    recorder: Recorder,
    name: String,
}

impl SyncInstrument<f64> for RecordingInstrument {
    fn measure(&self, value: f64, attrs: &[KeyValue]) {
        self.recorder.0.lock().unwrap().push(Sample {
            name: self.name.clone(),
            value,
            attrs: attrs.to_vec(),
        });
    }
}

impl SyncInstrument<u64> for RecordingInstrument {
    fn measure(&self, value: u64, attrs: &[KeyValue]) {
        // Test counters/gauges are small; avoid precision-loss casts in tests too.
        SyncInstrument::<f64>::measure(self, f64::from(u32::try_from(value).unwrap()), attrs);
    }
}

impl Recorder {
    fn instrument(&self, name: &str) -> Arc<RecordingInstrument> {
        Arc::new(RecordingInstrument {
            recorder: self.clone(),
            name: name.into(),
        })
    }
}

impl InstrumentProvider for Recorder {
    fn u64_counter(&self, b: InstrumentBuilder<'_, Counter<u64>>) -> Counter<u64> {
        Counter::new(self.instrument(&b.name))
    }
    fn f64_counter(&self, b: InstrumentBuilder<'_, Counter<f64>>) -> Counter<f64> {
        Counter::new(self.instrument(&b.name))
    }
    fn u64_gauge(&self, b: InstrumentBuilder<'_, Gauge<u64>>) -> Gauge<u64> {
        Gauge::new(self.instrument(&b.name))
    }
    fn f64_gauge(&self, b: InstrumentBuilder<'_, Gauge<f64>>) -> Gauge<f64> {
        Gauge::new(self.instrument(&b.name))
    }
    fn u64_histogram(&self, b: HistogramBuilder<'_, Histogram<u64>>) -> Histogram<u64> {
        Histogram::new(self.instrument(&b.name))
    }
    fn f64_histogram(&self, b: HistogramBuilder<'_, Histogram<f64>>) -> Histogram<f64> {
        Histogram::new(self.instrument(&b.name))
    }
}
