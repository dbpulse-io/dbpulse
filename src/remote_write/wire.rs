//! Build bounded Prometheus Remote Write snapshots from the in-process registry.

use super::config::MAX_REQUEST_BYTES;
use anyhow::{Result, ensure};
use prometheus::proto::{Metric, MetricType};
use prost::Message;
use std::collections::BTreeMap;

pub(super) type Labels = Vec<(String, String)>;
const STALE: f64 = f64::from_bits(0x7ff0_0000_0000_0002);
const MAX_SNAPSHOT_SERIES: usize = 8192;
const MAX_SNAPSHOT_WIRE_BYTES: usize = 4 * MAX_REQUEST_BYTES;

#[derive(Clone, PartialEq, Message)]
pub(super) struct WriteRequest {
    #[prost(message, repeated, tag = "1")]
    pub series: Vec<Series>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct Series {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<Label>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<Sample>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct Label {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, Copy, PartialEq, Message)]
pub(super) struct Sample {
    #[prost(double, tag = "1")]
    pub value: f64,
    #[prost(int64, tag = "2")]
    pub timestamp: i64,
}

pub(super) struct Batch {
    pub body: Vec<u8>,
    pub count: u64,
}

fn insert(
    values: &mut BTreeMap<Labels, Sample>,
    labels: &Labels,
    name: String,
    extra: Option<(&str, String)>,
    sample: Sample,
) {
    let mut labels = labels.clone();
    labels.push(("__name__".into(), name));
    if let Some((key, value)) = extra {
        labels.push((key.into(), value));
    }
    labels.sort_unstable();
    values.insert(labels, sample);
}

#[allow(clippy::cast_precision_loss)]
fn collect_metric(
    output: &mut BTreeMap<Labels, Sample>,
    name: &str,
    kind: MetricType,
    metric: &Metric,
    identity: &Labels,
    capture_time: i64,
) {
    let mut labels = identity.clone();
    for label in metric.get_label() {
        if !label.value().is_empty() && !identity.iter().any(|(key, _)| key == label.name()) {
            labels.push((label.name().into(), label.value().into()));
        }
    }
    let timestamp = if metric.has_timestamp_ms() {
        metric.timestamp_ms()
    } else {
        capture_time
    };
    let sample = |value| Sample { value, timestamp };
    match kind {
        MetricType::COUNTER => insert(
            output,
            &labels,
            name.into(),
            None,
            sample(metric.counter.value()),
        ),
        MetricType::GAUGE => insert(
            output,
            &labels,
            name.into(),
            None,
            sample(metric.gauge.value()),
        ),
        MetricType::UNTYPED => insert(
            output,
            &labels,
            name.into(),
            None,
            sample(metric.untyped.value()),
        ),
        MetricType::HISTOGRAM => {
            let histogram = &metric.histogram;
            for bucket in &histogram.bucket {
                if bucket.upper_bound() != f64::INFINITY {
                    insert(
                        output,
                        &labels,
                        format!("{name}_bucket"),
                        Some(("le", bucket.upper_bound().to_string())),
                        sample(bucket.cumulative_count() as f64),
                    );
                }
            }
            insert(
                output,
                &labels,
                format!("{name}_bucket"),
                Some(("le", "+Inf".into())),
                sample(histogram.sample_count() as f64),
            );
            insert(
                output,
                &labels,
                format!("{name}_count"),
                None,
                sample(histogram.sample_count() as f64),
            );
            insert(
                output,
                &labels,
                format!("{name}_sum"),
                None,
                sample(histogram.sample_sum()),
            );
        }
        MetricType::SUMMARY => {
            let summary = &metric.summary;
            for quantile in &summary.quantile {
                insert(
                    output,
                    &labels,
                    name.into(),
                    Some(("quantile", quantile.quantile().to_string())),
                    sample(quantile.value()),
                );
            }
            insert(
                output,
                &labels,
                format!("{name}_count"),
                None,
                sample(summary.sample_count() as f64),
            );
            insert(
                output,
                &labels,
                format!("{name}_sum"),
                None,
                sample(summary.sample_sum()),
            );
        }
    }
}

pub(super) fn capture(
    identity: &Labels,
    previous: &[Labels],
    timestamp: i64,
) -> Result<(BTreeMap<Labels, Sample>, Vec<Labels>)> {
    let mut values = BTreeMap::new();
    for family in crate::metrics::REGISTRY.gather() {
        for metric in family.get_metric() {
            collect_metric(
                &mut values,
                family.name(),
                family.type_(),
                metric,
                identity,
                timestamp,
            );
            ensure!(
                values.len() <= MAX_SNAPSHOT_SERIES,
                "too many series in a remote write snapshot"
            );
        }
    }
    let live = values.keys().cloned().collect();
    for labels in previous {
        if !values.contains_key(labels) {
            values.insert(
                labels.clone(),
                Sample {
                    value: STALE,
                    timestamp,
                },
            );
        }
    }
    Ok((values, live))
}

pub(super) fn encode(values: BTreeMap<Labels, Sample>, max_samples: usize) -> Result<Vec<Batch>> {
    let mut batches = Vec::new();
    let mut request = WriteRequest { series: Vec::new() };
    let mut encoder = snap::raw::Encoder::new();
    let mut scratch = Vec::new();
    let mut size = 0;
    let mut total = 0;
    for (labels, sample) in values {
        let series = Series {
            labels: labels
                .into_iter()
                .map(|(name, value)| Label { name, value })
                .collect(),
            samples: vec![sample],
        };
        let bytes = series.encoded_len() + 6;
        total += bytes;
        ensure!(
            total <= MAX_SNAPSHOT_WIRE_BYTES,
            "remote write snapshot exceeds its encode limit"
        );
        ensure!(
            bytes <= MAX_REQUEST_BYTES,
            "remote write series exceeds the request byte limit"
        );
        if request.series.len() == max_samples || size + bytes > MAX_REQUEST_BYTES {
            batches.push(compress(&mut request, &mut encoder, &mut scratch)?);
            size = 0;
        }
        request.series.push(series);
        size += bytes;
    }
    if !request.series.is_empty() {
        batches.push(compress(&mut request, &mut encoder, &mut scratch)?);
    }
    Ok(batches)
}

fn compress(
    request: &mut WriteRequest,
    encoder: &mut snap::raw::Encoder,
    scratch: &mut Vec<u8>,
) -> Result<Batch> {
    scratch.clear();
    request.encode(scratch)?;
    let batch = Batch {
        body: encoder.compress_vec(scratch)?,
        count: u64::try_from(request.series.len())?,
    };
    request.series.clear();
    Ok(batch)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn wire_round_trip_keeps_float_bits_timestamp_and_sorted_labels() {
        let labels = vec![
            ("__name__".into(), "dbpulse_pulse".into()),
            ("instance".into(), "probe".into()),
        ];
        let values = BTreeMap::from([(
            labels,
            Sample {
                value: STALE,
                timestamp: 1_704_000_000_123,
            },
        )]);
        let batches = encode(values, 1000).unwrap();
        let raw = snap::raw::Decoder::new()
            .decompress_vec(&batches.first().unwrap().body)
            .unwrap();
        let write = WriteRequest::decode(raw.as_slice()).unwrap();
        let series = write.series.first().unwrap();
        assert_eq!(series.labels.first().unwrap().name, "__name__");
        let sample = series.samples.first().unwrap();
        assert_eq!(sample.timestamp, 1_704_000_000_123);
        assert_eq!(sample.value.to_bits(), STALE.to_bits());
    }
}
