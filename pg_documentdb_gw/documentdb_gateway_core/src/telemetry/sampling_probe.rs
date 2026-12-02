/*-------------------------------------------------------------------------
 * Copyright (c) Microsoft Corporation.  All rights reserved.
 *
 * SPDX-License-Identifier: MIT
 *
 * documentdb_gateway_core/src/telemetry/sampling_probe.rs
 *
 *-------------------------------------------------------------------------
 */

//! Sampled per-request segment-timing histograms with a periodic summary line.
//!
//! Purpose: answer "where did the 2 ms go" at 100k ops/s without per-request
//! logging. The pipeline already records per-request interval breakdowns into
//! [`crate::requests::request_tracker::RequestTracker`] (`ReadRequest`,
//! `FormatRequest`, `OpenBackendConnection`, `ProcessRequest`, transaction
//! intervals, `WriteResponse`); this provider samples one in N completed
//! requests, aggregates the breakdown into lock-free log-scale histograms, and
//! prints a single summary line every 30 seconds (`tracing::warn!`, visible
//! under the default `info` filter). Idle windows print nothing.
//!
//! Overhead per *sampled* request is a handful of relaxed atomic adds; per
//! *unsampled* request it is one counter increment. The provider is installed
//! only when the operator opts in (gw_host:
//! `documentdb_gateway.request_probe_sample_every` >= 1).

use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use either::Either;
use tokio::time::{interval, MissedTickBehavior};
use tracing::warn;

use crate::{
    context::ConnectionContext,
    error::DocumentDBError,
    protocol::header::Header,
    requests::{
        request_tracker::RequestTracker, RequestIntervalKind, RequestObservation,
    },
    responses::Response,
    telemetry::TelemetryProvider,
};

/// Upper bounds (µs) of the histogram buckets; the 12th bucket is open-ended.
const BUCKET_BOUNDS_US: [u64; 11] =
    [25, 50, 100, 200, 400, 800, 1600, 3200, 6400, 12800, 25600];

/// Value reported for samples that exceed the last bounded bucket.
const ABOVE_LAST_BUCKET_US: u64 = 25600;

/// Lock-free log-scale histogram over microseconds.
#[derive(Debug)]
struct SegmentHistogram {
    buckets: [AtomicU64; 12],
    count: AtomicU64,
    sum_us: AtomicU64,
}

impl SegmentHistogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
        }
    }

    fn record_us(&self, us: u64) {
        let index = BUCKET_BOUNDS_US
            .iter()
            .position(|&bound| us <= bound)
            .unwrap_or(11);
        self.buckets[index].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
    }

    fn snapshot(&self) -> SegmentSummary {
        let mut buckets = [0_u64; 12];
        for (slot, bucket) in buckets.iter_mut().zip(&self.buckets) {
            *slot = bucket.load(Ordering::Relaxed);
        }
        SegmentSummary {
            buckets,
            count: self.count.load(Ordering::Relaxed),
            sum_us: self.sum_us.load(Ordering::Relaxed),
        }
    }

    fn reset(&self) {
        for bucket in &self.buckets {
            bucket.store(0, Ordering::Relaxed);
        }
        self.count.store(0, Ordering::Relaxed);
        self.sum_us.store(0, Ordering::Relaxed);
    }
}

/// Consistent snapshot of one histogram for reporting.
struct SegmentSummary {
    buckets: [u64; 12],
    count: u64,
    sum_us: u64,
}

impl SegmentSummary {
    /// Approximate p50/p90/p99 in µs, reported as the upper bound of the
    /// bucket that crosses the percentile. Zero count yields `(0, 0, 0)`.
    fn percentiles(&self) -> (u64, u64, u64) {
        if self.count == 0 {
            return (0, 0, 0);
        }
        let (mut p50, mut p90, mut p99) = (0_u64, 0_u64, 0_u64);
        let mut cumulative = 0_u64;
        for (index, &bucket_count) in self.buckets.iter().enumerate() {
            cumulative += bucket_count;
            let bound = BUCKET_BOUNDS_US
                .get(index)
                .copied()
                .unwrap_or(ABOVE_LAST_BUCKET_US);
            if p50 == 0 && cumulative * 2 >= self.count {
                p50 = bound;
            }
            if p90 == 0 && cumulative * 10 >= self.count * 9 {
                p90 = bound;
            }
            if p99 == 0 && cumulative * 100 >= self.count * 99 {
                p99 = bound;
            }
        }
        // Samples above the last bounded bucket only reach here when the tail
        // bucket itself crosses the percentile.
        let p50 = if p50 == 0 { ABOVE_LAST_BUCKET_US } else { p50 };
        let p90 = if p90 == 0 { ABOVE_LAST_BUCKET_US } else { p90 };
        let p99 = if p99 == 0 { ABOVE_LAST_BUCKET_US } else { p99 };
        (p50, p90, p99)
    }

    /// `p50/p90/p99us` rendering; `n=` prefix carries the sample count.
    fn render(&self) -> String {
        if self.count == 0 {
            return "n=0".to_owned();
        }
        let (p50, p90, p99) = self.percentiles();
        let mean = self.sum_us / self.count.max(1);
        format!("n={}/{p50}/{p90}/{p99}us(avg={mean})", self.count)
    }
}

/// One histogram per pipeline segment plus a wall-clock total.
#[derive(Debug)]
struct ProbeSegments {
    total: SegmentHistogram,
    read: SegmentHistogram,
    parse: SegmentHistogram,
    open_backend: SegmentHistogram,
    pg_exec: SegmentHistogram,
    txn: SegmentHistogram,
    write: SegmentHistogram,
}

impl ProbeSegments {
    fn new() -> Self {
        Self {
            total: SegmentHistogram::new(),
            read: SegmentHistogram::new(),
            parse: SegmentHistogram::new(),
            open_backend: SegmentHistogram::new(),
            pg_exec: SegmentHistogram::new(),
            txn: SegmentHistogram::new(),
            write: SegmentHistogram::new(),
        }
    }

    fn reset_all(&self) {
        self.total.reset();
        self.read.reset();
        self.parse.reset();
        self.open_backend.reset();
        self.pg_exec.reset();
        self.txn.reset();
        self.write.reset();
    }
}

/// Sampling telemetry provider aggregating request segment timings.
///
/// Clones share the same histograms (the trait requires `DynClone`, and the
/// runtime may clone the provider per connection).
#[derive(Debug, Clone)]
pub struct SamplingProbeProvider {
    sample_every: u64,
    counter: Arc<AtomicU64>,
    segments: Arc<ProbeSegments>,
}

impl SamplingProbeProvider {
    /// Creates the provider and spawns the 30-second summary printer.
    ///
    /// Must be called from within a tokio runtime (the gw_host startup task
    /// and the standalone gateway both satisfy this).
    #[must_use]
    pub fn new(sample_every: usize) -> Self {
        let segments = Arc::new(ProbeSegments::new());
        let ticker_segments = Arc::clone(&segments);
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(30));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            ticker.tick().await; // the first tick completes immediately
            loop {
                ticker.tick().await;
                let total = ticker_segments.total.snapshot();
                if total.count == 0 {
                    continue; // idle window: print nothing
                }
                warn!(
                    target: "documentdb_gateway_core::request_probe",
                    total = %total.render(),
                    read_client = %ticker_segments.read.snapshot().render(),
                    parse = %ticker_segments.parse.snapshot().render(),
                    open_backend = %ticker_segments.open_backend.snapshot().render(),
                    pg_exec = %ticker_segments.pg_exec.snapshot().render(),
                    txn = %ticker_segments.txn.snapshot().render(),
                    write_resp = %ticker_segments.write.snapshot().render(),
                    "REQ-PROBE 30s segment timing (each n/p50/p90/p99us(avg))"
                );
                ticker_segments.reset_all();
            }
        });
        Self {
            sample_every: sample_every.max(1) as u64,
            counter: Arc::new(AtomicU64::new(0)),
            segments,
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "TelemetryProvider trait requires many parameters"
)]
impl TelemetryProvider for SamplingProbeProvider {
    fn emit_request_event(
        &self,
        _: &ConnectionContext,
        _: &Header,
        _: Option<RequestObservation<'_, '_>>,
        _: Either<&Response, (&DocumentDBError, usize)>,
        _: &str,
        tracker: &RequestTracker,
        _: &str,
        _: &str,
    ) {
        let count = self.counter.fetch_add(1, Ordering::Relaxed) + 1;
        if self.sample_every > 1 && count % self.sample_every != 0 {
            return;
        }

        let segments = &self.segments;
        segments.total.record_us(tracker.total_elapsed_time_us());
        segments
            .read
            .record_us(tracker.get_interval_elapsed_time(RequestIntervalKind::ReadRequest) / 1_000);
        segments.parse.record_us(
            tracker.get_interval_elapsed_time(RequestIntervalKind::FormatRequest) / 1_000,
        );
        segments.open_backend.record_us(
            tracker.get_interval_elapsed_time(RequestIntervalKind::OpenBackendConnection) / 1_000,
        );
        segments.pg_exec.record_us(
            tracker.get_interval_elapsed_time(RequestIntervalKind::ProcessRequest) / 1_000,
        );
        let txn_us = tracker.get_interval_elapsed_time(RequestIntervalKind::PostgresBeginTransaction)
            + tracker.get_interval_elapsed_time(
                RequestIntervalKind::PostgresSetStatementTimeout,
            )
            + tracker.get_interval_elapsed_time(
                RequestIntervalKind::PostgresCommitTransaction,
            );
        segments.txn.record_us(txn_us / 1_000);
        segments.write.record_us(
            tracker.get_interval_elapsed_time(RequestIntervalKind::WriteResponse) / 1_000,
        );
    }
}

/// Unix-epoch nanoseconds, saturating on clock regressions.
pub(crate) fn unix_time_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|delta| delta.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_buckets_small_sample() {
        let histogram = SegmentHistogram::new();
        histogram.record_us(30);
        histogram.record_us(700);
        histogram.record_us(9000);
        let summary = histogram.snapshot();
        assert_eq!(summary.count, 3);
        assert_eq!(summary.sum_us, 9730);
        assert_eq!(summary.buckets[1], 1); // 30 <= 50
        assert_eq!(summary.buckets[5], 1); // 700 <= 800
        assert_eq!(summary.buckets[9], 1); // 9000 <= 12800
        let (p50, p90, p99) = summary.percentiles();
        assert_eq!(p50, 800);
        assert_eq!(p90, 12800);
        assert_eq!(p99, 12800);
    }

    #[test]
    fn histogram_empty_renders_n_zero() {
        let histogram = SegmentHistogram::new();
        assert_eq!(histogram.snapshot().render(), "n=0");
    }

    #[test]
    fn histogram_reset_clears_all_buckets() {
        let histogram = SegmentHistogram::new();
        histogram.record_us(100);
        histogram.reset();
        assert_eq!(histogram.snapshot().count, 0);
    }
}
