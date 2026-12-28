// Bounded, LRU-evicted detector state. The previous HashMaps in consumer.rs
// grew without limit: one entry per (metric, host) ever seen, never removed.
// With rolling pod names that is an unbounded leak.

use lru::LruCache;
use std::num::NonZeroUsize;

use crate::detector::{
    ewma::EwmaDetector, zscore::ZScoreDetector, AnomalyDetector, DetectionResult,
};
use crate::model::RawMetric;

struct Pair {
    ewma: EwmaDetector,
    zscore: ZScoreDetector,
}

pub struct DetectorRegistry {
    cache: LruCache<String, Pair>,
    alpha: f64,
    window: usize,
    threshold: f64,
    estimated_owned_bytes: Option<u64>,
}

impl DetectorRegistry {
    pub fn new(capacity: usize, alpha: f64, window: usize, threshold: f64) -> Self {
        let cap = NonZeroUsize::new(capacity.max(1_000)).unwrap();
        DetectorRegistry {
            cache: LruCache::new(cap),
            alpha,
            window,
            threshold,
            estimated_owned_bytes: Some(0),
        }
    }

    pub fn evaluate(&mut self, m: &RawMetric) -> DetectionResult {
        // Include tenant: two tenants reporting "cpu.usage" on a host called
        // "web-01" must not share a baseline.
        let tenant = m.tenant_id.as_deref().unwrap_or("default");
        let key = format!("{}|{}|{}", tenant, m.name, m.host);

        let was_full = self.cache.len() == self.cache.cap().get();
        let existed = self.cache.contains(&key);
        let evicted_bytes = if was_full && !existed {
            self.cache.peek_lru().and_then(|(old_key, pair)| {
                let window = pair.zscore.reserved_window_bytes()?;
                old_key
                    .capacity()
                    .checked_add(std::mem::size_of::<Pair>())?
                    .checked_add(window)
            })
        } else {
            Some(0)
        };
        let key_capacity = key.capacity();
        if was_full && !existed {
            crate::metrics::DETECTOR_EVICTIONS.inc();
        }

        let (alpha, window, threshold) = (self.alpha, self.window, self.threshold);
        let pair = self.cache.get_or_insert_mut(key, || Pair {
            ewma: EwmaDetector::new(alpha, threshold),
            zscore: ZScoreDetector::new(window, threshold),
        });

        let e = pair.ewma.detect(m);
        let z = pair.zscore.detect(m);

        if !existed {
            let added = pair
                .zscore
                .reserved_window_bytes()
                .and_then(|window| {
                    key_capacity
                        .checked_add(std::mem::size_of::<Pair>())?
                        .checked_add(window)
                })
                .and_then(|n| u64::try_from(n).ok());
            self.estimated_owned_bytes = self
                .estimated_owned_bytes
                .and_then(|current| {
                    evicted_bytes
                        .and_then(|n| u64::try_from(n).ok())
                        .and_then(|evicted| current.checked_sub(evicted))
                })
                .and_then(|current| added.and_then(|n| current.checked_add(n)));
        }

        crate::metrics::DETECTOR_SERIES_TRACKED.set(self.cache.len() as f64);
        combine(e, z)
    }

    /// Key capacity, Pair value and preallocated rolling value buffer only.
    /// LRU node/hash-table capacity and allocator overhead remain unknown.
    pub fn estimated_owned_bytes(&self) -> Option<u64> {
        self.estimated_owned_bytes
    }
}

/// Either detector firing is an anomaly. Attribute it to a detector that
/// actually fired (the higher-scoring one if both did); when neither fired,
/// report the higher score for observability.
fn combine(e: DetectionResult, z: DetectionResult) -> DetectionResult {
    match (e.is_anomaly, z.is_anomaly) {
        (true, false) => e,
        (false, true) => z,
        _ if e.score >= z.score => e,
        _ => z,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::AlertSeverity;

    use std::collections::HashMap;

    fn r(name: &str, fired: bool, score: f64) -> DetectionResult {
        DetectionResult {
            is_anomaly: fired,
            score,
            detector_type: name.to_string(),
            severity: AlertSeverity::Warning,
        }
    }

    #[test]
    fn attributes_to_the_detector_that_fired() {
        // zscore scored higher but did not fire; ewma fired.
        let out = combine(r("ewma", true, 3.5), r("zscore", false, 9.0));
        assert!(out.is_anomaly);
        assert_eq!(out.detector_type, "ewma");
    }

    #[test]
    fn both_fired_takes_higher_score() {
        let out = combine(r("ewma", true, 4.0), r("zscore", true, 7.0));
        assert_eq!(out.detector_type, "zscore");
    }

    #[test]
    fn neither_fired_is_not_an_anomaly() {
        let out = combine(r("ewma", false, 1.0), r("zscore", false, 2.0));
        assert!(!out.is_anomaly);
    }

    #[test]
    fn detector_estimate_tracks_unique_series_without_growing_on_replay() {
        let mut registry = DetectorRegistry::new(1_000, 0.3, 20, 3.0);
        let metric = RawMetric {
            name: "cpu".into(),
            value: 1.0,
            unit: "count".into(),
            tags: HashMap::new(),
            timestamp: 1,
            host: "a".into(),
            tenant_id: Some("t".into()),
        };
        assert_eq!(registry.estimated_owned_bytes(), Some(0));
        registry.evaluate(&metric);
        let first = registry.estimated_owned_bytes().unwrap();
        assert!(first > 20 * std::mem::size_of::<f64>() as u64);
        registry.evaluate(&metric);
        assert_eq!(registry.estimated_owned_bytes(), Some(first));
        let mut other = metric.clone();
        other.host = "b".into();
        registry.evaluate(&other);
        assert!(registry.estimated_owned_bytes().unwrap() > first);
    }
}
