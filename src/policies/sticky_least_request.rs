//! Sticky least-request load balancing.
//!
//! Sessions remain pinned to one worker for KV-cache reuse. New sessions are
//! placed on the worker with the fewest outstanding requests, with round-robin
//! tie breaking. Requests without a stable session key use round-robin and are
//! not persisted in the affinity map.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;

use super::{get_healthy_worker_indices, hash_key, LoadBalancingPolicy, RequestHeaders};
use crate::core::Worker;
use crate::metrics::RouterMetrics;

#[derive(Debug)]
pub struct StickyLeastRequestPolicy {
    /// Session key to assigned worker URL.
    assignments: DashMap<String, String>,
    /// Cursor used for equal-load ties and keyless traffic.
    tiebreak: AtomicUsize,
}

impl StickyLeastRequestPolicy {
    pub fn new() -> Self {
        Self {
            assignments: DashMap::new(),
            tiebreak: AtomicUsize::new(0),
        }
    }

    fn rr_pick(&self, candidates: &[usize]) -> usize {
        let count = self.tiebreak.fetch_add(1, Ordering::Relaxed);
        candidates[count % candidates.len()]
    }

    fn place(&self, workers: &[Arc<dyn Worker>], healthy_indices: &[usize]) -> usize {
        let min_load = healthy_indices
            .iter()
            .map(|&idx| workers[idx].load())
            .min()
            .expect("healthy_indices is non-empty");
        let candidates: Vec<usize> = healthy_indices
            .iter()
            .copied()
            .filter(|&idx| workers[idx].load() == min_load)
            .collect();

        // Loads can change between scans. Fall back to all healthy workers if
        // every original minimum disappeared concurrently.
        if candidates.is_empty() {
            self.rr_pick(healthy_indices)
        } else {
            self.rr_pick(&candidates)
        }
    }

    fn healthy_index_for(&self, workers: &[Arc<dyn Worker>], url: &str) -> Option<usize> {
        workers
            .iter()
            .position(|worker| worker.url() == url && worker.is_available())
    }

    fn finalize(&self, workers: &[Arc<dyn Worker>], idx: usize) {
        let worker = &workers[idx];
        worker.increment_processed();
        RouterMetrics::record_processed_request(worker.url());
        RouterMetrics::record_policy_decision(self.name(), worker.url());
    }

    fn select_in_pool(
        &self,
        workers: &[Arc<dyn Worker>],
        key: &str,
        sticky: bool,
    ) -> Option<usize> {
        if !sticky {
            let healthy_indices = get_healthy_worker_indices(workers);
            if healthy_indices.is_empty() {
                return None;
            }
            let idx = self.rr_pick(&healthy_indices);
            self.finalize(workers, idx);
            return Some(idx);
        }

        if let Some(url) = self.assignments.get(key).map(|entry| entry.value().clone()) {
            if let Some(idx) = self.healthy_index_for(workers, &url) {
                self.finalize(workers, idx);
                return Some(idx);
            }
        }

        let healthy_indices = get_healthy_worker_indices(workers);
        if healthy_indices.is_empty() {
            return None;
        }

        // Serialize assignment only per session so concurrent first requests
        // for the same key cannot choose different workers.
        let idx = match self.assignments.entry(key.to_string()) {
            Entry::Occupied(mut entry) => {
                if let Some(idx) = self.healthy_index_for(workers, entry.get()) {
                    idx
                } else {
                    let idx = self.place(workers, &healthy_indices);
                    *entry.get_mut() = workers[idx].url().to_string();
                    idx
                }
            }
            Entry::Vacant(entry) => {
                let idx = self.place(workers, &healthy_indices);
                entry.insert(workers[idx].url().to_string());
                idx
            }
        };

        self.finalize(workers, idx);
        Some(idx)
    }
}

impl LoadBalancingPolicy for StickyLeastRequestPolicy {
    fn select_worker_with_headers(
        &self,
        workers: &[Arc<dyn Worker>],
        request_text: Option<&str>,
        headers: Option<&RequestHeaders>,
    ) -> Option<usize> {
        let key = hash_key::extract_hash_key(request_text, headers);
        self.select_in_pool(workers, &key, !hash_key::is_keyless_fallback(&key))
    }

    fn name(&self) -> &'static str {
        "sticky_least_request"
    }

    fn needs_request_text(&self) -> bool {
        true
    }

    fn needs_headers(&self) -> bool {
        true
    }

    fn needs_load_tracking(&self) -> bool {
        true
    }

    fn reset(&self) {
        self.assignments.clear();
        self.tiebreak.store(0, Ordering::Relaxed);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Default for StickyLeastRequestPolicy {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{BasicWorker, WorkerType};
    use std::collections::HashMap;

    fn workers(count: usize) -> Vec<Arc<dyn Worker>> {
        (0..count)
            .map(|idx| {
                Arc::new(BasicWorker::new(
                    format!("http://w{idx}:8000"),
                    WorkerType::Regular,
                )) as Arc<dyn Worker>
            })
            .collect()
    }

    fn session_headers(session_id: &str) -> RequestHeaders {
        HashMap::from([("x-session-id".to_string(), session_id.to_string())])
    }

    #[test]
    fn same_session_remains_sticky() {
        let policy = StickyLeastRequestPolicy::new();
        let workers = workers(3);
        let first = policy
            .select_worker_with_headers(&workers, None, Some(&session_headers("a")))
            .unwrap();
        workers[first].increment_load();
        workers[first].increment_load();

        for _ in 0..5 {
            assert_eq!(
                policy.select_worker_with_headers(&workers, None, Some(&session_headers("a"))),
                Some(first)
            );
        }
    }

    #[test]
    fn new_session_uses_least_outstanding_worker() {
        let policy = StickyLeastRequestPolicy::new();
        let workers = workers(3);
        workers[0].increment_load();
        workers[0].increment_load();
        workers[2].increment_load();

        assert_eq!(
            policy.select_worker_with_headers(&workers, None, Some(&session_headers("new"))),
            Some(1)
        );
    }

    #[test]
    fn equal_loads_are_spread_round_robin() {
        let policy = StickyLeastRequestPolicy::new();
        let workers = workers(3);
        let picks: Vec<Option<usize>> = (0..3)
            .map(|idx| {
                policy.select_worker_with_headers(
                    &workers,
                    None,
                    Some(&session_headers(&format!("s{idx}"))),
                )
            })
            .collect();

        assert_eq!(picks, vec![Some(0), Some(1), Some(2)]);
    }

    #[test]
    fn backlogged_worker_does_not_attract_new_sessions() {
        let policy = StickyLeastRequestPolicy::new();
        let workers = workers(2);
        for _ in 0..10 {
            workers[0].increment_load();
        }

        assert_eq!(
            policy.select_worker_with_headers(&workers, None, Some(&session_headers("new"))),
            Some(1)
        );
    }

    #[test]
    fn keyless_requests_are_not_sticky() {
        let policy = StickyLeastRequestPolicy::new();
        let workers = workers(3);

        assert!(policy
            .select_worker_with_headers(&workers, Some("null"), None)
            .is_some());
        assert!(policy.assignments.is_empty());
    }

    #[test]
    fn unhealthy_assignment_is_replaced() {
        let policy = StickyLeastRequestPolicy::new();
        let workers = workers(3);
        let first = policy
            .select_worker_with_headers(&workers, None, Some(&session_headers("a")))
            .unwrap();
        workers[first].set_healthy(false);

        let replacement = policy
            .select_worker_with_headers(&workers, None, Some(&session_headers("a")))
            .unwrap();
        assert_ne!(replacement, first);
        assert!(workers[replacement].is_healthy());
    }

    #[test]
    fn requests_inflight_load_tracking() {
        let policy = StickyLeastRequestPolicy::new();
        assert!(policy.needs_load_tracking());
    }
}
