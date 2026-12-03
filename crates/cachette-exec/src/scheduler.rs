//! Host capacity and shortest-job-first admission with aging.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use cachette_core::config::HostConfig;
use uuid::Uuid;

/// A job that has waited this long and does not fit blocks the shorter ones behind it, so
/// that capacity accumulates for it instead of being nibbled away forever.
const STARVATION_MS: u64 = 30_000;

/// What the host can hand out.
#[derive(Debug, Clone)]
pub(crate) struct Capacity {
    cores: u32,
    mem_mib: u64,
    pools: BTreeMap<String, u32>,
}

impl Capacity {
    pub(crate) fn from_host(host: &HostConfig) -> Self {
        Self {
            cores: host.max_cores,
            mem_mib: host.max_mem_mib,
            pools: host.slots.clone(),
        }
    }
}

/// The weight a job occupies while it runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Weight {
    pub(crate) pool: String,
    pub(crate) cores: u32,
    pub(crate) mem_mib: u64,
}

/// What running jobs occupy right now.
#[derive(Debug, Default, Clone)]
pub(crate) struct Usage {
    cores: u32,
    mem_mib: u64,
    pools: BTreeMap<String, u32>,
}

impl Usage {
    pub(crate) fn add(&mut self, weight: &Weight) {
        self.cores = self.cores.saturating_add(weight.cores);
        self.mem_mib = self.mem_mib.saturating_add(weight.mem_mib);
        let used = self.pools.entry(weight.pool.clone()).or_default();
        *used = used.saturating_add(weight.cores);
    }
}

impl Capacity {
    /// Whether the job could ever run, on an idle host.
    pub(crate) fn admits(&self, weight: &Weight) -> Result<(), String> {
        let Some(pool) = self.pools.get(&weight.pool) else {
            return Err(format!("unknown slot pool {:?}", weight.pool));
        };
        if weight.cores > *pool {
            return Err(format!(
                "weight {} exceeds the capacity {pool} of slot pool {:?}",
                weight.cores, weight.pool
            ));
        }
        if weight.cores > self.cores || weight.mem_mib > self.mem_mib {
            return Err("the job needs more cores or memory than the host offers".to_owned());
        }
        Ok(())
    }

    fn fits(&self, usage: &Usage, weight: &Weight) -> bool {
        let pool_free = self.pools.get(&weight.pool).is_some_and(|cap| {
            usage
                .pools
                .get(&weight.pool)
                .copied()
                .unwrap_or(0)
                .saturating_add(weight.cores)
                <= *cap
        });
        pool_free
            && usage.cores.saturating_add(weight.cores) <= self.cores
            && usage.mem_mib.saturating_add(weight.mem_mib) <= self.mem_mib
    }
}

/// A queued job as the scheduler sees it.
#[derive(Debug, Clone)]
pub(crate) struct Candidate {
    pub(crate) id: Uuid,
    pub(crate) weight: Weight,
    pub(crate) estimate_ms: u64,
    pub(crate) waited_ms: u64,
}

/// Candidates in admission order: shortest estimate first, where every millisecond of waiting
/// shortens the estimate by a millisecond, so a long job cannot be passed over forever.
pub(crate) fn ranked(queue: &[Candidate]) -> Vec<&Candidate> {
    let mut order: Vec<&Candidate> = queue.iter().collect();
    order.sort_by_key(|c| {
        (
            c.estimate_ms.saturating_sub(c.waited_ms),
            Reverse(c.waited_ms),
            c.id,
        )
    });
    order
}

/// The next job to start, if any.
pub(crate) fn next(capacity: &Capacity, usage: &Usage, queue: &[Candidate]) -> Option<Uuid> {
    for candidate in ranked(queue) {
        if capacity.fits(usage, &candidate.weight) {
            return Some(candidate.id);
        }
        if candidate.waited_ms >= STARVATION_MS {
            return None;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capacity(slots: u32) -> Capacity {
        Capacity {
            cores: slots,
            mem_mib: 1024,
            pools: BTreeMap::from([("default".to_owned(), slots)]),
        }
    }

    fn weight(cores: u32) -> Weight {
        Weight {
            pool: "default".to_owned(),
            cores,
            mem_mib: 0,
        }
    }

    fn candidate(estimate_ms: u64, waited_ms: u64, cores: u32) -> Candidate {
        Candidate {
            id: Uuid::now_v7(),
            weight: weight(cores),
            estimate_ms,
            waited_ms,
        }
    }

    #[test]
    fn shortest_job_first_then_aging_lets_old_jobs_through() {
        let queue = [
            candidate(60_000, 0, 1),
            candidate(1_000, 0, 1),
            candidate(5_000, 0, 1),
        ];
        assert_eq!(
            next(&capacity(1), &Usage::default(), &queue),
            Some(queue[1].id)
        );
        let aged = [candidate(60_000, 59_500, 1), candidate(1_000, 0, 1)];
        assert_eq!(
            next(&capacity(1), &Usage::default(), &aged),
            Some(aged[0].id)
        );
    }

    #[test]
    fn capacity_is_weighted_and_starving_jobs_reserve_it() {
        let cap = capacity(2);
        let mut usage = Usage::default();
        usage.add(&weight(1));
        let heavy_fresh = candidate(10_000, 0, 2);
        let light = candidate(20_000, 0, 1);
        let queue = [heavy_fresh.clone(), light.clone()];
        assert_eq!(
            next(&cap, &usage, &queue),
            Some(light.id),
            "backfills while the heavy one waits"
        );
        let heavy_starved = Candidate {
            waited_ms: STARVATION_MS,
            ..heavy_fresh
        };
        assert_eq!(
            next(&cap, &usage, &[heavy_starved, light]),
            None,
            "capacity is held back for it"
        );
    }

    #[test]
    fn rejects_jobs_that_can_never_run() {
        let cap = capacity(2);
        assert!(cap.admits(&weight(2)).is_ok());
        assert!(cap.admits(&weight(3)).is_err());
        assert!(
            cap.admits(&Weight {
                pool: "gpu".to_owned(),
                cores: 1,
                mem_mib: 0
            })
            .is_err()
        );
        assert!(
            cap.admits(&Weight {
                pool: "default".to_owned(),
                cores: 1,
                mem_mib: 4096
            })
            .is_err()
        );
    }
}
