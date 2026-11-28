//! Adapts runnerd's pure scheduler to Echidnad's persistent runner pools.

use std::collections::BTreeMap;
use std::time::SystemTime;

use anyhow::{Context, Result, ensure};
use echidnad_core::{Placement, PoolDemand, Resources, SchedulingBackend, SchedulingInput};
use runnerd_core::scheduler::{Budget, Decision, IDLE_TIMEOUT, Profile, Repository, Slot, plan};

/// Uses runnerd to admit and place new workers within the supplied budgets.
///
/// The input contains unreserved resources and queued demand already reduced by observed idle capacity.
/// Existing workers count toward pool limits and stay outside the runnerd slot model because Echidnad needs a validated drain operation before it can reclaim a running worker.
#[derive(Debug, Default)]
pub struct RunnerdScheduler;

impl SchedulingBackend for RunnerdScheduler {
    fn plan(&self, input: &SchedulingInput) -> Result<Vec<Placement>> {
        let mut pools = BTreeMap::new();
        for pool in &input.pools {
            ensure!(
                pools.insert(pool.pool.as_str(), (pool, 0)).is_none(),
                "duplicate runner pool {:?}",
                pool.pool
            );
            ensure!(
                pool.minimum <= pool.maximum,
                "runner pool {:?} has a minimum larger than its maximum",
                pool.pool
            );
            ensure!(
                pool.resources.cpu_millis > 0 && pool.resources.memory_bytes > 0,
                "runner pool {:?} requires positive CPU and memory reservations",
                pool.pool
            );
        }

        let mut capacity = Capacity {
            pools,
            remaining_workers: input.remaining_workers,
            available: input.available,
            placements: Vec::new(),
        };
        capacity.plan(&input.pools, Phase::Minimum)?;
        capacity.plan(&input.pools, Phase::Queue)?;
        Ok(capacity.placements)
    }
}

#[derive(Clone, Copy)]
enum Phase {
    Minimum,
    Queue,
}

impl Phase {
    fn deficit(self, pool: &PoolDemand, planned: u32) -> u32 {
        let required = match self {
            Self::Minimum => pool.minimum.saturating_sub(pool.existing),
            Self::Queue => pool.queued,
        };
        required.saturating_sub(planned)
    }

    fn reason(self) -> &'static str {
        match self {
            Self::Minimum => "Fill the pool's minimum worker count",
            Self::Queue => "Add capacity for queued demand",
        }
    }
}

struct Capacity<'a> {
    pools: BTreeMap<&'a str, (&'a PoolDemand, u32)>,
    remaining_workers: u32,
    available: Resources,
    placements: Vec<Placement>,
}

impl Capacity<'_> {
    fn plan(&mut self, pools: &[PoolDemand], phase: Phase) -> Result<()> {
        if self.remaining_workers == 0 {
            return Ok(());
        }

        let budget = Budget {
            memory: Some(
                i64::try_from(self.available.memory_bytes)
                    .context("memory budget exceeds runnerd's range")?,
            ),
            cpu: Some(
                i64::try_from(self.available.cpu_millis)
                    .context("CPU budget exceeds runnerd's range")?,
            ),
            ..Budget::default()
        };
        let mut repositories = Vec::new();
        let mut profiles = BTreeMap::new();
        for pool in pools {
            let planned = self.pools[pool.pool.as_str()].1;
            let open = pool
                .maximum
                .saturating_sub(pool.existing)
                .saturating_sub(planned);
            let desired = phase
                .deficit(pool, planned)
                .min(open)
                .min(self.remaining_workers);
            let cpu_workers = self.available.cpu_millis / pool.resources.cpu_millis;
            let memory_workers = self.available.memory_bytes / pool.resources.memory_bytes;
            let count = usize::try_from(u64::from(desired).min(cpu_workers).min(memory_workers))?;
            if count == 0 {
                continue;
            }

            let mut slots = Vec::new();
            slots
                .try_reserve_exact(count)
                .context("allocating available runner slots")?;
            slots.resize(count, Slot::Free);
            profiles.insert(
                pool.pool.clone(),
                Profile {
                    memory: pool.resources.memory_bytes,
                    cpus: pool.resources.cpu_millis,
                    preparing: None,
                    upkeep_due: false,
                    count,
                    slots,
                    ran: Vec::new(),
                },
            );
            // Demand has already been assigned to pools.
            // Capacity targets let the same planner admit it without fabricating GitHub job identities or applying label matching twice.
            repositories.push(Repository {
                name: pool.pool.clone(),
                profile: pool.pool.clone(),
                labels: pool.labels.clone(),
                paused: None,
                held: None,
                queued: Vec::new(),
                runner_memory: None,
                runner_cpu: None,
                waits: Default::default(),
                usual: None,
                warm: count,
                idle_after: IDLE_TIMEOUT,
            });
        }
        if repositories.is_empty() {
            return Ok(());
        }

        let plan = plan(&repositories, &profiles, budget, SystemTime::UNIX_EPOCH);
        for decision in plan
            .decisions
            .into_iter()
            .take(usize::try_from(self.remaining_workers)?)
        {
            let Decision::Start {
                slot,
                memory,
                cpu,
                replacing,
                ..
            } = decision
            else {
                anyhow::bail!("runnerd tried to stop a worker during scale-up planning");
            };
            ensure!(
                replacing.is_empty(),
                "runnerd tried to replace workers during scale-up planning"
            );
            let (pool, planned) = self
                .pools
                .get_mut(slot.profile.as_str())
                .context("runnerd selected an unknown pool")?;
            ensure!(
                *planned < pool.maximum.saturating_sub(pool.existing),
                "runnerd exceeded the worker limit for pool {:?}",
                pool.pool
            );
            ensure!(
                cpu == pool.resources.cpu_millis && memory == pool.resources.memory_bytes,
                "runnerd changed the resource reservation for pool {:?}",
                pool.pool
            );
            self.available.cpu_millis = self
                .available
                .cpu_millis
                .checked_sub(cpu)
                .context("runnerd exceeded the CPU budget")?;
            self.available.memory_bytes = self
                .available
                .memory_bytes
                .checked_sub(memory)
                .context("runnerd exceeded the memory budget")?;
            self.remaining_workers -= 1;
            *planned += 1;
            self.placements.push(Placement {
                pool: slot.profile,
                reason: phase.reason().into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WORKER: Resources = Resources {
        cpu_millis: 500,
        memory_bytes: 512 * 1024 * 1024,
    };

    fn pool(name: &str, minimum: u32, maximum: u32, existing: u32, queued: u32) -> PoolDemand {
        PoolDemand {
            pool: name.into(),
            labels: vec!["self-hosted".into(), name.into()],
            minimum,
            maximum,
            existing,
            resources: WORKER,
            queued,
        }
    }

    fn input(pools: Vec<PoolDemand>) -> SchedulingInput {
        SchedulingInput {
            pools,
            available: Resources {
                cpu_millis: 5 * WORKER.cpu_millis,
                memory_bytes: 5 * WORKER.memory_bytes,
            },
            remaining_workers: 5,
        }
    }

    #[test]
    fn minimum_and_queued_demand_share_new_capacity() -> Result<()> {
        let base = pool("linux", 3, 8, 1, 3);
        let plan = RunnerdScheduler.plan(&input(vec![base]))?;
        let reasons: Vec<_> = plan
            .iter()
            .map(|placement| placement.reason.as_str())
            .collect();
        assert_eq!(
            reasons,
            [
                Phase::Minimum.reason(),
                Phase::Minimum.reason(),
                Phase::Queue.reason()
            ]
        );
        Ok(())
    }

    #[test]
    fn minimum_takes_priority_over_queue_under_global_limit() -> Result<()> {
        let mut input = input(vec![
            pool("queue", 0, 10, 0, 5),
            pool("minimum", 1, 10, 0, 0),
        ]);
        input.remaining_workers = 1;
        let plan = RunnerdScheduler.plan(&input)?;
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].pool, "minimum");
        Ok(())
    }

    #[test]
    fn runnerd_admits_pools_against_one_cpu_and_memory_budget() -> Result<()> {
        for available in [
            Resources {
                cpu_millis: WORKER.cpu_millis,
                memory_bytes: 2 * WORKER.memory_bytes,
            },
            Resources {
                cpu_millis: 2 * WORKER.cpu_millis,
                memory_bytes: WORKER.memory_bytes,
            },
        ] {
            let mut input = input(vec![pool("first", 0, 2, 0, 2), pool("second", 0, 2, 0, 2)]);
            input.available = available;
            let plan = RunnerdScheduler.plan(&input)?;
            assert_eq!(plan.len(), 1);
            assert_eq!(plan[0].pool, "first");
        }
        Ok(())
    }

    #[test]
    fn respects_pool_capacity_while_filling_other_pools() -> Result<()> {
        let input = input(vec![
            pool("over-cap", 0, 1, 2, u32::MAX),
            pool("capped", 0, 2, 1, u32::MAX),
            pool("open", 0, 4, 0, 1),
        ]);
        let plan = RunnerdScheduler.plan(&input)?;
        let pools: Vec<_> = plan
            .iter()
            .map(|placement| placement.pool.as_str())
            .collect();
        assert_eq!(pools, ["capped", "open"]);
        Ok(())
    }

    #[test]
    fn rejects_duplicate_pools() {
        let input = input(vec![pool("a", 0, 1, 0, 0), pool("a", 0, 1, 0, 0)]);
        assert!(RunnerdScheduler.plan(&input).is_err());
    }

    #[test]
    fn rejects_budgets_outside_runnerds_numeric_range() {
        let mut input = input(vec![pool("large", 0, u32::MAX, 0, u32::MAX)]);
        input.available.memory_bytes = u64::MAX;
        input.available.cpu_millis = u64::MAX;
        input.remaining_workers = u32::MAX;
        let error = RunnerdScheduler.plan(&input).unwrap_err();
        assert!(error.to_string().contains("exceeds runnerd's range"));
    }

    #[test]
    fn does_not_scale_down_an_idle_persistent_pool() -> Result<()> {
        let input = input(vec![pool("idle", 0, 5, 2, 0)]);
        assert!(RunnerdScheduler.plan(&input)?.is_empty());
        Ok(())
    }
}
