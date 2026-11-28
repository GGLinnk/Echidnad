use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    fs::{self, File, OpenOptions},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use echidnad_core::{
    Architecture, DemandDiscovery, GitHubRunners, GitHubTarget, HostCapacity, ManagedWorker,
    Placement, ProvisioningBackend, REGISTRATION_TOKEN_PATH, Resources, RunnerRecord,
    RunnerRegistrationAuth, SchedulingBackend, SchedulingInput, WORKER_STATE_DIR,
    WorkerImageStatus, WorkerPhase, WorkerRequest, WorkerSpec,
};
use secrecy::ExposeSecret;
use serde::Serialize;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::config::{Config, Pool};

pub struct Manager {
    pub config: Config,
    pub docker: Arc<dyn ProvisioningBackend>,
    pub github: Arc<dyn GitHubRunners>,
    auth: Arc<dyn RunnerRegistrationAuth>,
    pub demand: Arc<dyn DemandDiscovery>,
    pub scheduler: Arc<dyn SchedulingBackend>,
    mutations: Mutex<HashMap<String, Circuit>>,
}

#[derive(Debug, Default)]
struct Circuit {
    failures: u32,
    retry_at: Option<Instant>,
}

impl Circuit {
    fn fail(&mut self, maximum_attempts: u32, cooldown: Duration) {
        self.failures = self.failures.saturating_add(1);
        let delay = if self.failures >= maximum_attempts {
            cooldown
        } else {
            let exponential = 2_u64.pow(self.failures.min(16));
            let jitter = (Uuid::new_v4().as_u128() % 1_000) as u64;
            Duration::from_secs(exponential).saturating_add(Duration::from_millis(jitter))
        };
        self.retry_at = Some(Instant::now() + delay);
    }

    fn reason(&self, maximum_attempts: u32) -> Option<&'static str> {
        self.retry_at
            .filter(|&until| until > Instant::now())
            .map(|_| {
                if self.failures >= maximum_attempts {
                    "provisioning circuit is open"
                } else {
                    "provisioning retry cooldown is active"
                }
            })
    }
}

#[derive(Debug, Serialize)]
pub struct Plan {
    host: HostCapacity,
    workers: Vec<ManagedWorker>,
    input: SchedulingInput,
    pub create: Vec<Placement>,
    images_to_pull: Vec<String>,
    blocked: Vec<Decision>,
    unmatched_jobs: u32,
    minimums_online: bool,
}

impl Plan {
    pub(crate) fn blockers(&self) -> impl Iterator<Item = (&str, &str)> {
        self.blocked
            .iter()
            .map(|entry| (entry.pool.as_str(), entry.reason.as_str()))
    }
}

#[derive(Debug, Serialize)]
struct Decision {
    pool: String,
    reason: String,
}

#[derive(Debug, Serialize)]
pub struct Reconciliation {
    plan: Plan,
    started: Vec<ManagedWorker>,
    errors: Vec<Decision>,
}

impl Reconciliation {
    pub fn blockers(&self) -> impl Iterator<Item = (&str, &str)> {
        self.plan.blockers().chain(
            self.errors
                .iter()
                .map(|entry| (entry.pool.as_str(), entry.reason.as_str())),
        )
    }

    pub fn succeeded(&self) -> bool {
        self.errors.is_empty() && self.plan.blocked.is_empty() && self.plan.minimums_online
    }
}

impl Manager {
    #[cfg(feature = "github")]
    pub fn new(
        config: Config,
        docker: Arc<dyn ProvisioningBackend>,
        github: Arc<dyn GitHubRunners>,
        auth: Arc<dyn RunnerRegistrationAuth>,
        demand: Arc<dyn DemandDiscovery>,
        scheduler: Arc<dyn SchedulingBackend>,
    ) -> Self {
        Self {
            config,
            docker,
            github,
            auth,
            demand,
            scheduler,
            mutations: Mutex::new(HashMap::new()),
        }
    }

    pub fn lock(&self) -> Result<File> {
        fs::create_dir_all(&self.config.state.directory)
            .context("creating manager state directory")?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.config.state.directory.join("manager.lock"))
            .context("opening the manager lock")?;
        file.try_lock().context(
            "acquiring the manager lock; stop the other manager or use its shared state volume",
        )?;
        Ok(file)
    }

    pub async fn plan(&self) -> Result<Plan> {
        let circuits = self.mutations.lock().await;
        self.observe(&circuits).await
    }

    async fn observe(&self, circuits: &HashMap<String, Circuit>) -> Result<Plan> {
        let (host, workers) = tokio::try_join!(self.docker.host_capacity(), self.docker.workers())?;
        let limits = &self.config.limits;
        let mut remaining_workers = limits
            .maximum_workers
            .saturating_sub(count_u32(workers.len()))
            .min(limits.maximum_starts_per_cycle);
        let reserved = workers
            .iter()
            .filter(|worker| worker.phase != WorkerPhase::Exited)
            .fold(Resources::default(), |sum, worker| {
                sum.saturating_add(worker.resources)
            });
        let mut available = host
            .total
            .component_min(limits.maximum_reserved)
            .saturating_sub(reserved);
        let mut host_block = None;
        if limits.minimum_free_disk_bytes > 0
            && host
                .free_disk_bytes
                .is_none_or(|free| free < limits.minimum_free_disk_bytes)
        {
            host_block = Some("free Docker host disk is below its floor or unavailable");
        }
        if limits.minimum_free_memory_bytes > 0 {
            match host.free_memory_bytes {
                Some(free) if free >= limits.minimum_free_memory_bytes => {
                    available.memory_bytes = available
                        .memory_bytes
                        .min(free - limits.minimum_free_memory_bytes);
                }
                _ => host_block = Some("free Docker host memory is below its floor or unavailable"),
            }
        }

        let mut pools = Vec::new();
        let mut blocked = Vec::new();
        let mut missing_images = HashMap::new();
        let mut runner_records = HashMap::<GitHubTarget, Option<Vec<RunnerRecord>>>::new();
        let mut jobs = Vec::new();
        let mut polled_targets = HashSet::new();
        let mut unavailable_demand = HashSet::new();
        let mut idle_slots = Vec::new();
        let mut minimums_online = true;
        for pool in &self.config.pools {
            let pool_workers = workers.iter().filter(|worker| worker.pool == pool.name);
            let mut existing = 0_u32;
            let mut unresolved = false;
            let mut incompatible_registration = false;
            let mut pool_idle = Vec::new();
            let mut online = 0_u32;
            let architecture = pool.architecture.unwrap_or(host.architecture);
            let labels = pool_labels(pool, architecture);
            let records = match runner_records.entry(pool.target.clone()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let records = match self.github.runners(&pool.target).await {
                        Ok(records) => Some(records),
                        Err(error) => {
                            tracing::warn!(target = %pool.target, %error, "GitHub runner listing failed");
                            None
                        }
                    };
                    entry.insert(records)
                }
            };
            let Some(records) = records else {
                minimums_online = false;
                blocked.push(Decision {
                    pool: pool.name.clone(),
                    reason: "GitHub runner inventory unavailable; check target access with echidnad doctor".into(),
                });
                continue;
            };
            for worker in pool_workers {
                if worker.phase != WorkerPhase::Running || worker.target != pool.target {
                    unresolved = true;
                    continue;
                }
                existing += 1;
                if let Some(record) = records
                    .iter()
                    .find(|record| record.name == worker.name && record.online)
                {
                    if labels_cover(&record.labels, &labels) {
                        online += 1;
                    } else {
                        incompatible_registration = true;
                    }
                    if !record.busy {
                        pool_idle.push(record.labels.clone());
                    }
                }
            }
            minimums_online &= online >= pool.minimum;
            let reason = host_block
                .or_else(|| (architecture != host.architecture).then_some("worker architecture differs from Docker host"))
                .or_else(|| unresolved.then_some("a worker is inactive or has a changed GitHub target; inspect it before restarting this pool"))
                .or_else(|| {
                    circuits
                        .get(&pool.name)
                        .and_then(|circuit| circuit.reason(limits.maximum_registration_attempts))
                });
            if let Some(reason) = reason {
                blocked.push(Decision {
                    pool: pool.name.clone(),
                    reason: reason.into(),
                });
                continue;
            }
            if online < pool.minimum && incompatible_registration && existing >= pool.minimum {
                blocked.push(Decision {
                    pool: pool.name.clone(),
                    reason: "an online worker is missing configured runner labels; inspect its registration before recreating it".into(),
                });
            } else if online < pool.minimum && existing >= pool.maximum {
                blocked.push(Decision {
                    pool: pool.name.clone(),
                    reason: "pool is at capacity with fewer online runners carrying the configured labels than its minimum; inspect worker logs and GitHub runner labels".into(),
                });
            }
            match self
                .docker
                .worker_image_status(&pool.worker_image, architecture)
                .await
            {
                Ok(WorkerImageStatus::Ready) => {}
                Ok(WorkerImageStatus::Missing) => {
                    missing_images.insert(pool.name.as_str(), pool.worker_image.as_str());
                }
                Err(error) => {
                    blocked.push(Decision {
                        pool: pool.name.clone(),
                        reason: "worker image could not be inspected or is incompatible; use echidnad doctor".into(),
                    });
                    tracing::warn!(pool = %pool.name, %error, "worker image check failed");
                    continue;
                }
            }
            if pool.autoscale && polled_targets.insert(pool.target.clone()) {
                match self.demand.queued_jobs(&pool.target).await {
                    Ok(queued) => jobs.extend(queued),
                    Err(error) => {
                        tracing::warn!(target = %pool.target, %error, "GitHub job discovery failed");
                        unavailable_demand.insert(pool.target.clone());
                    }
                }
            }
            if pool.autoscale && unavailable_demand.contains(&pool.target) {
                blocked.push(Decision {
                    pool: pool.name.clone(),
                    reason: "GitHub queued-job observations unavailable; check Actions read permission or rate limit with echidnad doctor".into(),
                });
            }
            pools.push(echidnad_core::PoolDemand {
                pool: pool.name.clone(),
                labels,
                minimum: pool.minimum,
                maximum: pool.maximum,
                existing,
                resources: pool.resources,
                queued: 0,
            });
            idle_slots.push((pool, pool_idle));
        }

        let mut seen = HashSet::new();
        let mut unmatched_jobs = 0_u32;
        for job in jobs {
            if !seen.insert((job.target.clone(), job.id)) {
                continue;
            }
            let eligible = |index: usize| -> bool {
                let (pool, _) = idle_slots[index];
                pool.target == job.target
                    && pool.autoscale
                    && job.labels.iter().any(|label| {
                        pool.labels.iter().any(|custom| {
                            !crate::config::builtin_label(&custom.to_ascii_lowercase())
                                && custom.eq_ignore_ascii_case(label)
                        })
                    })
                    && labels_cover(&pools[index].labels, &job.labels)
            };
            let idle = (0..pools.len())
                .filter(|&index| eligible(index))
                .find_map(|index| {
                    idle_slots[index]
                        .1
                        .iter()
                        .position(|labels| labels_cover(labels, &job.labels))
                        .map(|position| (index, position))
                });
            if let Some((index, position)) = idle {
                idle_slots[index].1.swap_remove(position);
                continue;
            }
            let mut candidates = (0..pools.len()).filter(|&index| {
                eligible(index)
                    && pools[index].queued
                        < pools[index].maximum.saturating_sub(pools[index].existing)
            });
            let placement = candidates
                .clone()
                .find(|&index| {
                    pools[index].resources.cpu_millis <= available.cpu_millis
                        && pools[index].resources.memory_bytes <= available.memory_bytes
                })
                .or_else(|| candidates.next());
            if let Some(index) = placement {
                pools[index].queued += 1;
            } else {
                unmatched_jobs = unmatched_jobs.saturating_add(1);
            }
        }

        if pools.is_empty() {
            remaining_workers = 0;
        }
        let input = SchedulingInput {
            pools,
            available,
            remaining_workers,
        };
        let create = self
            .scheduler
            .plan(&input)
            .context("planning worker placements")?;
        check_placement_limits(&input, &create)?;
        let images_to_pull = create
            .iter()
            .filter_map(|placement| missing_images.get(placement.pool.as_str()).copied())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(String::from)
            .collect();
        Ok(Plan {
            host,
            workers,
            input,
            create,
            images_to_pull,
            blocked,
            unmatched_jobs,
            minimums_online,
        })
    }

    pub async fn reconcile(&self) -> Result<Reconciliation> {
        let mut circuits = self.mutations.lock().await;
        let plan = self.observe(&circuits).await?;
        let mut started = Vec::new();
        let mut errors = Vec::new();
        for placement in &plan.create {
            let pool = self.pool(&placement.pool)?;
            match self.create(pool, plan.host.architecture).await {
                Ok(worker) => {
                    circuits.remove(&pool.name);
                    started.push(worker);
                }
                Err(error) => {
                    circuits.entry(pool.name.clone()).or_default().fail(
                        self.config.limits.maximum_registration_attempts,
                        Duration::from_secs(self.config.limits.cooldown_seconds),
                    );
                    tracing::warn!(pool = %pool.name, %error, "worker provisioning failed");
                    errors.push(Decision {
                        pool: pool.name.clone(),
                        reason: error.to_string(),
                    });
                    // A failed external operation may have created a worker. Reobserve
                    // before creating another, so capacity is never based on stale counts.
                    break;
                }
            }
        }
        Ok(Reconciliation {
            plan,
            started,
            errors,
        })
    }

    async fn create(&self, pool: &Pool, host_architecture: Architecture) -> Result<ManagedWorker> {
        let name = format!(
            "{}-{}-{}",
            &self.config.docker.instance[..self.config.docker.instance.len().min(15)],
            &pool.name[..pool.name.len().min(15)],
            Uuid::new_v4().simple()
        );
        let request = WorkerRequest {
            pool: pool.name.clone(),
            spec: WorkerSpec {
                name,
                target: pool.target.clone(),
                labels: pool.labels.clone(),
                lifecycle: pool.lifecycle,
                state_dir: WORKER_STATE_DIR.into(),
                registration_token_file: REGISTRATION_TOKEN_PATH.into(),
            },
            image: pool.worker_image.clone(),
            architecture: pool.architecture.unwrap_or(host_architecture),
            resources: pool.resources,
        };
        self.docker
            .prepare_worker_image(&request.image, request.architecture)
            .await
            .context("preparing the worker image before registration")?;
        let token = self
            .auth
            .registration_token(&pool.target)
            .await
            .context("minting a worker registration token")?;
        self.docker
            .create(&request, token.expose_secret())
            .await
            .context("starting an isolated worker")
    }

    pub async fn cleanup(&self, name: &str) -> Result<()> {
        let _mutations = self.mutations.lock().await;
        let worker = self
            .docker
            .workers()
            .await?
            .into_iter()
            .find(|worker| worker.name == name && worker.phase != WorkerPhase::Running)
            .context("no owned, inactive worker matches that name")?;
        let runners = self.github.runners(&worker.target).await?;
        let mut matches = runners.iter().filter(|record| record.name == worker.name);
        if let Some(record) = matches.next() {
            ensure!(
                matches.next().is_none(),
                "GitHub returned a non-unique runner name"
            );
            ensure!(
                !record.online && !record.busy,
                "runner is still online or busy"
            );
            self.github.delete_runner(&worker.target, record.id).await?;
        }
        self.docker.remove_inactive(&worker).await
    }

    fn pool(&self, name: &str) -> Result<&Pool> {
        self.config
            .pools
            .iter()
            .find(|pool| pool.name == name)
            .with_context(|| format!("unknown pool {name}"))
    }
}

fn count_u32(count: usize) -> u32 {
    u32::try_from(count).unwrap_or(u32::MAX)
}

fn pool_labels(pool: &Pool, architecture: Architecture) -> Vec<String> {
    pool.labels
        .iter()
        .map(|label| label.to_ascii_lowercase())
        .chain(["self-hosted", "linux", architecture.github_label()].map(String::from))
        .collect()
}

fn labels_cover(available: &[String], required: &[String]) -> bool {
    required.iter().all(|label| {
        available
            .iter()
            .any(|available| label.eq_ignore_ascii_case(available))
    })
}

fn check_placement_limits(input: &SchedulingInput, placements: &[Placement]) -> Result<()> {
    ensure!(
        count_u32(placements.len()) <= input.remaining_workers,
        "scheduler exceeded the allowed worker count"
    );
    let mut resources = input.available;
    let mut counts = HashMap::new();
    for placement in placements {
        let pool = input
            .pools
            .iter()
            .find(|pool| pool.pool == placement.pool)
            .context("scheduler selected an unknown pool")?;
        let count = counts.entry(&pool.pool).or_insert(pool.existing);
        ensure!(*count < pool.maximum, "scheduler exceeded a pool limit");
        ensure!(
            resources.cpu_millis >= pool.resources.cpu_millis
                && resources.memory_bytes >= pool.resources.memory_bytes,
            "scheduler exceeded the reservation budget"
        );
        resources = resources.saturating_sub(pool.resources);
        *count += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use echidnad_core::PoolDemand;

    #[test]
    fn placement_validation_checks_budget_across_multiple_pools() {
        let resource = Resources {
            cpu_millis: 1_000,
            memory_bytes: 1_024,
        };
        let pool = |name: &str| PoolDemand {
            pool: name.into(),
            labels: Vec::new(),
            minimum: 1,
            maximum: 2,
            existing: 0,
            resources: resource,
            queued: 0,
        };
        let input = SchedulingInput {
            pools: vec![pool("one"), pool("two")],
            available: resource,
            remaining_workers: 2,
        };
        let placement = |name: &str| Placement {
            pool: name.into(),
            reason: "required minimum".into(),
        };
        assert!(check_placement_limits(&input, &[placement("one")]).is_ok());
        assert!(check_placement_limits(&input, &[placement("one"), placement("two")]).is_err());
        assert!(check_placement_limits(&input, &[placement("missing")]).is_err());
    }

    #[test]
    fn failure_budget_opens_circuit_and_cooldown_expires() {
        let mut circuit = Circuit::default();
        circuit.fail(2, Duration::from_secs(30));
        assert_eq!(
            circuit.reason(2),
            Some("provisioning retry cooldown is active")
        );
        circuit.fail(2, Duration::from_secs(30));
        assert_eq!(circuit.reason(2), Some("provisioning circuit is open"));
        circuit.retry_at = Some(Instant::now());
        assert_eq!(circuit.reason(2), None);
    }
}

#[cfg(all(test, feature = "docker", feature = "github", feature = "runnerd"))]
mod observation_tests {
    use super::*;
    use crate::config::{Trust, worker_image};
    use async_trait::async_trait;
    use echidnad_core::{Lifecycle, QueuedJob};
    use secrecy::SecretString;

    const MIB: u64 = 1024 * 1024;
    struct Fixture {
        cpu: u64,
        workers: Vec<ManagedWorker>,
        runners: HashMap<GitHubTarget, Vec<RunnerRecord>>,
        jobs: Vec<QueuedJob>,
        bad_runners: Option<GitHubTarget>,
        bad_demand: Option<GitHubTarget>,
        image_missing: bool,
    }

    #[async_trait]
    impl ProvisioningBackend for Fixture {
        async fn host_capacity(&self) -> Result<HostCapacity> {
            Ok(HostCapacity {
                architecture: Architecture::Amd64,
                total: Resources {
                    cpu_millis: self.cpu,
                    memory_bytes: 2048 * MIB,
                },
                free_memory_bytes: None,
                free_disk_bytes: None,
            })
        }
        async fn workers(&self) -> Result<Vec<ManagedWorker>> {
            Ok(self.workers.clone())
        }
        async fn create(&self, _: &WorkerRequest, _: &str) -> Result<ManagedWorker> {
            panic!("dry-run")
        }
        async fn remove_inactive(&self, _: &ManagedWorker) -> Result<()> {
            panic!("dry-run")
        }
        async fn image_ready(&self, _: &str, _: Architecture) -> Result<()> {
            Ok(())
        }

        async fn worker_image_status(&self, _: &str, _: Architecture) -> Result<WorkerImageStatus> {
            Ok(if self.image_missing {
                WorkerImageStatus::Missing
            } else {
                WorkerImageStatus::Ready
            })
        }

        async fn prepare_worker_image(&self, _: &str, _: Architecture) -> Result<()> {
            anyhow::bail!("image pull failed in fixture")
        }
    }

    #[async_trait]
    impl GitHubRunners for Fixture {
        async fn runners(&self, target: &GitHubTarget) -> Result<Vec<RunnerRecord>> {
            ensure!(
                Some(target) != self.bad_runners.as_ref(),
                "fixture permissions error"
            );
            Ok(self.runners.get(target).cloned().unwrap_or_default())
        }
        async fn delete_runner(&self, _: &GitHubTarget, _: u64) -> Result<()> {
            panic!("dry-run")
        }
    }

    #[async_trait]
    impl RunnerRegistrationAuth for Fixture {
        async fn registration_token(&self, _: &GitHubTarget) -> Result<SecretString> {
            panic!("dry-run")
        }
    }

    #[async_trait]
    impl DemandDiscovery for Fixture {
        async fn queued_jobs(&self, target: &GitHubTarget) -> Result<Vec<QueuedJob>> {
            ensure!(
                Some(target) != self.bad_demand.as_ref(),
                "fixture demand discovery error"
            );
            Ok(self
                .jobs
                .iter()
                .filter(|job| &job.target == target)
                .cloned()
                .collect())
        }
    }

    fn pool(name: &str, target: &str, cpu: u64, maximum: u32, autoscale: bool) -> Pool {
        Pool {
            name: name.into(),
            target: GitHubTarget::parse(target).unwrap(),
            resources: Resources {
                cpu_millis: cpu,
                memory_bytes: 128 * MIB,
            },
            labels: vec!["ci".into()],
            lifecycle: Lifecycle::Persistent,
            trust: Trust::Trusted,
            minimum: 1,
            maximum,
            autoscale,
            architecture: None,
            worker_image: worker_image(),
        }
    }

    impl Fixture {
        fn new(cpu: u64) -> Self {
            Self {
                cpu,
                workers: Vec::new(),
                runners: HashMap::new(),
                jobs: Vec::new(),
                bad_runners: None,
                bad_demand: None,
                image_missing: false,
            }
        }
        fn add_worker(&mut self, pool: &Pool, labels: &[&str], online: bool, busy: bool) {
            let name = format!("worker-{}", pool.name);
            self.workers.push(ManagedWorker {
                id: name.clone(),
                name: name.clone(),
                pool: pool.name.clone(),
                target: pool.target.clone(),
                phase: WorkerPhase::Running,
                resources: pool.resources,
            });
            let id = self.workers.len() as u64;
            self.runners
                .entry(pool.target.clone())
                .or_default()
                .push(RunnerRecord {
                    id,
                    name,
                    online,
                    busy,
                    labels: labels.iter().map(|label| (*label).into()).collect(),
                });
        }
        fn add_job(&mut self, target: &GitHubTarget) {
            self.jobs.push(QueuedJob {
                id: 1,
                target: target.clone(),
                labels: vec!["self-hosted".into(), "ci".into()],
            });
        }
        fn manager(self, pools: Vec<Pool>) -> Manager {
            let fixture = Arc::new(self);
            let config = Config {
                pools,
                ..Config::default()
            };
            config.validate().unwrap();
            Manager::new(
                config,
                fixture.clone(),
                fixture.clone(),
                fixture.clone(),
                fixture,
                Arc::new(echidnad_runnerd::RunnerdScheduler),
            )
        }
    }

    #[tokio::test]
    async fn missing_image_is_planned_without_pull_and_failed_pull_precedes_registration()
    -> Result<()> {
        let mut fixture = Fixture::new(2000);
        fixture.image_missing = true;
        let pool = pool("linux", "example/project", 1000, 1, false);
        let image = pool.worker_image.clone();
        let manager = fixture.manager(vec![pool]);
        let dry_run = manager.plan().await?;
        assert_eq!(dry_run.images_to_pull, [image]);
        assert_eq!(dry_run.create.len(), 1);
        let live = manager.reconcile().await?;
        assert!(live.started.is_empty());
        assert_eq!(live.errors.len(), 1);
        assert_eq!(
            live.errors[0].reason,
            "preparing the worker image before registration"
        );
        Ok(())
    }

    #[tokio::test]
    async fn unavailable_runner_listing_does_not_block_unrelated_pool() -> Result<()> {
        let healthy = pool("healthy", "owner/healthy", 100, 1, false);
        let failing = pool("failing", "owner/failing", 100, 1, false);
        let mut fixture = Fixture::new(1_000);
        fixture.bad_runners = Some(failing.target.clone());
        let plan = fixture.manager(vec![healthy, failing]).plan().await?;
        assert_eq!(plan.create[0].pool, "healthy");
        assert!(plan.blockers().any(|(pool, _)| pool == "failing"));
        Ok(())
    }

    #[tokio::test]
    async fn unavailable_demand_does_not_block_unrelated_fixed_minimum() -> Result<()> {
        let healthy = pool("healthy", "owner/healthy", 100, 1, false);
        let failing = pool("failing", "owner/failing", 100, 2, true);
        let mut fixture = Fixture::new(1_000);
        fixture.bad_demand = Some(failing.target.clone());
        let plan = fixture.manager(vec![healthy, failing]).plan().await?;
        assert_eq!(plan.create[0].pool, "healthy");
        assert!(plan.blockers().any(|(pool, _)| pool == "failing"));
        Ok(())
    }

    #[tokio::test]
    async fn incompatible_live_runner_labels_are_not_idle_capacity() -> Result<()> {
        let pool = pool("main", "owner/main", 100, 2, true);
        let mut fixture = Fixture::new(1_000);
        fixture.add_worker(&pool, &["self-hosted", "different-label"], true, false);
        fixture.add_job(&pool.target);
        let plan = fixture.manager(vec![pool]).plan().await?;
        assert_eq!(plan.input.pools[0].queued, 1);
        assert_eq!(plan.create.len(), 1);
        assert!(!plan.minimums_online);
        Ok(())
    }

    #[tokio::test]
    async fn overlapping_pools_place_demand_on_the_only_feasible_pool() -> Result<()> {
        let expensive = pool("expensive", "owner/main", 1_500, 2, true);
        let affordable = pool("affordable", "owner/main", 500, 2, true);
        let mut fixture = Fixture::new(2_500);
        fixture.add_worker(&expensive, &["self-hosted", "ci"], true, true);
        fixture.add_worker(&affordable, &["self-hosted", "ci"], true, true);
        fixture.add_job(&expensive.target);
        let plan = fixture.manager(vec![expensive, affordable]).plan().await?;
        assert_eq!(
            plan.create.first().map(|placement| placement.pool.as_str()),
            Some("affordable")
        );
        Ok(())
    }

    #[tokio::test]
    async fn live_label_drift_reports_a_blocker_below_maximum_without_replacing_a_worker()
    -> Result<()> {
        let pool = pool("linux", "example/project", 1000, 2, false);
        let mut fixture = Fixture::new(3000);
        fixture.add_worker(
            &pool,
            &["self-hosted", "linux", "x64", "old-label"],
            true,
            false,
        );
        let plan = fixture.manager(vec![pool]).plan().await?;
        assert!(plan.create.is_empty());
        assert!(!plan.minimums_online);
        assert!(
            plan.blockers()
                .any(|(_, reason)| reason.contains("missing configured runner labels"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn offline_container_at_maximum_reports_an_actionable_blocker() -> Result<()> {
        let pool = pool("stuck", "owner/main", 100, 1, false);
        let mut fixture = Fixture::new(1_000);
        fixture.add_worker(&pool, &["self-hosted", "ci"], false, false);
        let plan = fixture.manager(vec![pool]).plan().await?;
        assert!(!plan.minimums_online);
        assert!(plan.create.is_empty());
        assert!(
            !plan.blocked.is_empty(),
            "unhealthy fixed-size pool has no diagnostic"
        );
        Ok(())
    }

    #[tokio::test]
    async fn dry_run_preserves_external_state_and_deduplicates_jobs() -> Result<()> {
        let pool = pool("main", "owner/main", 100, 3, true);
        let mut fixture = Fixture::new(1_000);
        fixture.add_worker(&pool, &["SELF-HOSTED", "Linux", "X64", "CI"], true, false);
        fixture.add_job(&pool.target);
        fixture.jobs.push(fixture.jobs[0].clone());
        let mut manager = fixture.manager(vec![pool]);
        let temp = tempfile::tempdir()?;
        manager.config.state.directory = temp.path().join("manager-state");

        let plan = manager.plan().await?;
        assert!(plan.create.is_empty());
        assert_eq!(plan.input.pools[0].queued, 0);
        assert!(plan.minimums_online);
        assert!(!manager.config.state.directory.exists());
        Ok(())
    }
}
