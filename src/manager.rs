use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use echidnad_core::{
    Architecture, DemandDiscovery, GitHubRunners, GitHubTarget, HostCapacity, ManagedWorker,
    Placement, ProvisioningBackend, REGISTRATION_TOKEN_PATH, Resources, RunnerRecord,
    SchedulingBackend, SchedulingInput, WORKER_STATE_DIR, WorkerPhase, WorkerRequest, WorkerSpec,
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
    blocked: Vec<Decision>,
    unmatched_jobs: u32,
    minimums_online: bool,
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
    pub fn succeeded(&self) -> bool {
        self.errors.is_empty() && self.plan.blocked.is_empty() && self.plan.minimums_online
    }
}

impl Manager {
    #[cfg(all(feature = "docker", feature = "github", feature = "runnerd"))]
    pub fn new(
        config: Config,
        docker: Arc<dyn ProvisioningBackend>,
        github: Arc<dyn GitHubRunners>,
        demand: Arc<dyn DemandDiscovery>,
        scheduler: Arc<dyn SchedulingBackend>,
    ) -> Self {
        Self {
            config,
            docker,
            github,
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
        let mut runner_records = HashMap::<GitHubTarget, Vec<RunnerRecord>>::new();
        let mut jobs = Vec::new();
        let mut polled_targets = HashSet::new();
        let mut idle_slots = Vec::new();
        let mut minimums_online = true;
        for pool in &self.config.pools {
            let pool_workers = workers.iter().filter(|worker| worker.pool == pool.name);
            let mut existing = 0_u32;
            let mut unresolved = false;
            let mut pool_idle = 0_u32;
            let mut online = 0_u32;
            let architecture = pool.architecture.unwrap_or(host.architecture);
            if !runner_records.contains_key(&pool.target) {
                let records = self
                    .github
                    .runners(&pool.target)
                    .await
                    .with_context(|| format!("listing GitHub runners for {}", pool.target))?;
                runner_records.insert(pool.target.clone(), records);
            }
            let records = &runner_records[&pool.target];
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
                    online += 1;
                    if !record.busy {
                        pool_idle += 1;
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
            if let Err(error) = self
                .docker
                .image_ready(&pool.worker_image, architecture)
                .await
            {
                blocked.push(Decision {
                    pool: pool.name.clone(),
                    reason: "worker image unavailable or incompatible; pre-pull a supported image and run doctor".into(),
                });
                tracing::warn!(pool = %pool.name, %error, "worker image check failed");
                continue;
            }
            if pool.autoscale && polled_targets.insert(pool.target.clone()) {
                jobs.extend(
                    self.demand
                        .queued_jobs(&pool.target)
                        .await
                        .with_context(|| format!("discovering queued jobs for {}", pool.target))?,
                );
            }
            pools.push(echidnad_core::PoolDemand {
                pool: pool.name.clone(),
                labels: pool_labels(pool, architecture),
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
                    && job.labels.iter().all(|label| {
                        pools[index]
                            .labels
                            .iter()
                            .any(|available| label.eq_ignore_ascii_case(available))
                    })
            };
            let idle = (0..pools.len()).find(|&index| eligible(index) && idle_slots[index].1 > 0);
            if let Some(index) = idle {
                idle_slots[index].1 -= 1;
                continue;
            }
            let placement = (0..pools.len()).find(|&index| {
                eligible(index)
                    && pools[index].queued
                        < pools[index].maximum.saturating_sub(pools[index].existing)
            });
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
        Ok(Plan {
            host,
            workers,
            input,
            create,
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
        let token = self
            .github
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

    #[cfg(all(feature = "docker", feature = "github", feature = "runnerd"))]
    #[tokio::test]
    async fn dry_run_preserves_external_state_and_excludes_offline_idle_capacity() -> Result<()> {
        use std::path::Path;

        use crate::config::{Trust, worker_resources};
        use async_trait::async_trait;
        use echidnad_core::QueuedJob;
        use secrecy::SecretString;

        struct Fixture {
            target: GitHubTarget,
        }

        #[async_trait]
        impl ProvisioningBackend for Fixture {
            async fn host_capacity(&self) -> Result<HostCapacity> {
                Ok(HostCapacity {
                    architecture: Architecture::Amd64,
                    total: Resources {
                        cpu_millis: 4_000,
                        memory_bytes: 4_294_967_296,
                    },
                    free_memory_bytes: None,
                    free_disk_bytes: None,
                })
            }

            async fn workers(&self) -> Result<Vec<ManagedWorker>> {
                Ok(vec![ManagedWorker {
                    id: "worker-id".into(),
                    name: "echidnad-fixture".into(),
                    pool: "main".into(),
                    target: self.target.clone(),
                    phase: WorkerPhase::Running,
                    resources: worker_resources(),
                }])
            }

            async fn create(&self, _: &WorkerRequest, _: &str) -> Result<ManagedWorker> {
                panic!("dry-run must not create workers");
            }

            async fn remove_inactive(&self, _: &ManagedWorker) -> Result<()> {
                panic!("dry-run must not remove workers");
            }

            async fn image_ready(&self, _: &str, _: Architecture) -> Result<()> {
                Ok(())
            }
        }

        #[async_trait]
        impl GitHubRunners for Fixture {
            async fn runners(&self, _: &GitHubTarget) -> Result<Vec<RunnerRecord>> {
                Ok(vec![RunnerRecord {
                    id: 1,
                    name: "echidnad-fixture".into(),
                    online: false,
                    busy: false,
                    labels: vec!["test".into()],
                }])
            }

            async fn registration_token(&self, _: &GitHubTarget) -> Result<SecretString> {
                panic!("dry-run must not mint credentials");
            }

            async fn delete_runner(&self, _: &GitHubTarget, _: u64) -> Result<()> {
                panic!("dry-run must not delete GitHub runners");
            }
        }

        #[async_trait]
        impl DemandDiscovery for Fixture {
            async fn queued_jobs(&self, _: &GitHubTarget) -> Result<Vec<QueuedJob>> {
                let job = QueuedJob {
                    id: 2,
                    target: self.target.clone(),
                    labels: vec!["SELF-HOSTED".into(), "test".into()],
                };
                Ok(vec![job.clone(), job])
            }
        }

        let target = GitHubTarget::parse("org/private")?;
        let mut config = Config::default();
        let temp = tempfile::tempdir()?;
        config.state.directory = temp.path().join(Path::new("never-created"));
        config.pools.push(Pool {
            name: "main".into(),
            target: target.clone(),
            labels: vec!["test".into()],
            lifecycle: echidnad_core::Lifecycle::Persistent,
            trust: Trust::Trusted,
            minimum: 1,
            maximum: 2,
            autoscale: true,
            worker_image: crate::config::worker_image(),
            architecture: None,
            resources: worker_resources(),
        });
        config.validate()?;
        let fixture = Arc::new(Fixture { target });
        let manager = Manager::new(
            config,
            fixture.clone(),
            fixture.clone(),
            fixture,
            Arc::new(echidnad_runnerd::RunnerdScheduler),
        );
        let plan = manager.plan().await?;
        assert_eq!(plan.create.len(), 1);
        assert_eq!(plan.input.pools[0].queued, 1);
        assert!(!plan.minimums_online);
        assert!(!manager.config.state.directory.exists());
        Ok(())
    }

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
