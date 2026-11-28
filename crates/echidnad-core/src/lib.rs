use std::{fmt, path::PathBuf};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use secrecy::SecretString;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const WORKER_SPEC_PATH: &str = "/run/echidnad/worker.toml";
pub const REGISTRATION_TOKEN_PATH: &str = "/run/echidnad/registration-token";
pub const WORKER_STATE_DIR: &str = "/var/lib/echidnad";

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct GitHubTarget(String);

impl GitHubTarget {
    pub fn parse(target: &str) -> Result<Self> {
        let (owner, repository) = target
            .split_once('/')
            .map_or((target, None), |(owner, repository)| {
                (owner, Some(repository))
            });
        ensure!(
            !owner.is_empty()
                && owner
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-'),
            "invalid GitHub owner; expected owner or owner/repository"
        );
        if let Some(repository) = repository {
            ensure!(
                !repository.is_empty()
                    && repository != "."
                    && repository != ".."
                    && repository
                        .bytes()
                        .all(|c| { c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_') }),
                "invalid GitHub repository name; expected owner/repository"
            );
        }
        Ok(Self(target.to_ascii_lowercase()))
    }

    pub fn owner(&self) -> &str {
        self.0.split_once('/').map_or(&self.0, |(owner, _)| owner)
    }

    pub fn repository(&self) -> Option<&str> {
        self.0.split_once('/').map(|(_, repository)| repository)
    }

    pub fn web_url(&self) -> String {
        format!("https://github.com/{self}")
    }
}

impl fmt::Display for GitHubTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl TryFrom<String> for GitHubTarget {
    type Error = anyhow::Error;

    fn try_from(target: String) -> Result<Self> {
        Self::parse(&target)
    }
}

impl From<GitHubTarget> for String {
    fn from(target: GitHubTarget) -> Self {
        target.0
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Lifecycle {
    #[default]
    Ephemeral,
    Persistent,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Architecture {
    Amd64,
    Arm64,
}

impl Architecture {
    pub fn github_label(self) -> &'static str {
        match self {
            Self::Amd64 => "x64",
            Self::Arm64 => "arm64",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerSpec {
    pub name: String,
    pub target: GitHubTarget,
    pub labels: Vec<String>,
    pub lifecycle: Lifecycle,
    pub state_dir: PathBuf,
    pub registration_token_file: PathBuf,
}

/// Executes a worker specification inside its assigned isolation boundary.
#[async_trait]
pub trait ExecutionBackend: Send + Sync {
    async fn run(&self, spec: WorkerSpec, shutdown: CancellationToken) -> Result<()>;
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
}

impl Resources {
    pub fn saturating_sub(self, other: Self) -> Self {
        Self {
            cpu_millis: self.cpu_millis.saturating_sub(other.cpu_millis),
            memory_bytes: self.memory_bytes.saturating_sub(other.memory_bytes),
        }
    }

    pub fn saturating_add(self, other: Self) -> Self {
        Self {
            cpu_millis: self.cpu_millis.saturating_add(other.cpu_millis),
            memory_bytes: self.memory_bytes.saturating_add(other.memory_bytes),
        }
    }

    pub fn component_min(self, other: Self) -> Self {
        Self {
            cpu_millis: self.cpu_millis.min(other.cpu_millis),
            memory_bytes: self.memory_bytes.min(other.memory_bytes),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct PoolDemand {
    pub pool: String,
    pub labels: Vec<String>,
    pub minimum: u32,
    pub maximum: u32,
    pub existing: u32,
    pub resources: Resources,
    pub queued: u32,
}

#[derive(Clone, Debug, Serialize)]
pub struct SchedulingInput {
    pub pools: Vec<PoolDemand>,
    pub available: Resources,
    pub remaining_workers: u32,
}

#[derive(Clone, Debug, Serialize)]
pub struct Placement {
    pub pool: String,
    pub reason: String,
}

pub trait SchedulingBackend: Send + Sync {
    fn plan(&self, input: &SchedulingInput) -> Result<Vec<Placement>>;
}

/// Validates a credential-free container image reference before it is used or displayed.
pub fn validate_image_reference(reference: &str) -> Result<()> {
    let repository = reference
        .split_once('@')
        .map_or(reference, |(repository, _)| repository);
    ensure!(
        !repository.is_empty()
            && !repository.starts_with('-')
            && !repository.contains("://")
            && !repository
                .split('/')
                .any(|part| matches!(part, "" | "." | ".."))
            && repository
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-:[]/".contains(&byte)),
        "Worker image must be a Docker image reference"
    );
    if let Some((_, digest)) = reference.split_once('@') {
        let (algorithm, hash) = digest
            .split_once(':')
            .context("Invalid worker image digest")?;
        ensure!(
            !algorithm.is_empty()
                && algorithm
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._-+".contains(&byte))
                && !hash.is_empty()
                && hash.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "Invalid worker image digest"
        );
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub struct WorkerRequest {
    pub pool: String,
    pub spec: WorkerSpec,
    pub image: String,
    pub architecture: Architecture,
    pub resources: Resources,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerPhase {
    Running,
    Created,
    Exited,
}

#[derive(Clone, Debug, Serialize)]
pub struct ManagedWorker {
    pub id: String,
    pub name: String,
    pub pool: String,
    pub target: GitHubTarget,
    pub phase: WorkerPhase,
    pub resources: Resources,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct HostCapacity {
    pub architecture: Architecture,
    pub total: Resources,
    pub free_memory_bytes: Option<u64>,
    pub free_disk_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerImageStatus {
    Ready,
    Missing,
}

#[async_trait]
pub trait ProvisioningBackend: Send + Sync {
    async fn host_capacity(&self) -> Result<HostCapacity>;
    async fn workers(&self) -> Result<Vec<ManagedWorker>>;
    async fn create(&self, request: &WorkerRequest, token: &str) -> Result<ManagedWorker>;
    async fn remove_inactive(&self, worker: &ManagedWorker) -> Result<()>;
    async fn image_ready(&self, image: &str, architecture: Architecture) -> Result<()>;

    /// Inspect the worker image without downloading it.
    async fn worker_image_status(
        &self,
        image: &str,
        architecture: Architecture,
    ) -> Result<WorkerImageStatus> {
        self.image_ready(image, architecture).await?;
        Ok(WorkerImageStatus::Ready)
    }

    /// Make the image ready immediately before provisioning.
    async fn prepare_worker_image(&self, image: &str, architecture: Architecture) -> Result<()> {
        self.image_ready(image, architecture).await
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct RunnerRecord {
    pub id: u64,
    pub name: String,
    pub online: bool,
    pub busy: bool,
    pub labels: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct QueuedJob {
    pub id: u64,
    pub target: GitHubTarget,
    pub labels: Vec<String>,
}

#[async_trait]
pub trait GitHubRunners: Send + Sync {
    async fn runners(&self, target: &GitHubTarget) -> Result<Vec<RunnerRecord>>;
    async fn delete_runner(&self, target: &GitHubTarget, id: u64) -> Result<()>;
}

/// Issues a bootstrap credential scoped to the worker's GitHub target.
#[async_trait]
pub trait RunnerRegistrationAuth: Send + Sync {
    async fn registration_token(&self, target: &GitHubTarget) -> Result<SecretString>;
}

#[async_trait]
pub trait DemandDiscovery: Send + Sync {
    async fn queued_jobs(&self, target: &GitHubTarget) -> Result<Vec<QueuedJob>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_github_targets() {
        let target = GitHubTarget::parse("The-Org/My.Repo").unwrap();
        assert_eq!(target.owner(), "the-org");
        assert_eq!(target.repository(), Some("my.repo"));
        assert_eq!(target.web_url(), "https://github.com/the-org/my.repo");
        assert_eq!(GitHubTarget::parse("Org").unwrap().repository(), None);
    }

    #[test]
    fn rejects_invalid_github_targets() {
        for input in [
            "",
            "/repo",
            "owner/",
            "owner/..",
            "owner/repo/extra",
            "owner/a?b",
        ] {
            assert!(GitHubTarget::parse(input).is_err(), "{input}");
        }
    }
}
