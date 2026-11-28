//! Typed configuration and policy validation shared by every configuration source.

use std::{
    collections::HashSet,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
};

use anyhow::{Context, Result, ensure};
use echidnad_core::{Architecture, GitHubTarget, Lifecycle, Resources};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub github: GitHubConfig,
    pub api: ApiConfig,
    pub docker: DockerConfig,
    pub state: StateConfig,
    pub limits: Limits,
    pub pools: Vec<Pool>,
    pub bootstrap: BootstrapConfig,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BootstrapConfig {
    pub target: Option<GitHubTarget>,
    pub policy: Option<BootstrapPolicy>,
    pub worker_image: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum BootstrapPolicy {
    TrustedPersistent,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct GitHubConfig {
    pub token_file: PathBuf,
}

impl Default for GitHubConfig {
    fn default() -> Self {
        Self {
            token_file: "/run/secrets/github_token".into(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApiConfig {
    pub bind: SocketAddr,
    pub token_file: Option<PathBuf>,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            bind: (Ipv4Addr::LOCALHOST, 8787).into(),
            token_file: None,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct DockerConfig {
    pub socket: PathBuf,
    pub instance: String,
}

impl Default for DockerConfig {
    fn default() -> Self {
        Self {
            socket: "/var/run/docker.sock".into(),
            instance: "echidnad".into(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct StateConfig {
    pub directory: PathBuf,
}

impl Default for StateConfig {
    fn default() -> Self {
        Self {
            directory: "/var/lib/echidnad".into(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub maximum_workers: u32,
    pub maximum_starts_per_cycle: u32,
    pub maximum_registration_attempts: u32,
    pub reconcile_seconds: u64,
    pub cooldown_seconds: u64,
    pub minimum_free_memory_bytes: u64,
    pub minimum_free_disk_bytes: u64,
    pub maximum_reserved: Resources,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            maximum_workers: 8,
            maximum_starts_per_cycle: 1,
            maximum_registration_attempts: 3,
            reconcile_seconds: 60,
            cooldown_seconds: 300,
            minimum_free_memory_bytes: 0,
            minimum_free_disk_bytes: 0,
            maximum_reserved: Resources {
                cpu_millis: 8_000,
                memory_bytes: 8 * 1024 * 1024 * 1024,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Trust {
    #[default]
    Untrusted,
    Trusted,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Pool {
    pub name: String,
    pub target: GitHubTarget,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub lifecycle: Lifecycle,
    #[serde(default)]
    pub trust: Trust,
    #[serde(default = "one")]
    pub minimum: u32,
    #[serde(default = "one")]
    pub maximum: u32,
    #[serde(default)]
    pub autoscale: bool,
    #[serde(default = "worker_image")]
    pub worker_image: String,
    pub architecture: Option<Architecture>,
    #[serde(default = "worker_resources")]
    pub resources: Resources,
}

fn one() -> u32 {
    1
}

pub fn worker_image() -> String {
    format!(
        "ghcr.io/gglinnk/echidnad-worker:{}",
        env!("CARGO_PKG_VERSION")
    )
}

pub fn worker_resources() -> Resources {
    Resources {
        cpu_millis: 1_000,
        memory_bytes: 1024 * 1024 * 1024,
    }
}

pub fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 24
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

impl Config {
    pub(super) fn apply_bootstrap(&mut self) -> Result<()> {
        let Some(target) = &self.bootstrap.target else {
            return Ok(());
        };
        if !self.pools.is_empty() {
            return Ok(());
        }

        let BootstrapPolicy::TrustedPersistent = self.bootstrap.policy.context(
            "Chimera requires explicit consent for persistent, trusted workflows; set bootstrap.policy to trusted-persistent",
        )?;
        let autoscale = target.repository().is_some();
        self.pools.push(Pool {
            name: "github".into(),
            target: target.clone(),
            labels: vec!["echidnad".into()],
            lifecycle: Lifecycle::Persistent,
            trust: Trust::Trusted,
            minimum: 1,
            maximum: if autoscale { 2 } else { 1 },
            autoscale,
            worker_image: self
                .bootstrap
                .worker_image
                .clone()
                .unwrap_or_else(worker_image),
            architecture: None,
            resources: worker_resources(),
        });
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.pools.is_empty(),
            "no runner pools configured; use echidnad setup, supply pools, or set ECHIDNAD_BOOTSTRAP_TARGET"
        );
        ensure!(
            valid_identifier(&self.docker.instance),
            "docker.instance must contain 1–24 lowercase letters, digits or hyphens and start with a letter or digit"
        );
        ensure!(
            self.docker.socket.is_absolute(),
            "docker.socket must be an absolute local Unix socket path"
        );
        ensure!(
            !self.state.directory.as_os_str().is_empty()
                && !self.github.token_file.as_os_str().is_empty()
                && self
                    .api
                    .token_file
                    .as_ref()
                    .is_none_or(|path| !path.as_os_str().is_empty()),
            "state and credential paths cannot be empty"
        );
        ensure!(
            self.api.token_file.as_ref() != Some(&self.github.token_file),
            "GitHub and management credentials must use separate files"
        );
        ensure!(
            self.api.bind.port() > 0,
            "api.bind must specify a nonzero port"
        );
        let limits = &self.limits;
        ensure!(
            (1..=1_000).contains(&limits.maximum_workers),
            "limits.maximum_workers must be between 1 and 1000"
        );
        ensure!(
            (1..=limits.maximum_workers).contains(&limits.maximum_starts_per_cycle),
            "limits.maximum_starts_per_cycle must be positive and fit maximum_workers"
        );
        ensure!(
            (1..=100).contains(&limits.maximum_registration_attempts),
            "limits.maximum_registration_attempts must be between 1 and 100"
        );
        ensure!(
            (10..=86_400).contains(&limits.reconcile_seconds)
                && (10..=86_400).contains(&limits.cooldown_seconds),
            "reconcile and cooldown periods must be between 10 seconds and 24 hours"
        );
        let mut names = HashSet::new();
        let mut total_minimum = 0_u64;
        let mut minimum_reserved_cpu = 0_u128;
        let mut minimum_reserved_memory = 0_u128;
        for pool in &self.pools {
            ensure!(
                valid_identifier(&pool.name) && names.insert(&pool.name),
                "each pool name must be a distinct Docker-safe identifier"
            );
            ensure!(
                pool.lifecycle == Lifecycle::Persistent,
                "pool {} requests strict ephemeral execution, which Chimera does not support; select lifecycle = \"persistent\" explicitly",
                pool.name
            );
            ensure!(
                pool.trust == Trust::Trusted,
                "pool {} requires isolation capable of running untrusted jobs; standalone Docker workers require trust = \"trusted\"",
                pool.name
            );
            ensure!(
                (1..=limits.maximum_workers).contains(&pool.maximum)
                    && (1..=pool.maximum).contains(&pool.minimum),
                "pool {} must satisfy 1 <= minimum <= maximum <= limits.maximum_workers",
                pool.name
            );
            ensure!(
                (10..=i64::MAX as u64 / 1_000_000).contains(&pool.resources.cpu_millis)
                    && (64 * 1024 * 1024..=i64::MAX as u64).contains(&pool.resources.memory_bytes)
                    && pool.resources.cpu_millis <= limits.maximum_reserved.cpu_millis
                    && pool.resources.memory_bytes <= limits.maximum_reserved.memory_bytes,
                "pool {} needs at least 10 millicores, at least 64 MiB of memory, and resources within the reservation budget",
                pool.name
            );
            ensure!(
                !pool.worker_image.is_empty()
                    && !pool.worker_image.starts_with('-')
                    && !pool.worker_image.contains(char::is_whitespace),
                "pool {} requires a Docker image reference",
                pool.name
            );
            let mut labels = HashSet::new();
            for label in &pool.labels {
                ensure!(
                    !label.is_empty()
                        && label.len() <= 100
                        && label == label.trim()
                        && !label.chars().any(char::is_control)
                        && labels.insert(label.to_ascii_lowercase()),
                    "pool {} has an invalid or duplicate runner label",
                    pool.name
                );
            }
            if pool.autoscale {
                ensure!(
                    pool.target.repository().is_some()
                        && labels.iter().any(|label| !builtin_label(label)),
                    "pool {} requires a repository target and a custom label for autoscaling",
                    pool.name
                );
            }
            total_minimum += u64::from(pool.minimum);
            minimum_reserved_cpu +=
                u128::from(pool.resources.cpu_millis) * u128::from(pool.minimum);
            minimum_reserved_memory +=
                u128::from(pool.resources.memory_bytes) * u128::from(pool.minimum);
        }
        ensure!(
            total_minimum <= u64::from(limits.maximum_workers)
                && minimum_reserved_cpu <= u128::from(limits.maximum_reserved.cpu_millis)
                && minimum_reserved_memory <= u128::from(limits.maximum_reserved.memory_bytes),
            "pool minimum capacities exceed the global runner or resource reservation budget"
        );
        Ok(())
    }
}

pub fn builtin_label(label: &str) -> bool {
    matches!(label, "self-hosted" | "linux" | "x64" | "arm64")
}
