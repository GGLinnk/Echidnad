use std::{
    collections::HashSet,
    env, fs,
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use echidnad_core::{Architecture, GitHubTarget, Lifecycle, Resources};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};

#[derive(Args, Debug)]
pub struct ConfigArgs {
    #[arg(long, env = "ECHIDNAD_CONFIG", global = true)]
    pub config: Option<PathBuf>,
    #[arg(long, env = "ECHIDNAD_GITHUB_TOKEN_FILE", global = true)]
    github_token_file: Option<PathBuf>,
    #[arg(long, env = "ECHIDNAD_API_TOKEN_FILE", global = true)]
    api_token_file: Option<PathBuf>,
    #[arg(long, env = "ECHIDNAD_API_BIND", global = true)]
    api_bind: Option<SocketAddr>,
    #[arg(long, env = "ECHIDNAD_DOCKER_SOCKET", global = true)]
    docker_socket: Option<PathBuf>,
    #[arg(long, env = "ECHIDNAD_DOCKER_INSTANCE", global = true)]
    docker_instance: Option<String>,
    #[arg(long, env = "ECHIDNAD_STATE_DIRECTORY", global = true)]
    state_directory: Option<PathBuf>,
    #[arg(long, env = "ECHIDNAD_POOLS", global = true)]
    pools: Option<String>,
    #[arg(long, env = "ECHIDNAD_LIMITS", global = true)]
    limits: Option<String>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub github: GitHubConfig,
    pub api: ApiConfig,
    pub docker: DockerConfig,
    pub state: StateConfig,
    pub limits: Limits,
    pub pools: Vec<Pool>,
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
    pub token_file: PathBuf,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            bind: (Ipv4Addr::LOCALHOST, 8787).into(),
            token_file: "/run/secrets/management_token".into(),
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

impl ConfigArgs {
    pub fn load(&self) -> Result<Config> {
        let mut config = match self.config.clone().or_else(discover) {
            Some(path) => {
                let source = fs::read_to_string(&path)
                    .with_context(|| format!("reading configuration {}", path.display()))?;
                toml::from_str(&source).map_err(|error| {
                    let location = error.span().map_or_else(String::new, |span| {
                        let line = source.as_bytes()[..span.start.min(source.len())]
                            .iter()
                            .filter(|&&byte| byte == b'\n')
                            .count()
                            + 1;
                        format!(" near line {line}")
                    });
                    anyhow::anyhow!("invalid configuration in {}{location}", path.display())
                })?
            }
            None => Config::default(),
        };
        if let Some(path) = &self.github_token_file {
            config.github.token_file = path.clone();
        }
        if let Some(path) = &self.api_token_file {
            config.api.token_file = path.clone();
        }
        if let Some(bind) = self.api_bind {
            config.api.bind = bind;
        }
        if let Some(path) = &self.docker_socket {
            config.docker.socket = path.clone();
        }
        if let Some(instance) = &self.docker_instance {
            config.docker.instance = instance.clone();
        }
        if let Some(path) = &self.state_directory {
            config.state.directory = path.clone();
        }
        if let Some(value) = &self.pools {
            config.pools = serde_json::from_str(value)
                .map_err(|_| anyhow::anyhow!("--pools expects a JSON array of pool objects"))?;
        }
        if let Some(value) = &self.limits {
            config.limits = serde_json::from_str(value).map_err(|_| {
                anyhow::anyhow!("--limits expects a JSON object of resource limits")
            })?;
        }
        config.validate()?;
        Ok(config)
    }
}

fn discover() -> Option<PathBuf> {
    let user_config = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")));
    [
        Some(PathBuf::from("echidnad.toml")),
        user_config.map(|path| path.join("echidnad/echidnad.toml")),
        Some(PathBuf::from("/etc/echidnad/echidnad.toml")),
    ]
    .into_iter()
    .flatten()
    .find(|path| path.exists())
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
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.pools.is_empty(),
            "no runner pools configured; use echidnad setup or supply pools"
        );
        ensure!(
            cfg!(all(
                feature = "runnerd",
                feature = "docker",
                feature = "github"
            )),
            "manager requires the runnerd, docker and github Cargo features"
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
                && !self.api.token_file.as_os_str().is_empty(),
            "state and credential paths cannot be empty"
        );
        ensure!(
            self.github.token_file != self.api.token_file,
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

    pub fn management_token(&self, github: &SecretString) -> Result<SecretString> {
        let management = read_secret_file(&self.api.token_file)?;
        ensure!(
            management.expose_secret().len() >= 32,
            "management token needs at least 32 bytes"
        );
        ensure!(
            management.expose_secret() != github.expose_secret(),
            "GitHub and management credentials must be distinct"
        );
        Ok(management)
    }

    pub fn write_new(&self, path: &Path) -> Result<()> {
        let data = toml::to_string_pretty(self).context("serializing setup configuration")?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        file.write_all(data.as_bytes())?;
        file.as_file().sync_all()?;
        file.persist_noclobber(path)
            .with_context(|| format!("creating {}", path.display()))?;
        Ok(())
    }
}

pub fn builtin_label(label: &str) -> bool {
    matches!(label, "self-hosted" | "linux" | "x64" | "arm64")
}

pub fn read_secret_file(path: &Path) -> Result<SecretString> {
    let mut text = String::new();
    fs::File::open(path)
        .with_context(|| format!("opening credential file {}", path.display()))?
        .take(65_537)
        .read_to_string(&mut text)
        .context("credential is not readable UTF-8")?;
    let trimmed = text.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty()
        || text.len() > 65_536
        || !trimmed.bytes().all(|byte| byte.is_ascii_graphic())
    {
        bail!(
            "credential file {} must contain one nonempty printable ASCII token",
            path.display()
        );
    }
    text.truncate(trimmed.len());
    Ok(SecretString::from(text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        config: ConfigArgs,
    }

    #[test]
    #[cfg(all(feature = "runnerd", feature = "docker", feature = "github"))]
    fn cli_overrides_file_and_requires_explicit_persistent_policy() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("config.toml");
        fs::write(
            &path,
            r#"
[docker]
instance = "from-file"

[[pools]]
name = "unit"
target = "Owner/Repo"
trust = "trusted"
"#,
        )
        .unwrap();
        let cli = TestCli::parse_from([
            "test",
            "--config",
            path.to_str().unwrap(),
            "--docker-instance",
            "from-cli",
        ]);
        assert!(
            cli.config
                .load()
                .unwrap_err()
                .to_string()
                .contains("ephemeral")
        );
        let source = fs::read_to_string(&path).unwrap();
        fs::write(path, source + "lifecycle = \"persistent\"\n").unwrap();
        let config = cli.config.load().unwrap();
        assert_eq!(config.docker.instance, "from-cli");
        assert_eq!(config.pools[0].target.to_string(), "owner/repo");
    }

    #[test]
    fn identifiers_cannot_escape_the_owned_resource_namespace() {
        assert!(valid_identifier("pool-01"));
        for invalid in ["", "-pool", "Pool", "pool/other", "pool.name", "pool_1"] {
            assert!(!valid_identifier(invalid));
        }
    }
}
