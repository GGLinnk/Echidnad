//! Source ingestion and precedence. Policy validation runs on the resulting schema.

use std::{collections::BTreeMap, env, fs, net::SocketAddr, path::PathBuf};

use anyhow::{Context, Result, bail, ensure};
use clap::{ArgMatches, Args, Command, FromArgMatches, parser::ValueSource};
use echidnad_core::GitHubTarget;

use super::schema::{BootstrapPolicy, Config};

fn parse_bootstrap_policy(value: &str) -> Result<BootstrapPolicy> {
    match value {
        "trusted-persistent" => Ok(BootstrapPolicy::TrustedPersistent),
        _ => bail!("expected trusted-persistent"),
    }
}

#[derive(Args, Debug, Default)]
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
    #[arg(long, env = "ECHIDNAD_BOOTSTRAP_TARGET", global = true, value_parser = GitHubTarget::parse)]
    bootstrap_target: Option<GitHubTarget>,
    #[arg(long, env = "ECHIDNAD_BOOTSTRAP_POLICY", global = true, value_parser = parse_bootstrap_policy)]
    bootstrap_policy: Option<BootstrapPolicy>,
    #[arg(long, env = "ECHIDNAD_BOOTSTRAP_WORKER_IMAGE", global = true)]
    bootstrap_worker_image: Option<String>,
    #[arg(long = "set", global = true, value_name = "KEY=TOML_VALUE")]
    overrides: Vec<String>,
}

impl ConfigArgs {
    pub fn load(&self, matches: &ArgMatches) -> Result<Config> {
        let mut config = self.resolve_process_sources(matches)?;
        config.apply_bootstrap()?;
        config.validate()?;
        ensure!(
            cfg!(all(
                feature = "runnerd",
                feature = "docker",
                feature = "github"
            )),
            "manager requires the runnerd, docker and github Cargo features"
        );
        Ok(config)
    }

    pub fn health_bind(&self, matches: &ArgMatches) -> Result<SocketAddr> {
        Ok(self.resolve_process_sources(matches)?.api.bind)
    }

    fn resolve_process_sources(&self, matches: &ArgMatches) -> Result<Config> {
        // Parse environment defaults independently. Clap normally returns only
        // its winning argument value, so a CLI replacement could hide an ENV
        // array that another ENV setting needs to patch before CLI precedence.
        let command = Self::augment_args(Command::new("echidnad-configuration"));
        let environment_matches = command.try_get_matches_from(["echidnad-configuration"])?;
        let environment_args = Self::from_arg_matches(&environment_matches)?;
        self.resolve(matches, &environment_args, environment_overrides()?)
    }

    pub(super) fn resolve(
        &self,
        matches: &ArgMatches,
        environment_args: &Self,
        environment: BTreeMap<String, toml::Value>,
    ) -> Result<Config> {
        let cli_config = at_source(
            self.config.as_ref(),
            matches.value_source("config") == Some(ValueSource::CommandLine),
        );
        let path = match cli_config.or(environment_args.config.as_ref()) {
            Some(path) => Some(path.clone()),
            None => discover()?,
        };
        let mut config = match path {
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
        environment_args.apply_direct(&mut config, |_| true)?;
        config = apply_overrides(config, environment)?;
        self.apply_direct(&mut config, |argument| {
            matches.value_source(argument) == Some(ValueSource::CommandLine)
        })?;
        apply_overrides(
            config,
            self.overrides
                .iter()
                .map(|value| {
                    let (key, value) = value
                        .split_once('=')
                        .context("--set expects KEY=TOML_VALUE")?;
                    let table: toml::Table = toml::from_str(&format!("value = {value}"))
                        .map_err(|_| anyhow::anyhow!("--set values must be TOML literals"))?;
                    ensure!(table.len() == 1, "--set expects one TOML value");
                    Ok((key.to_owned(), table["value"].clone()))
                })
                .collect::<Result<Vec<_>>>()?,
        )
    }

    fn apply_direct(&self, config: &mut Config, selected: impl Fn(&str) -> bool) -> Result<()> {
        if let Some(path) = at_source(
            self.github_token_file.as_ref(),
            selected("github_token_file"),
        ) {
            config.github.token_file = path.clone();
        }
        if let Some(path) = at_source(self.api_token_file.as_ref(), selected("api_token_file")) {
            config.api.token_file = Some(path.clone());
        }
        if let Some(bind) = self.api_bind.filter(|_| selected("api_bind")) {
            config.api.bind = bind;
        }
        if let Some(path) = at_source(self.docker_socket.as_ref(), selected("docker_socket")) {
            config.docker.socket = path.clone();
        }
        if let Some(instance) =
            at_source(self.docker_instance.as_ref(), selected("docker_instance"))
        {
            config.docker.instance = instance.clone();
        }
        if let Some(path) = at_source(self.state_directory.as_ref(), selected("state_directory")) {
            config.state.directory = path.clone();
        }
        if let Some(value) = at_source(self.pools.as_ref(), selected("pools")) {
            config.pools = serde_json::from_str(value)
                .map_err(|_| anyhow::anyhow!("--pools expects a JSON array of pool objects"))?;
        }
        if let Some(value) = at_source(self.limits.as_ref(), selected("limits")) {
            config.limits = serde_json::from_str(value).map_err(|_| {
                anyhow::anyhow!("--limits expects a JSON object of resource limits")
            })?;
        }
        if let Some(target) = self
            .bootstrap_target
            .as_ref()
            .filter(|_| selected("bootstrap_target"))
        {
            config.bootstrap.target = Some(target.clone());
        }
        if let Some(policy) = self
            .bootstrap_policy
            .filter(|_| selected("bootstrap_policy"))
        {
            config.bootstrap.policy = Some(policy);
        }
        if let Some(image) = at_source(
            self.bootstrap_worker_image.as_ref(),
            selected("bootstrap_worker_image"),
        ) {
            config.bootstrap.worker_image = Some(image.clone());
        }
        Ok(())
    }
}

fn at_source<T>(value: Option<&T>, selected: bool) -> Option<&T> {
    value.filter(|_| selected)
}

fn environment_overrides() -> Result<BTreeMap<String, toml::Value>> {
    match env::var("ECHIDNAD_OVERRIDES") {
        Ok(value) => serde_json::from_str(&value).map_err(|_| {
            anyhow::anyhow!("ECHIDNAD_OVERRIDES expects a JSON object mapping keys to values")
        }),
        Err(env::VarError::NotPresent) => Ok(BTreeMap::new()),
        Err(env::VarError::NotUnicode(_)) => bail!("ECHIDNAD_OVERRIDES must contain UTF-8"),
    }
}

fn apply_overrides(
    config: Config,
    overrides: impl IntoIterator<Item = (String, toml::Value)>,
) -> Result<Config> {
    let mut overrides = overrides.into_iter().peekable();
    if overrides.peek().is_none() {
        return Ok(config);
    }
    let mut value = toml::Value::try_from(config).context("encoding configuration schema")?;
    for (key, replacement) in overrides {
        let segments: Vec<_> = key.split('.').collect();
        ensure!(
            segments.iter().all(|segment| {
                !segment.is_empty()
                    && segment.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'
                    })
            }),
            "override keys must be dotted configuration paths"
        );
        let (leaf, parents) = segments.split_last().context("empty override key")?;
        let mut parent = &mut value;
        for segment in parents {
            parent = match parent {
                toml::Value::Table(table) => table.get_mut(*segment),
                toml::Value::Array(array) => {
                    segment.parse::<usize>().ok().and_then(|i| array.get_mut(i))
                }
                _ => None,
            }
            .context("override path has no matching object or array index")?;
        }
        match parent {
            toml::Value::Table(table) => {
                table.insert((*leaf).into(), replacement);
            }
            toml::Value::Array(array) => {
                let index = leaf
                    .parse::<usize>()
                    .context("override array index is invalid")?;
                *array
                    .get_mut(index)
                    .context("override array index is out of range")? = replacement;
            }
            _ => bail!("override target must be a configuration key or array index"),
        }
    }
    value.try_into().map_err(|_| {
        anyhow::anyhow!("configuration override contains an unknown key or an invalid value")
    })
}

fn discover() -> Result<Option<PathBuf>> {
    let user_config = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")));
    for path in [
        Some(PathBuf::from("echidnad.toml")),
        user_config.map(|path| path.join("echidnad/echidnad.toml")),
        Some(PathBuf::from("/etc/echidnad/echidnad.toml")),
    ]
    .into_iter()
    .flatten()
    {
        if path
            .try_exists()
            .with_context(|| format!("checking configuration location {}", path.display()))?
        {
            return Ok(Some(path));
        }
    }
    Ok(None)
}
