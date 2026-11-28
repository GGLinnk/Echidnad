mod schema;
mod sources;
mod storage;

pub use schema::{Config, Pool, Trust, builtin_label, worker_image, worker_resources};
pub use sources::ConfigArgs;
pub use storage::read_secret_file;

#[cfg(test)]
mod tests {
    use super::{schema::BootstrapPolicy, *};
    use anyhow::Result;
    #[cfg(all(feature = "runnerd", feature = "docker", feature = "github"))]
    use clap::{CommandFactory, FromArgMatches, Parser};
    use echidnad_core::{GitHubTarget, Lifecycle};
    use secrecy::SecretString;
    use std::fs;

    #[cfg(all(feature = "runnerd", feature = "docker", feature = "github"))]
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
        let matches = TestCli::command().get_matches_from([
            "test",
            "--config",
            path.to_str().unwrap(),
            "--docker-instance",
            "from-cli",
        ]);
        let cli = TestCli::from_arg_matches(&matches).unwrap();
        assert!(
            cli.config
                .load(&matches)
                .unwrap_err()
                .to_string()
                .contains("ephemeral")
        );
        let source = fs::read_to_string(&path).unwrap();
        fs::write(path, source + "lifecycle = \"persistent\"\n").unwrap();
        let config = cli.config.load(&matches).unwrap();
        assert_eq!(config.docker.instance, "from-cli");
        assert_eq!(config.pools[0].target.to_string(), "owner/repo");
    }

    #[test]
    #[cfg(all(feature = "runnerd", feature = "docker", feature = "github"))]
    fn overlays_update_nested_fields_and_preserve_the_rest_of_the_config() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("echidnad.toml");
        fs::write(
            &path,
            r#"
[limits]
reconcile_seconds = 120
maximum_workers = 5

[[pools]]
name = "test"
target = "owner/repo"
lifecycle = "persistent"
trust = "trusted"
maximum = 2
"#,
        )?;
        let matches = TestCli::command().get_matches_from([
            "test",
            "--config",
            path.to_str().unwrap(),
            "--set",
            "pools.0.maximum=4",
            "--set",
            "limits.reconcile_seconds=75",
            "--api-bind",
            "127.0.0.1:9080",
        ]);
        let cli = TestCli::from_arg_matches(&matches)?;
        let environment = serde_json::from_str(
            r#"{
            "api.bind":"127.0.0.1:9070",
            "limits.reconcile_seconds": 90,
            "pools.0.maximum": 3,
            "pools.0.labels": ["fixture"]
        }"#,
        )?;
        let config = cli
            .config
            .resolve(&matches, &ConfigArgs::default(), environment)?;
        config.validate()?;
        assert_eq!(config.api.bind.port(), 9080);
        assert_eq!(config.pools[0].maximum, 4);
        assert_eq!(config.pools[0].labels, ["fixture"]);
        assert_eq!(config.limits.reconcile_seconds, 75);
        assert_eq!(config.limits.maximum_workers, 5);
        assert_eq!(config.pools[0].target.to_string(), "owner/repo");
        Ok(())
    }

    #[test]
    #[cfg(all(feature = "runnerd", feature = "docker", feature = "github"))]
    fn cli_group_replacement_preserves_environment_resolution_order() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let config_file = temp.path().join("echidnad.toml");
        fs::write(&config_file, "")?;
        let env_args = TestCli::parse_from([
            "from-env",
            "--pools",
            r#"[{"name":"env","target":"owner/env","lifecycle":"persistent","trust":"trusted"}]"#,
        ]);
        let cli_matches = TestCli::command().get_matches_from([
            "echidnad", "--config", config_file.to_str().unwrap(), "--pools",
            r#"[{"name":"cli","target":"owner/cli","lifecycle":"persistent","trust":"trusted","maximum":3}]"#,
        ]);
        let cli = TestCli::from_arg_matches(&cli_matches)?;
        let overrides = serde_json::from_str(r#"{"pools.0.maximum":2}"#)?;
        let config = cli
            .config
            .resolve(&cli_matches, &env_args.config, overrides)?;
        config.validate()?;
        assert_eq!(config.pools[0].name, "cli");
        assert_eq!(config.pools[0].maximum, 3);
        Ok(())
    }

    #[test]
    fn bootstrap_requires_an_explicit_policy_before_deriving_pool_defaults() -> Result<()> {
        let mut config = Config::default();
        config.bootstrap.target = Some(GitHubTarget::parse("owner/repo")?);
        assert!(config.apply_bootstrap().is_err());
        assert!(config.pools.is_empty());
        config.bootstrap.policy = Some(BootstrapPolicy::TrustedPersistent);
        config.apply_bootstrap()?;
        config.apply_bootstrap()?;
        assert_eq!(config.pools.len(), 1);
        assert_eq!(config.pools[0].lifecycle, Lifecycle::Persistent);
        assert_eq!(config.pools[0].trust, Trust::Trusted);
        assert!(config.pools[0].autoscale);
        assert_eq!((config.pools[0].minimum, config.pools[0].maximum), (1, 2));
        Ok(())
    }

    #[test]
    fn explicitly_configured_management_secret_is_never_created_or_replaced() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let configured = temp.path().join("external-secret");
        let mut config = Config::default();
        config.api.token_file = Some(configured.clone());
        let github = SecretString::from("fixture-github-token".to_owned());
        assert!(config.initialize_management_token(&github).is_err());
        assert!(!configured.exists());
        fs::write(&configured, "malformed")?;
        assert!(config.initialize_management_token(&github).is_err());
        assert_eq!(fs::read_to_string(configured)?, "malformed");
        Ok(())
    }

    #[test]
    fn identifiers_cannot_escape_the_owned_resource_namespace() {
        assert!(schema::valid_identifier("pool-01"));
        for invalid in ["", "-pool", "Pool", "pool/other", "pool.name", "pool_1"] {
            assert!(!schema::valid_identifier(invalid));
        }
    }
}
