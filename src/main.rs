mod api;
mod config;
mod manager;
mod setup;

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use config::{Config, ConfigArgs, read_secret_file};
use echidnad_core::{ProvisioningBackend, SchedulingBackend, WorkerImageStatus};
use manager::Manager;
use secrecy::SecretString;
use serde::Serialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    signal,
    time::{MissedTickBehavior, interval, timeout},
};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(flatten)]
    config: ConfigArgs,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the orchestration service.
    Serve,
    /// Run the interactive configuration wizard.
    Setup,
    /// Validate configuration without side effects.
    Validate,
    /// Check credentials, backend connectivity, worker images and host resources.
    Doctor {
        #[arg(long)]
        json: bool,
    },
    /// Evaluate the next reconciliation without modifying GitHub, Docker or local state.
    DryRun {
        #[arg(long)]
        json: bool,
    },
    /// Probe a running local manager.
    Health {
        #[arg(long)]
        port: Option<u16>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    let matches = Cli::command().get_matches();
    let cli = Cli::from_arg_matches(&matches).unwrap_or_else(|error| error.exit());
    match cli.command {
        Command::Serve => serve(cli.config.load(&matches)?).await,
        Command::Setup => setup::run(cli.config.config).await,
        Command::Validate => {
            cli.config.load(&matches)?;
            println!("Configuration is valid.");
            Ok(())
        }
        Command::Doctor { json } => {
            let config = cli.config.load(&matches)?;
            let token = read_secret_file(&config.github.token_file)?;
            let manager = build_manager(config, token)?;
            let checks = diagnostics(&manager).await;
            if json {
                println!("{}", serde_json::to_string_pretty(&checks)?);
            } else {
                for check in &checks {
                    println!("{:>11}  {:<24} {}", check.status, check.name, check.detail);
                }
            }
            ensure!(
                checks.iter().all(|check| check.status != "error"),
                "diagnostics found errors"
            );
            Ok(())
        }
        Command::DryRun { json } => {
            let config = cli.config.load(&matches)?;
            let token = read_secret_file(&config.github.token_file)?;
            let manager = build_manager(config, token)?;
            let plan = manager.plan().await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&plan)?);
            } else {
                println!("{plan:#?}");
            }
            Ok(())
        }
        Command::Health { port } => {
            let address = match port {
                Some(port) => (Ipv4Addr::LOCALHOST, port).into(),
                None => cli.config.health_bind(&matches)?,
            };
            health(address).await
        }
    }
}

fn build_manager(config: Config, github_token: SecretString) -> Result<Manager> {
    let docker: Option<Arc<dyn ProvisioningBackend>> = {
        #[cfg(feature = "docker")]
        {
            Some(Arc::new(echidnad_docker::DockerBackend::new(
                &config.docker.socket,
                &config.docker.instance,
            )?))
        }
        #[cfg(not(feature = "docker"))]
        None
    };
    let scheduler: Option<Arc<dyn SchedulingBackend>> = {
        #[cfg(feature = "runnerd")]
        {
            Some(Arc::new(echidnad_runnerd::RunnerdScheduler))
        }
        #[cfg(not(feature = "runnerd"))]
        None
    };

    #[cfg(feature = "github")]
    {
        let github = Arc::new(echidnad_github::GitHubBackend::new(github_token)?);
        let docker = docker.context("the Docker backend is unavailable in this build")?;
        let scheduler = scheduler.context("the runnerd backend is unavailable in this build")?;
        Ok(Manager::new(
            config,
            docker,
            github.clone(),
            github.clone(),
            github,
            scheduler,
        ))
    }
    #[cfg(not(feature = "github"))]
    {
        let _ = (config, github_token, docker, scheduler);
        anyhow::bail!("the GitHub backend is unavailable in this build")
    }
}

#[derive(Serialize)]
pub(crate) struct Check {
    name: &'static str,
    status: &'static str,
    detail: String,
}

pub(crate) async fn diagnostics(manager: &Manager) -> Vec<Check> {
    let mut checks = vec![
        Check {
            name: "lifecycle",
            status: "unsupported",
            detail: "strict ephemeral execution, automatic scale-in and scale-to-zero".into(),
        },
        Check {
            name: "worker isolation",
            status: "unverified",
            detail: "Docker isolation requires trusted workflows, host steps only".into(),
        },
    ];
    let config = &manager.config;
    let token_status = config
        .management_token_will_be_generated()
        .and_then(|pending| {
            if !pending {
                let github = read_secret_file(&config.github.token_file)?;
                config.management_token(&github)?;
            }
            Ok(pending)
        });
    checks.push(match token_status {
        Ok(true) => Check {
            name: "management credential",
            status: "info",
            detail: "the manager will generate a credential at first startup".into(),
        },
        result => check("management credential", result.map(|_| ())),
    });
    let storage = config.state.directory.metadata().map_or_else(
        |error| format!("{} ({error})", config.state.directory.display()),
        |_| format!("{} exists", config.state.directory.display()),
    );
    checks.push(Check {
        name: "manager state directory",
        status: "info",
        detail: storage,
    });
    match manager.docker.host_capacity().await {
        Ok(host) => {
            checks.push(Check {
                name: "Docker API",
                status: "ok",
                detail: format!("{host:?}"),
            });
            for pool in &config.pools {
                let architecture = pool.architecture.unwrap_or(host.architecture);
                let status = manager
                    .docker
                    .worker_image_status(&pool.worker_image, architecture)
                    .await;
                checks.push(match status {
                    Ok(WorkerImageStatus::Missing) => Check {
                        name: "worker image",
                        status: "unverified",
                        detail: format!(
                            "{}: image absent locally; provisioning will attempt an anonymous pull",
                            pool.name
                        ),
                    },
                    result => check(
                        "worker image",
                        result.map(|_| ()).with_context(|| pool.name.clone()),
                    ),
                });
            }
        }
        Err(error) => checks.push(check("Docker API", Err(error))),
    }
    let mut verified = std::collections::HashSet::new();
    for pool in &config.pools {
        if verified.insert(&pool.target) {
            checks.push(check(
                "GitHub runner access",
                manager
                    .github
                    .runners(&pool.target)
                    .await
                    .map(|_| ())
                    .map_err(|error| error.context(pool.target.to_string())),
            ));
        }
    }
    #[cfg(feature = "github")]
    {
        let rate = async {
            let github =
                echidnad_github::GitHubBackend::new(read_secret_file(&config.github.token_file)?)?;
            github.rate_limit().await
        }
        .await;
        checks.push(match rate {
            Ok(rate) => Check {
                name: "GitHub rate limit",
                status: if rate.remaining > 0 { "ok" } else { "warning" },
                detail: format!(
                    "{}/{} remaining, reset at Unix time {}",
                    rate.remaining, rate.limit, rate.reset_unix_seconds
                ),
            },
            Err(error) => check("GitHub rate limit", Err(error)),
        });
    }
    match manager.plan().await {
        Ok(plan) => {
            checks.push(check("scheduler and demand", Ok(())));
            checks.extend(plan.blockers().map(|(pool, reason)| Check {
                name: "pool reconciliation",
                status: "error",
                detail: format!("{pool}: {reason}"),
            }));
        }
        Err(error) => checks.push(check("scheduler and demand", Err(error))),
    }
    checks.push(Check {
        name: "GitHub write permission",
        status: "unverified",
        detail: "registration token minting and runner deletion require a real lifecycle test"
            .into(),
    });
    checks
}

fn check(name: &'static str, result: Result<()>) -> Check {
    match result {
        Ok(()) => Check {
            name,
            status: "ok",
            detail: "read-only check passed".into(),
        },
        Err(error) => Check {
            name,
            status: "error",
            detail: format!("{error:#}"),
        },
    }
}

async fn serve(config: Config) -> Result<()> {
    let github_token = read_secret_file(&config.github.token_file)?;
    let manager = Arc::new(build_manager(config, github_token.clone())?);
    let _lock = manager.lock()?;
    let token = manager.config.initialize_management_token(&github_token)?;
    drop(github_token);
    let listener = TcpListener::bind(manager.config.api.bind)
        .await
        .context("binding management HTTP listener")?;
    let ready = Arc::new(AtomicBool::new(false));
    let shutdown = shutdown_token()?;
    let drive = async {
        let mut ticks = interval(Duration::from_secs(manager.config.limits.reconcile_seconds));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = ticks.tick() => {
                    match manager.reconcile().await {
                        Ok(report) => {
                            ready.store(report.succeeded(), Ordering::Release);
                            tracing::info!(succeeded = report.succeeded(), "reconciliation complete");
                            for (pool, reason) in report.blockers() {
                                tracing::warn!(pool, reason, "pool reconciliation requires attention");
                            }
                        }
                        Err(error) => {
                            ready.store(false, Ordering::Release);
                            tracing::warn!(%error, "reconciliation failed");
                        }
                    }
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(
        api::serve(
            listener,
            manager.clone(),
            token,
            ready.clone(),
            shutdown.clone()
        ),
        drive,
    )?;
    Ok(())
}

async fn health(mut address: SocketAddr) -> Result<()> {
    match address.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => address.set_ip(Ipv4Addr::LOCALHOST.into()),
        IpAddr::V6(ip) if ip.is_unspecified() => address.set_ip(Ipv6Addr::LOCALHOST.into()),
        _ => {}
    }
    timeout(Duration::from_secs(3), async {
        let mut stream = TcpStream::connect(address)
            .await
            .context("connecting to manager")?;
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut response = Vec::new();
        stream.take(4_096).read_to_end(&mut response).await?;
        ensure!(
            response.starts_with(b"HTTP/1.1 200 "),
            "manager health probe failed"
        );
        Ok(())
    })
    .await
    .context("manager health probe timed out")?
}

fn shutdown_token() -> Result<CancellationToken> {
    let token = CancellationToken::new();
    let background = token.clone();
    #[cfg(unix)]
    let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
    tokio::spawn(async move {
        #[cfg(unix)]
        tokio::select! {
            _ = signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
        #[cfg(not(unix))]
        let _ = signal::ctrl_c().await;
        background.cancel();
    });
    Ok(token)
}
