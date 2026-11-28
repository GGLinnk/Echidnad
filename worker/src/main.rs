use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the isolated worker from its provisioned specification.
    Worker {
        #[arg(long, default_value = echidnad_core::WORKER_SPEC_PATH)]
        spec: PathBuf,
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
    let Cli {
        command: Command::Worker { spec },
    } = Cli::parse();
    start_worker(spec).await
}

async fn start_worker(path: PathBuf) -> Result<()> {
    #[cfg(feature = "chimera")]
    {
        use anyhow::Context;
        use echidnad_core::ExecutionBackend;
        use tokio::signal;
        use tokio_util::sync::CancellationToken;

        let input = std::fs::read_to_string(path).context("reading worker specification")?;
        let spec = toml::from_str(&input).context("reading worker configuration fields")?;
        let shutdown = CancellationToken::new();
        let background = shutdown.clone();
        let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
        tokio::spawn(async move {
            tokio::select! {
                _ = signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
            background.cancel();
        });
        echidnad_chimera::ChimeraExecution.run(spec, shutdown).await
    }
    #[cfg(not(feature = "chimera"))]
    {
        let _ = path;
        anyhow::bail!("this build does not include the Chimera worker")
    }
}
