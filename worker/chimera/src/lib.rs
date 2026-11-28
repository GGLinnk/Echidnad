use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Read},
    path::Path,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use async_trait::async_trait;
use chimera::{
    cache::scope::ScopeRegistry,
    config::{ChimeraPaths, RunnerCredentials, load_runner_credentials},
    daemon::DaemonState,
    github::registration::register,
    runner::{Runner, SHUTDOWN_CANCEL_GRACE},
};
use echidnad_core::{ExecutionBackend, Lifecycle, WorkerSpec};
use tokio::{process::Command, sync::watch, time::timeout};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

const REGISTRATION_TIMEOUT: Duration = Duration::from_secs(90);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(300);
const CANCELLATION_WRAP_UP: Duration = Duration::from_secs(30);
const MAX_REGISTRATION_TOKEN_BYTES: u64 = 4096;

pub struct ChimeraExecution;

#[async_trait]
impl ExecutionBackend for ChimeraExecution {
    async fn run(&self, spec: WorkerSpec, shutdown: CancellationToken) -> Result<()> {
        run_worker(spec, shutdown).await
    }
}

/// Runs one persistent Chimera runner in a worker container. Callers must provide
/// container isolation and keep the state directory and token private to this worker.
pub async fn run_worker(spec: WorkerSpec, shutdown: CancellationToken) -> Result<()> {
    validate_worker(&spec)?;
    if shutdown.is_cancelled() {
        return Ok(());
    }

    let _lock = lock_state(&spec.state_dir)?;
    let paths = ChimeraPaths::new(spec.state_dir.clone());
    ensure_node_runtimes(&paths.externals_dir()).await?;
    if shutdown.is_cancelled() {
        return Ok(());
    }

    let credentials = persistent_credentials(&spec, &paths).await?;
    if shutdown.is_cancelled() {
        return Ok(());
    }

    let state = Arc::new(DaemonState::new(std::slice::from_ref(&spec.name)));
    let stop_jobs = CancellationToken::new();
    let runner = Runner::with_state(
        spec.name,
        credentials,
        paths,
        state,
        0,
        Arc::new(ScopeRegistry::default()),
        stop_jobs.clone(),
    );
    let (stop_polling, receiver) = watch::channel(false);
    let run = runner.start(receiver);
    tokio::pin!(run);

    let result = tokio::select! {
        result = &mut run => result,
        () = shutdown.cancelled() => {
            stop_polling.send_replace(true);
            match timeout(DRAIN_TIMEOUT, &mut run).await {
                Ok(result) => result,
                Err(_) => {
                    tracing::warn!("worker drain timed out, cancelling the active job");
                    stop_jobs.cancel();
                    timeout(SHUTDOWN_CANCEL_GRACE + CANCELLATION_WRAP_UP, &mut run)
                        .await
                        .context("Chimera timed out while cancelling or finalizing the job")?
                }
            }
        }
    };

    // Upstream errors can contain arbitrary protocol response bodies. Keep them
    // out of worker startup errors returned to the provisioner.
    result.map_err(|_| anyhow!("Chimera stopped with an error. Check worker connectivity, runner registration and GitHub service status."))
}

fn validate_worker(spec: &WorkerSpec) -> Result<()> {
    ensure!(
        spec.lifecycle == Lifecycle::Persistent,
        "Chimera does not guarantee single-job execution. Explicitly choose persistent lifecycle for this pool."
    );
    ensure!(
        !spec.name.is_empty()
            && spec.name.len() <= 64
            && spec
                .name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
        "runner name must be 1 to 64 ASCII letters, digits, hyphens or underscores"
    );
    ensure!(
        std::env::var_os("DOCKER_HOST").is_none() && !Path::new("/var/run/docker.sock").exists(),
        "the Chimera worker requires a Docker-free environment. Remove DOCKER_HOST and the Docker socket mount."
    );
    Ok(())
}

fn lock_state(path: &Path) -> Result<File> {
    let mut builder = DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(path)
        .context("creating worker state directory")?;
    require_private_path(path, "worker state directory", true)?;

    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("worker.lock"))
        .context("opening the worker state lock")?;
    lock.try_lock().context(
        "could not lock worker state. Check for another worker using the same directory.",
    )?;
    Ok(lock)
}

async fn ensure_node_runtimes(externals: &Path) -> Result<()> {
    let architecture = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => "x64",
        ("linux", "aarch64") => "arm64",
        _ => bail!("the Chimera worker requires Linux AMD64 or ARM64"),
    };
    for major in ["20", "24"] {
        // Chimera searches here before downloading a binary. Require the image's
        // preinstalled runtime so jobs cannot silently fall back to another major.
        let binary = externals.join(format!("node{major}-linux-{architecture}/bin/node"));
        let output = timeout(
            Duration::from_secs(5),
            Command::new(&binary)
                .arg("--version")
                .env_clear()
                .kill_on_drop(true)
                .output(),
        )
        .await
        .with_context(|| format!("Node.js {major} runtime check timed out"))?
        .with_context(|| format!("Node.js {major} is required at {}", binary.display()))?;
        ensure!(
            output.status.success() && output.stdout.starts_with(format!("v{major}.").as_bytes()),
            "expected Node.js {major} at {}",
            binary.display()
        );
    }
    Ok(())
}

async fn persistent_credentials(
    spec: &WorkerSpec,
    paths: &ChimeraPaths,
) -> Result<RunnerCredentials> {
    match fs::symlink_metadata(paths.runner_dir(&spec.name)) {
        Ok(metadata) => {
            ensure!(
                metadata.is_dir(),
                "existing runner credential path is invalid"
            );
            discard_staged_token(&spec.registration_token_file)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let token = take_registration_token(&spec.registration_token_file)?;
            timeout(
                REGISTRATION_TIMEOUT,
                register(
                    &spec.target.web_url(),
                    token.trim(),
                    &spec.name,
                    &spec.labels,
                    &spec.state_dir,
                ),
            )
            .await
            .context("Chimera registration timed out. Reconcile the runner entry before retrying.")?
            .map_err(|_| {
                anyhow!(
                    "Chimera registration failed. Verify the token and GitHub scope, then reconcile the runner entry before retrying."
                )
            })?;
        }
        Err(error) => return Err(error).context("checking existing runner credentials"),
    }

    let credentials = load_runner_credentials(&paths.runners_dir(), &spec.name).map_err(|_| {
        anyhow!(
            "runner credentials are incomplete or unreadable. Reconcile and recreate this worker."
        )
    })?;
    ensure!(
        credentials.info.agent_name == spec.name
            && credentials.info.git_hub_url == spec.target.web_url(),
        "stored runner credentials belong to a different name or GitHub scope. Reconcile and recreate this worker."
    );
    tracing::info!(runner = %spec.name, runner_id = credentials.info.agent_id, "worker credentials ready");
    Ok(credentials)
}

fn discard_staged_token(path: &Path) -> Result<()> {
    // A restart uses its runner credentials. Remove any unused registration
    // token before accepting workflow code.
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            validate_private_path(&metadata, "registration token file", false)?;
            fs::remove_file(path).context("removing unused registration token file")
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).context("checking unused registration token file"),
    }
}

fn take_registration_token(path: &Path) -> Result<Zeroizing<String>> {
    require_private_path(path, "registration token file", false)?;
    let file = File::open(path).context("opening registration token file")?;
    fs::remove_file(path).context("consuming registration token file")?;
    let mut token = Zeroizing::new(String::new());
    file.take(MAX_REGISTRATION_TOKEN_BYTES + 1)
        .read_to_string(&mut token)
        .context("reading registration token file")?;
    let value = token.trim();
    ensure!(
        !value.is_empty()
            && token.len() <= MAX_REGISTRATION_TOKEN_BYTES as usize
            && value.bytes().all(|byte| byte.is_ascii_graphic()),
        "registration token file must contain one nonempty token"
    );
    Ok(token)
}

fn require_private_path(path: &Path, description: &str, directory: bool) -> Result<()> {
    let metadata = fs::symlink_metadata(path).with_context(|| format!("checking {description}"))?;
    validate_private_path(&metadata, description, directory)
}

fn validate_private_path(
    metadata: &fs::Metadata,
    description: &str,
    directory: bool,
) -> Result<()> {
    ensure!(
        if directory {
            metadata.is_dir()
        } else {
            metadata.is_file()
        },
        "{description} must be a regular {}",
        if directory { "directory" } else { "file" }
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            metadata.permissions().mode() & 0o077 == 0,
            "{description} must be accessible only by its owner"
        );
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, symlink};

    use echidnad_core::GitHubTarget;

    use super::*;

    #[tokio::test]
    async fn rejects_unverified_ephemeral_lifecycle_before_touching_state() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let state_dir = directory.path().join("state");
        let spec = WorkerSpec {
            name: "echidnad-test".into(),
            target: GitHubTarget::parse("org/repo")?,
            labels: Vec::new(),
            lifecycle: Lifecycle::Ephemeral,
            state_dir: state_dir.clone(),
            registration_token_file: directory.path().join("registration-token"),
        };
        let result = run_worker(spec, CancellationToken::new()).await;
        assert!(result.unwrap_err().to_string().contains("single-job"));
        assert!(!state_dir.exists());
        Ok(())
    }

    #[test]
    fn consumes_private_token_before_execution() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("registration-token");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?
            .write_all(b"test-token\n")?;
        let token = take_registration_token(&path)?;
        assert_eq!(token.trim(), "test-token");
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn refuses_a_symlink_as_registration_file() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("registration-token");
        let other = directory.path().join("other");
        fs::write(&other, "keep")?;
        symlink(&other, &path)?;
        assert!(take_registration_token(&path).is_err());
        assert_eq!(fs::read_to_string(other)?, "keep");
        Ok(())
    }

    #[test]
    fn prevents_two_workers_from_opening_the_same_state() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("state");
        let lock = lock_state(&path)?;
        assert!(lock_state(&path).is_err());
        drop(lock);
        lock_state(&path)?;
        Ok(())
    }
}
