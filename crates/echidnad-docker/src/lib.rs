//! Provision isolated worker containers on the local Linux Docker daemon.

use std::collections::HashMap;
use std::os::unix::fs::FileTypeExt;
use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use bollard::errors::Error as DockerError;
use bollard::models::{
    ContainerCreateBody, ContainerInspectResponse, ContainerStateStatusEnum, ContainerSummary,
    ContainerSummaryStateEnum, HostConfig, HostConfigCgroupnsModeEnum, HostConfigLogConfig,
    NetworkCreateRequest, SystemInfo,
};
use bollard::query_parameters::{
    CreateContainerOptions, ListContainersOptions, ListNetworksOptions, UploadToContainerOptions,
};
use bollard::{API_DEFAULT_VERSION, Docker, body_full};
use echidnad_core::{
    Architecture, GitHubTarget, HostCapacity, ManagedWorker, ProvisioningBackend,
    REGISTRATION_TOKEN_PATH, Resources, WORKER_SPEC_PATH, WORKER_STATE_DIR, WorkerPhase,
    WorkerRequest, WorkerSpec,
};
use tokio::sync::OnceCell;

const WORKER_USER: &str = "10001:10001";
const WORKER_UID: u64 = 10001;
const BOOTSTRAP_DIR: &str = "/run/echidnad";

const INSTANCE: &str = "io.echidnad.instance";
const KIND: &str = "io.echidnad.kind";
const NAME: &str = "io.echidnad.worker";
const POOL: &str = "io.echidnad.pool";
const TARGET: &str = "io.echidnad.github-target";
const CPU: &str = "io.echidnad.cpu-millis";
const MEMORY: &str = "io.echidnad.memory-bytes";

pub struct DockerBackend {
    connection: Docker,
    client: OnceCell<Docker>,
    instance: String,
}

impl DockerBackend {
    pub fn new(socket: &Path, instance: &str) -> Result<Self> {
        ensure!(
            socket.is_absolute()
                && socket
                    .metadata()
                    .with_context(|| format!("Cannot access Docker socket {}", socket.display()))?
                    .file_type()
                    .is_socket(),
            "Docker provisioning requires an absolute Unix socket path"
        );
        ensure!(
            !instance.is_empty(),
            "Docker instance label cannot be empty"
        );
        let address = socket.to_str().context("Docker socket path is not UTF-8")?;
        let connection = Docker::connect_with_unix(address, 30, API_DEFAULT_VERSION)
            .context("Cannot connect to the local Docker socket")?;
        Ok(Self {
            connection,
            client: OnceCell::new(),
            instance: instance.to_owned(),
        })
    }

    async fn client(&self) -> Result<&Docker> {
        self.client
            .get_or_try_init(|| async {
                let client = self
                    .connection
                    .clone()
                    .negotiate_version()
                    .await
                    .context("Cannot negotiate the Docker Engine API version")?;
                let version = client.client_version();
                ensure!(
                    (version.major_version, version.minor_version) >= (1, 41),
                    "Echidnad workers require Docker Engine API 1.41 or later"
                );
                Ok(client)
            })
            .await
    }

    fn labels(&self, kind: &str, name: &str) -> HashMap<String, String> {
        HashMap::from([
            (INSTANCE.to_owned(), self.instance.clone()),
            (KIND.to_owned(), kind.to_owned()),
            (NAME.to_owned(), name.to_owned()),
        ])
    }

    fn filters(&self, kind: &str) -> HashMap<String, Vec<String>> {
        HashMap::from([(
            "label".to_owned(),
            vec![
                format!("{INSTANCE}={}", self.instance),
                format!("{KIND}={kind}"),
            ],
        )])
    }

    async fn inspect_image(&self, reference: &str, architecture: Architecture) -> Result<String> {
        let image = self
            .client()
            .await?
            .inspect_image(reference)
            .await
            .with_context(|| {
                format!("Worker image {reference} is unavailable. Pull it on the Docker host.")
            })?;
        ensure!(
            image.os.as_deref() == Some("linux")
                && parse_architecture(image.architecture.as_deref())? == architecture,
            "Worker image {reference} must be Linux/{platform_architecture}",
            platform_architecture = docker_arch(architecture)
        );
        let config = image
            .config
            .context("Worker image has no execution metadata")?;
        ensure!(
            config.volumes.as_ref().is_none_or(Vec::is_empty),
            "Worker image {reference} must not declare Docker volumes"
        );
        image
            .id
            .filter(|id| !id.is_empty())
            .context("Docker returned a worker image without an ID")
    }

    async fn remove_networks(&self, name: &str) -> Result<()> {
        let client = self.client().await?;
        let mut filters = self.filters("network");
        filters
            .get_mut("label")
            .expect("label filter exists")
            .push(format!("{NAME}={name}"));
        let networks = client
            .list_networks(Some(ListNetworksOptions {
                filters: Some(filters),
            }))
            .await
            .context("Cannot list the worker's Docker networks")?;
        for network in networks {
            if network.labels.as_ref() == Some(&self.labels("network", name)) {
                let id = network
                    .id
                    .context("Docker returned a managed network without an ID")?;
                match client.remove_network(&id).await {
                    Ok(()) => {}
                    Err(error) if not_found(&error) => {}
                    Err(error) => {
                        return Err(error).context("Cannot remove an unused worker network");
                    }
                }
            }
        }
        Ok(())
    }

    async fn discard_failed_bootstrap(&self, worker: &ManagedWorker) {
        if let Err(error) = self.remove_inactive(worker).await {
            tracing::warn!(worker = %worker.name, %error, "Could not clean up the worker after bootstrapping failed");
        }
    }
}

#[async_trait]
impl ProvisioningBackend for DockerBackend {
    async fn host_capacity(&self) -> Result<HostCapacity> {
        let info = self
            .client()
            .await?
            .info()
            .await
            .context("Cannot read Docker host capabilities")?;
        host_capacity(info)
    }

    async fn workers(&self) -> Result<Vec<ManagedWorker>> {
        self.client()
            .await?
            .list_containers(Some(ListContainersOptions {
                all: true,
                filters: Some(self.filters("worker")),
                ..Default::default()
            }))
            .await
            .context("Cannot list Docker workers")?
            .into_iter()
            .map(|container| managed_worker(container, &self.instance))
            .collect()
    }

    async fn create(&self, request: &WorkerRequest, token: &str) -> Result<ManagedWorker> {
        let name = &request.spec.name;
        ensure!(valid_name(name), "Invalid Docker worker name");
        let archive = bootstrap_archive(&request.spec, token)?;
        let host = self.host_capacity().await?;
        ensure!(
            host.architecture == request.architecture,
            "Worker architecture differs from the Docker host"
        );
        let image_id = self
            .inspect_image(&request.image, request.architecture)
            .await?;
        let mut labels = self.labels("worker", name);
        labels.extend([
            (POOL.to_owned(), request.pool.clone()),
            (TARGET.to_owned(), request.spec.target.to_string()),
            (CPU.to_owned(), request.resources.cpu_millis.to_string()),
            (
                MEMORY.to_owned(),
                request.resources.memory_bytes.to_string(),
            ),
        ]);
        let mut config = worker_config(request, image_id, labels)?;
        let client = self.client().await?;
        let network = client
            .create_network(NetworkCreateRequest {
                name: format!("{name}-network"),
                driver: Some("bridge".to_owned()),
                options: Some(HashMap::from([(
                    "com.docker.network.bridge.enable_icc".to_owned(),
                    "false".to_owned(),
                )])),
                labels: Some(self.labels("network", name)),
                ..Default::default()
            })
            .await
            .context("Cannot create a private bridge for the Docker worker")?;
        config
            .host_config
            .as_mut()
            .expect("worker host configuration exists")
            .network_mode = Some(network.id.clone());
        let created = client
            .create_container(
                Some(CreateContainerOptions {
                    name: Some(name.clone()),
                    platform: format!("linux/{}", docker_arch(request.architecture)),
                }),
                config,
            )
            .await;
        let created = match created {
            Ok(created) => created,
            Err(error) => {
                // A lost Docker response can leave a created container. Preserve that container's
                // network and let the next inventory reconcile it instead of guessing its state.
                let unused = match client.inspect_container(name, None).await {
                    Ok(container) => container
                        .host_config
                        .and_then(|config| config.network_mode)
                        .is_some_and(|mode| {
                            mode != network.id && mode != format!("{name}-network")
                        }),
                    Err(inspect) => not_found(&inspect),
                };
                if unused && let Err(cleanup) = client.remove_network(&network.id).await {
                    tracing::warn!(worker = %name, %cleanup, "Could not clean up a worker bridge");
                }
                return Err(error).context("Cannot create Docker worker");
            }
        };
        let mut worker = ManagedWorker {
            id: created.id,
            name: name.clone(),
            pool: request.pool.clone(),
            target: request.spec.target.clone(),
            phase: WorkerPhase::Created,
            resources: request.resources,
        };
        let upload = client
            .upload_to_container(
                &worker.id,
                Some(UploadToContainerOptions {
                    path: BOOTSTRAP_DIR.to_owned(),
                    no_overwrite_dir_non_dir: Some("true".to_owned()),
                    copy_uidgid: Some("true".to_owned()),
                }),
                body_full(archive.into()),
            )
            .await;
        if upload.is_err() {
            self.discard_failed_bootstrap(&worker).await;
            bail!(
                "Docker could not install worker bootstrap files. Check the image bootstrap directory and its permissions."
            );
        }
        if let Err(error) = client.start_container(&worker.id, None).await {
            self.discard_failed_bootstrap(&worker).await;
            return Err(error).context("Cannot start Docker worker");
        }
        worker.phase = WorkerPhase::Running;
        Ok(worker)
    }

    async fn remove_inactive(&self, worker: &ManagedWorker) -> Result<()> {
        let client = self.client().await?;
        let container = match client.inspect_container(&worker.id, None).await {
            Ok(container) => container,
            Err(error) if not_found(&error) => return self.remove_networks(&worker.name).await,
            Err(error) => {
                return Err(error).context("Cannot verify Docker worker state before removal");
            }
        };
        check_inactive_worker(&container, worker, &self.instance)?;
        match client.remove_container(&worker.id, None).await {
            Ok(()) => {}
            Err(error) if not_found(&error) => {}
            Err(error) => return Err(error).context("Cannot remove an inactive Docker worker"),
        }
        self.remove_networks(&worker.name).await
    }

    async fn image_ready(&self, image: &str, architecture: Architecture) -> Result<()> {
        self.inspect_image(image, architecture).await.map(|_| ())
    }
}

fn worker_config(
    request: &WorkerRequest,
    image_id: String,
    labels: HashMap<String, String>,
) -> Result<ContainerCreateBody> {
    let cpu = request
        .resources
        .cpu_millis
        .checked_mul(1_000_000)
        .and_then(|value| i64::try_from(value).ok())
        .context("Worker CPU limit overflow")?;
    let memory =
        i64::try_from(request.resources.memory_bytes).context("Worker memory limit overflow")?;
    ensure!(
        cpu >= 10_000_000,
        "Docker workers require at least 10 CPU millicores"
    );
    ensure!(
        memory >= 6 * 1024 * 1024,
        "Docker workers require at least 6 MiB of memory"
    );
    Ok(ContainerCreateBody {
        image: Some(image_id),
        user: Some(WORKER_USER.to_owned()),
        entrypoint: Some(vec!["/usr/local/bin/echidnad".to_owned()]),
        cmd: Some(vec![
            "worker".to_owned(),
            "--spec".to_owned(),
            WORKER_SPEC_PATH.to_owned(),
        ]),
        working_dir: Some(WORKER_STATE_DIR.to_owned()),
        env: Some(vec![format!("HOME={WORKER_STATE_DIR}")]),
        stop_signal: Some("SIGTERM".to_owned()),
        // Allow the worker's drain, cancellation and final logging to finish before SIGKILL.
        stop_timeout: Some(370),
        labels: Some(labels),
        host_config: Some(HostConfig {
            init: Some(true),
            privileged: Some(false),
            publish_all_ports: Some(false),
            cap_drop: Some(vec!["ALL".to_owned()]),
            security_opt: Some(vec!["no-new-privileges=true".to_owned()]),
            cgroupns_mode: Some(HostConfigCgroupnsModeEnum::PRIVATE),
            nano_cpus: Some(cpu),
            memory: Some(memory),
            memory_swap: Some(memory),
            pids_limit: Some(512),
            log_config: Some(HostConfigLogConfig {
                typ: Some("local".to_owned()),
                config: Some(HashMap::from([
                    ("max-size".to_owned(), "10m".to_owned()),
                    ("max-file".to_owned(), "3".to_owned()),
                ])),
            }),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn bootstrap_archive(spec: &WorkerSpec, token: &str) -> Result<Vec<u8>> {
    ensure!(
        spec.registration_token_file == Path::new(REGISTRATION_TOKEN_PATH)
            && spec.state_dir == Path::new(WORKER_STATE_DIR),
        "Worker bootstrap paths do not match the worker image contract"
    );
    ensure!(
        !token.is_empty() && token.len() <= 4096 && !token.chars().any(char::is_whitespace),
        "Docker worker registration token is invalid"
    );
    let published_spec = toml::to_string(spec).context("Cannot encode worker specification")?;
    let mut archive = tar::Builder::new(Vec::new());
    for (name, payload) in [
        ("worker.toml", published_spec.as_bytes()),
        ("registration-token", token.as_bytes()),
    ] {
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o600);
        header.set_uid(WORKER_UID);
        header.set_gid(WORKER_UID);
        header.set_size(payload.len() as u64);
        archive
            .append_data(&mut header, name, payload)
            .context("Cannot encode worker bootstrap archive")?;
    }
    archive
        .into_inner()
        .context("Cannot finalize worker bootstrap archive")
}

fn host_capacity(info: SystemInfo) -> Result<HostCapacity> {
    ensure!(
        info.os_type.as_deref() == Some("linux"),
        "Workers require a Linux Docker daemon"
    );
    ensure!(
        info.memory_limit == Some(true)
            && info.swap_limit == Some(true)
            && info.cpu_cfs_quota == Some(true)
            && info.pids_limit == Some(true),
        "Docker must enforce worker CPU, memory, swap and PID limits. Check the daemon's cgroup configuration."
    );
    let architecture = parse_architecture(info.architecture.as_deref())?;
    let cpu_millis = info
        .ncpu
        .and_then(|value| u64::try_from(value).ok())
        .filter(|value| *value > 0)
        .and_then(|value| value.checked_mul(1000))
        .context("Docker did not report usable host CPU capacity")?;
    let memory_bytes = info
        .mem_total
        .and_then(|value| u64::try_from(value).ok())
        .filter(|value| *value > 0)
        .context("Docker did not report usable host memory capacity")?;
    Ok(HostCapacity {
        architecture,
        total: Resources {
            cpu_millis,
            memory_bytes,
        },
        // The socket may lead to a VM or another mount namespace. The manager's filesystem and
        // /proc do not prove the amount free on the daemon's host or storage filesystem.
        free_memory_bytes: None,
        free_disk_bytes: None,
    })
}

fn managed_worker(container: ContainerSummary, instance: &str) -> Result<ManagedWorker> {
    let labels = container
        .labels
        .context("Docker worker has no ownership labels")?;
    ensure!(
        matches_label(&labels, INSTANCE, instance) && matches_label(&labels, KIND, "worker"),
        "Docker returned a container outside this Echidnad instance"
    );
    let phase = match container.state {
        Some(ContainerSummaryStateEnum::CREATED) => WorkerPhase::Created,
        Some(ContainerSummaryStateEnum::EXITED | ContainerSummaryStateEnum::DEAD) => {
            WorkerPhase::Exited
        }
        Some(
            ContainerSummaryStateEnum::RUNNING
            | ContainerSummaryStateEnum::PAUSED
            | ContainerSummaryStateEnum::RESTARTING
            | ContainerSummaryStateEnum::STOPPING
            | ContainerSummaryStateEnum::REMOVING,
        ) => WorkerPhase::Running,
        _ => bail!("Docker did not report the state of an owned worker"),
    };
    let required_label = |key: &str| {
        labels
            .get(key)
            .filter(|value| !value.is_empty())
            .with_context(|| format!("Docker worker lacks required {key} label"))
    };
    Ok(ManagedWorker {
        id: container.id.context("Docker worker has no container ID")?,
        name: required_label(NAME)?.clone(),
        pool: required_label(POOL)?.clone(),
        target: GitHubTarget::parse(required_label(TARGET)?)
            .context("Docker worker registration target label is invalid")?,
        phase,
        resources: Resources {
            cpu_millis: required_label(CPU)?
                .parse()
                .context("Docker worker CPU label is invalid")?,
            memory_bytes: required_label(MEMORY)?
                .parse()
                .context("Docker worker memory label is invalid")?,
        },
    })
}

fn check_inactive_worker(
    container: &ContainerInspectResponse,
    worker: &ManagedWorker,
    instance: &str,
) -> Result<()> {
    let labels = container
        .config
        .as_ref()
        .and_then(|config| config.labels.as_ref())
        .context("Cannot verify Docker worker ownership")?;
    ensure!(
        container.id.as_deref() == Some(worker.id.as_str())
            && matches_label(labels, INSTANCE, instance)
            && matches_label(labels, KIND, "worker")
            && matches_label(labels, NAME, &worker.name)
            && matches_label(labels, POOL, &worker.pool)
            && matches_label(labels, TARGET, &worker.target.to_string()),
        "Docker container ownership changed before removal"
    );
    let state = container
        .state
        .as_ref()
        .context("Cannot determine the Docker worker phase")?;
    ensure!(
        matches!(
            state.status,
            Some(
                ContainerStateStatusEnum::CREATED
                    | ContainerStateStatusEnum::EXITED
                    | ContainerStateStatusEnum::DEAD
            )
        ) && state.running == Some(false)
            && state.restarting == Some(false),
        "Docker worker is active or transitioning and cannot be removed"
    );
    Ok(())
}

fn matches_label(labels: &HashMap<String, String>, key: &str, expected: &str) -> bool {
    labels.get(key).is_some_and(|value| value == expected)
}

fn parse_architecture(architecture: Option<&str>) -> Result<Architecture> {
    match architecture {
        Some("amd64" | "x86_64") => Ok(Architecture::Amd64),
        Some("arm64" | "aarch64") => Ok(Architecture::Arm64),
        Some(other) => bail!("Unsupported Docker architecture {other}"),
        None => bail!("Docker did not report an architecture"),
    }
}

fn docker_arch(architecture: Architecture) -> &'static str {
    match architecture {
        Architecture::Amd64 => "amd64",
        Architecture::Arm64 => "arm64",
    }
}

fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphanumeric())
        && bytes.all(|character| character.is_ascii_alphanumeric() || b"_.-".contains(&character))
}

fn not_found(error: &DockerError) -> bool {
    matches!(
        error,
        DockerError::DockerResponseServerError {
            status_code: 404,
            ..
        }
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bollard::models::{ContainerConfig, ContainerState};
    use echidnad_core::Lifecycle;
    use std::io::Read;

    fn request() -> WorkerRequest {
        WorkerRequest {
            pool: "build".into(),
            spec: WorkerSpec {
                name: "echidnad-build-01".into(),
                target: GitHubTarget::parse("org/repo").unwrap(),
                labels: vec!["build".into()],
                lifecycle: Lifecycle::Persistent,
                state_dir: WORKER_STATE_DIR.into(),
                registration_token_file: REGISTRATION_TOKEN_PATH.into(),
            },
            image: "worker:dev".into(),
            architecture: Architecture::Amd64,
            resources: Resources {
                cpu_millis: 1250,
                memory_bytes: 128 * 1024 * 1024,
            },
        }
    }

    #[test]
    fn worker_config_keeps_host_access_and_credentials_out() {
        let request = request();
        let config = worker_config(&request, "sha256:worker".into(), HashMap::new()).unwrap();
        assert_eq!(config.image.as_deref(), Some("sha256:worker"));
        assert_eq!(config.user.as_deref(), Some(WORKER_USER));
        assert_eq!(config.env.unwrap(), [format!("HOME={WORKER_STATE_DIR}")]);
        assert_eq!(config.cmd.unwrap(), ["worker", "--spec", WORKER_SPEC_PATH]);
        assert!(config.volumes.is_none());
        let host = config.host_config.unwrap();
        assert_eq!(host.privileged, Some(false));
        assert_eq!(host.publish_all_ports, Some(false));
        assert_eq!(host.cap_drop.unwrap(), ["ALL"]);
        assert_eq!(host.security_opt.unwrap(), ["no-new-privileges=true"]);
        assert!(host.binds.is_none());
        assert!(host.mounts.is_none());
        assert!(host.volumes_from.is_none());
        assert!(host.pid_mode.is_none());
        assert!(host.ipc_mode.is_none());
        assert_eq!(host.nano_cpus, Some(1_250_000_000));
        assert_eq!(host.memory, Some(128 * 1024 * 1024));
        assert_eq!(host.memory_swap, host.memory);
        assert_eq!(host.pids_limit, Some(512));
    }

    #[test]
    fn archive_uses_private_files_and_keeps_the_token_out_of_the_spec() {
        let request = request();
        let archive = bootstrap_archive(&request.spec, "test-only-registration-token").unwrap();
        let mut tar = tar::Archive::new(archive.as_slice());
        let mut payloads = HashMap::new();
        for entry in tar.entries().unwrap() {
            let mut entry = entry.unwrap();
            assert_eq!(entry.header().mode().unwrap(), 0o600);
            assert_eq!(entry.header().uid().unwrap(), WORKER_UID);
            assert_eq!(entry.header().gid().unwrap(), WORKER_UID);
            let filename = entry.path().unwrap().into_owned();
            let mut text = String::new();
            entry.read_to_string(&mut text).unwrap();
            payloads.insert(filename, text);
        }
        assert_eq!(payloads.len(), 2);
        let body = payloads.get(Path::new("worker.toml")).unwrap();
        assert!(!body.contains("test-only-registration-token"));
        let decoded: WorkerSpec = toml::from_str(body).unwrap();
        assert_eq!(decoded.target, request.spec.target);
        assert_eq!(
            decoded.registration_token_file,
            Path::new(REGISTRATION_TOKEN_PATH)
        );
        assert_eq!(
            payloads.get(Path::new("registration-token")).unwrap(),
            "test-only-registration-token"
        );
    }

    #[test]
    fn unknown_free_metrics_remain_unknown_and_missing_limits_reject_capacity() {
        let mut info = SystemInfo {
            os_type: Some("linux".into()),
            architecture: Some("aarch64".into()),
            ncpu: Some(4),
            mem_total: Some(1024 * 1024 * 1024),
            memory_limit: Some(true),
            swap_limit: Some(true),
            cpu_cfs_quota: Some(true),
            pids_limit: Some(true),
            ..Default::default()
        };
        let capacity = host_capacity(info.clone()).unwrap();
        assert_eq!(capacity.architecture, Architecture::Arm64);
        assert_eq!(capacity.total.cpu_millis, 4000);
        assert_eq!(capacity.free_memory_bytes, None);
        assert_eq!(capacity.free_disk_bytes, None);

        info.cpu_cfs_quota = Some(false);
        assert!(host_capacity(info).is_err());
    }

    #[test]
    fn inventory_preserves_registration_scope_and_cleanup_rechecks_it() {
        let labels: HashMap<String, String> = HashMap::from([
            (INSTANCE.into(), "test-instance".into()),
            (KIND.into(), "worker".into()),
            (NAME.into(), "worker-1".into()),
            (POOL.into(), "pool-1".into()),
            (TARGET.into(), "org/old-repo".into()),
            (CPU.into(), "100".into()),
            (MEMORY.into(), "1024".into()),
        ]);
        let worker = managed_worker(
            ContainerSummary {
                id: Some("container-1".into()),
                labels: Some(labels.clone()),
                state: Some(ContainerSummaryStateEnum::CREATED),
                ..Default::default()
            },
            "test-instance",
        )
        .unwrap();
        assert_eq!(worker.target.repository(), Some("old-repo"));
        assert_eq!(worker.phase, WorkerPhase::Created);

        let mut container = ContainerInspectResponse {
            id: Some(worker.id.clone()),
            config: Some(ContainerConfig {
                labels: Some(labels),
                ..Default::default()
            }),
            state: Some(ContainerState {
                status: Some(ContainerStateStatusEnum::CREATED),
                running: Some(false),
                restarting: Some(false),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(check_inactive_worker(&container, &worker, "test-instance").is_ok());
        container.state.as_mut().unwrap().status = Some(ContainerStateStatusEnum::EXITED);
        assert!(check_inactive_worker(&container, &worker, "test-instance").is_ok());
        assert!(check_inactive_worker(&container, &worker, "other-instance").is_err());

        container.state.as_mut().unwrap().running = Some(true);
        assert!(check_inactive_worker(&container, &worker, "test-instance").is_err());
        container.state.as_mut().unwrap().running = Some(false);
        container
            .config
            .as_mut()
            .unwrap()
            .labels
            .as_mut()
            .unwrap()
            .insert(TARGET.into(), "org/new-repo".into());
        assert!(check_inactive_worker(&container, &worker, "test-instance").is_err());
    }
}
