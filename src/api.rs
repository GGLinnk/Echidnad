use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{Next, from_fn, from_fn_with_state},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use echidnad_core::{HostCapacity, ManagedWorker, WorkerImageStatus};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpListener,
    sync::{Mutex, Semaphore},
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

use crate::{
    config::Pool,
    manager::{Manager, Plan, Reconciliation},
};

const OPENAPI: &str = include_str!("../docs/openapi.yaml");
const LOCKFILE: &str = include_str!("../Cargo.lock");
const CAPABILITY_REFRESH: Duration = Duration::from_secs(15);
const CAPABILITY_DEADLINE: Duration = Duration::from_secs(6);
const CAPABILITY_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const CAPABILITY_REQUESTS: usize = 20;

struct ApiState {
    manager: Arc<Manager>,
    ready: Arc<AtomicBool>,
    versions: Versions,
    runtime: Mutex<Option<(Instant, RuntimeObservation)>>,
    mutation: Arc<Semaphore>,
}

pub async fn serve(
    listener: TcpListener,
    manager: Arc<Manager>,
    token: SecretString,
    ready: Arc<AtomicBool>,
    shutdown: CancellationToken,
) -> Result<()> {
    let protected = Router::new()
        .route("/v1/openapi.yaml", get(openapi))
        .route("/v1/versions", get(versions))
        .route("/v1/capabilities", get(capabilities))
        .route("/v1/config", get(config))
        .route("/v1/config/validation", get(validate_config))
        .route("/v1/pools", get(pools))
        .route("/v1/workers", get(workers))
        .route("/v1/doctor", get(doctor))
        .route("/v1/dry-run", get(dry_run))
        .route("/v1/reconcile", post(reconcile))
        .route("/v1/workers/{name}", delete(cleanup))
        .route_layer(from_fn_with_state(Arc::new(token), require_token));
    let app = Router::new()
        .route("/health", get(health))
        .route("/health/ready", get(readiness))
        .merge(protected)
        .fallback(not_found)
        .layer(from_fn(prevent_caching))
        .with_state(Arc::new(ApiState {
            manager,
            ready,
            versions: build_versions()?,
            runtime: Mutex::new(None),
            mutation: Arc::new(Semaphore::new(1)),
        }));
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
        .context("management API listener failed")
}

async fn require_token(
    State(expected): State<Arc<SecretString>>,
    request: Request,
    next: Next,
) -> Response {
    if authorized(request.headers(), &expected) {
        return next.run(request).await;
    }
    let mut response = ApiError::new(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "A valid management bearer token is required",
    )
    .into_response();
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        "Bearer".parse().expect("valid header"),
    );
    response
}

fn authorized(headers: &HeaderMap, expected: &SecretString) -> bool {
    let values = headers.get_all(header::AUTHORIZATION);
    let mut values = values.iter();
    let Some((scheme, supplied)) = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
    else {
        return false;
    };
    let supplied = supplied.trim_start_matches(' ');
    if supplied.is_empty() || values.next().is_some() || !scheme.eq_ignore_ascii_case("Bearer") {
        return false;
    }
    bool::from(
        supplied
            .as_bytes()
            .ct_eq(expected.expose_secret().as_bytes()),
    )
}

async fn prevent_caching(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("valid header"),
    );
    response
}

async fn health() -> StatusCode {
    StatusCode::OK
}

async fn readiness(State(state): State<Arc<ApiState>>) -> StatusCode {
    if state.ready.load(Ordering::Acquire) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn openapi() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "application/yaml")], OPENAPI)
}

#[derive(Serialize)]
struct Versions {
    name: &'static str,
    version: &'static str,
    dependencies: Vec<DependencyVersion>,
}

#[derive(Serialize)]
struct DependencyVersion {
    name: String,
    version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
}

#[derive(Deserialize)]
struct Lockfile {
    package: Vec<LockedPackage>,
}

#[derive(Deserialize)]
struct LockedPackage {
    name: String,
    version: String,
    source: Option<String>,
}

fn build_versions() -> Result<Versions> {
    let lock: Lockfile = toml::from_str(LOCKFILE).context("reading locked dependency versions")?;
    let dependencies = lock
        .package
        .into_iter()
        .filter(|package| {
            let name = package.name.as_str();
            name == "axum"
                || (cfg!(feature = "runnerd") && name == "runnerd-core")
                || (cfg!(feature = "docker") && name == "bollard")
                || (cfg!(feature = "github") && name == "reqwest")
        })
        .map(|package| DependencyVersion {
            name: package.name,
            version: package.version,
            revision: package.source.and_then(|source| {
                source
                    .strip_prefix("git+")
                    .and_then(|source| source.rsplit_once('#'))
                    .map(|(_, revision)| revision.into())
            }),
        })
        .collect();
    Ok(Versions {
        name: env!("CARGO_PKG_NAME"),
        version: env!("CARGO_PKG_VERSION"),
        dependencies,
    })
}

async fn versions(State(state): State<Arc<ApiState>>) -> Json<Value> {
    Json(json!(state.versions))
}

async fn capabilities(State(state): State<Arc<ApiState>>) -> Json<Value> {
    let runtime = match state.runtime.try_lock() {
        Ok(mut cache) => {
            if let Some((cached_at, observation)) = &*cache
                && cached_at.elapsed() < CAPABILITY_REFRESH
            {
                observation.clone()
            } else {
                let observation = observe_runtime(&state.manager).await;
                *cache = Some((Instant::now(), observation.clone()));
                observation
            }
        }
        Err(_) => RuntimeObservation::unverified(&state.manager.config.pools),
    };
    Json(json!({
        "ready": state.ready.load(Ordering::Acquire),
        "backends": {
            "execution": "chimera",
            "scheduling": cfg!(feature = "runnerd").then_some("runnerd"),
            "provisioning": cfg!(feature = "docker").then_some("docker"),
            "demand_discovery": cfg!(feature = "github").then_some("github"),
        },
        "capabilities": {
            "resource_aware_planning": if cfg!(feature = "runnerd") { "supported" } else { "unavailable" },
            "repository_registration": "unverified",
            "organization_registration": "unverified",
            "persistent_workers": "unverified",
            "strict_ephemeral": "unsupported",
            "jit_registration": "unsupported",
            "automatic_deregistration": "unsupported",
            "scale_up": "unverified",
            "scale_to_zero": "unsupported",
            "graceful_draining": "unsupported",
            "job_cancellation": "unverified",
            "docker_actions": "unsupported",
            "service_containers": "unsupported",
            "docker_builds": "unsupported",
            "untrusted_workflows": "unsupported",
            "cpu_memory_limits": "unverified",
            "network_isolation": "unverified",
            "filesystem_isolation": "unverified",
            "cache": "unsupported",
            "amd64": "unverified",
            "arm64": "unverified",
        },
        "runtime": runtime,
    }))
}

#[derive(Clone, Serialize)]
struct RuntimeObservation {
    docker: Observation,
    cpu_memory_limits: Observation,
    host: Option<HostCapacity>,
    pools: Vec<PoolObservation>,
}

impl RuntimeObservation {
    fn unverified(pools: &[Pool]) -> Self {
        Self {
            docker: Observation::Unverified,
            cpu_memory_limits: Observation::Unverified,
            host: None,
            pools: pools
                .iter()
                .map(|pool| PoolObservation {
                    pool: pool.name.clone(),
                    github_runner_inventory: Observation::Unverified,
                    image: ImageObservation::Unverified,
                })
                .collect(),
        }
    }
}

#[derive(Clone, Serialize)]
struct PoolObservation {
    pool: String,
    github_runner_inventory: Observation,
    image: ImageObservation,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Observation {
    Supported,
    Unavailable,
    Unverified,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum ImageObservation {
    Ready,
    Missing,
    IncompatibleArchitecture,
    Unavailable,
    Unverified,
}

struct RuntimeProbe {
    deadline: Instant,
    remaining: usize,
}

impl RuntimeProbe {
    async fn run<T>(&mut self, check: impl Future<Output = Result<T>>) -> (Observation, Option<T>) {
        let now = Instant::now();
        if self.remaining == 0 || now >= self.deadline {
            return (Observation::Unverified, None);
        }
        self.remaining -= 1;
        let deadline = self.deadline.min(now + CAPABILITY_REQUEST_TIMEOUT);
        match timeout_at(deadline, check).await {
            Ok(Ok(result)) => (Observation::Supported, Some(result)),
            _ => (Observation::Unavailable, None),
        }
    }
}

async fn observe_runtime(manager: &Manager) -> RuntimeObservation {
    let mut probe = RuntimeProbe {
        deadline: Instant::now() + CAPABILITY_DEADLINE,
        remaining: CAPABILITY_REQUESTS,
    };
    let (docker, host) = probe.run(manager.docker.host_capacity()).await;
    let mut github = HashMap::new();
    let mut images = HashMap::new();
    let mut pools = Vec::with_capacity(manager.config.pools.len());
    for pool in &manager.config.pools {
        let github_runner_inventory = if let Some(&observed) = github.get(&pool.target) {
            observed
        } else {
            let (observed, _) = probe.run(manager.github.runners(&pool.target)).await;
            github.insert(&pool.target, observed);
            observed
        };
        let image = match host {
            Some(host)
                if pool
                    .architecture
                    .is_some_and(|arch| arch != host.architecture) =>
            {
                ImageObservation::IncompatibleArchitecture
            }
            Some(host) => {
                if let Some(&observed) = images.get(pool.worker_image.as_str()) {
                    observed
                } else {
                    let check = manager
                        .docker
                        .worker_image_status(&pool.worker_image, host.architecture);
                    let (status, image) = probe.run(check).await;
                    let observed = match (status, image) {
                        (_, Some(WorkerImageStatus::Ready)) => ImageObservation::Ready,
                        (_, Some(WorkerImageStatus::Missing)) => ImageObservation::Missing,
                        (Observation::Unavailable, None) => ImageObservation::Unavailable,
                        (_, None) => ImageObservation::Unverified,
                    };
                    images.insert(pool.worker_image.as_str(), observed);
                    observed
                }
            }
            None => ImageObservation::Unverified,
        };
        pools.push(PoolObservation {
            pool: pool.name.clone(),
            github_runner_inventory,
            image,
        });
    }
    RuntimeObservation {
        docker,
        cpu_memory_limits: if host.is_some() {
            Observation::Supported
        } else {
            Observation::Unverified
        },
        host,
        pools,
    }
}

async fn config(State(state): State<Arc<ApiState>>) -> Json<Value> {
    let config = &state.manager.config;
    Json(json!({
        "api": { "bind": config.api.bind },
        "docker": { "instance": config.docker.instance },
        "limits": config.limits,
        "pools": config.pools,
    }))
}

async fn validate_config(State(state): State<Arc<ApiState>>) -> ApiResult<Json<Value>> {
    state.manager.config.validate().map_err(|_| {
        ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_configuration",
            "The active configuration failed validation. Run echidnad doctor for details.",
        )
    })?;
    Ok(Json(json!({ "valid": true })))
}

async fn pools(State(state): State<Arc<ApiState>>) -> Json<Vec<Pool>> {
    Json(state.manager.config.pools.clone())
}

async fn workers(State(state): State<Arc<ApiState>>) -> ApiResult<Json<Vec<ManagedWorker>>> {
    state
        .manager
        .docker
        .workers()
        .await
        .map(Json)
        .map_err(|_| ApiError::unavailable("Worker inventory is unavailable. Run echidnad doctor."))
}

async fn dry_run(State(state): State<Arc<ApiState>>) -> ApiResult<Json<Plan>> {
    state.manager.plan().await.map(Json).map_err(|_| {
        ApiError::unavailable("Orchestration observations are unavailable. Run echidnad doctor.")
    })
}

async fn doctor(State(state): State<Arc<ApiState>>) -> Json<Vec<crate::Check>> {
    Json(crate::diagnostics(&state.manager).await)
}

async fn reconcile(State(state): State<Arc<ApiState>>) -> ApiResult<Json<Reconciliation>> {
    let permit = state
        .mutation
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::busy())?;
    tokio::spawn(async move {
        let _permit = permit;
        state.manager.reconcile().await
    })
    .await
    .map_err(|_| ApiError::internal())?
    .map(Json)
    .map_err(|_| ApiError::unavailable("Reconciliation could not complete. Run echidnad doctor."))
}

async fn cleanup(
    State(state): State<Arc<ApiState>>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    if name.is_empty()
        || name.len() > 128
        || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_worker_name",
            "Provide the exact worker name from the inventory",
        ));
    }
    let permit = state
        .mutation
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::busy())?;
    tokio::spawn(async move {
        let _permit = permit;
        state.manager.cleanup(&name).await
    })
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(|_| {
            ApiError::new(
                StatusCode::CONFLICT,
                "cleanup_incomplete",
                "Cleanup could not complete. Check that the worker is owned, inactive, and idle before retrying.",
            )
        })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn not_found() -> ApiError {
    ApiError::new(
        StatusCode::NOT_FOUND,
        "not_found",
        "Unknown management endpoint",
    )
}

type ApiResult<T> = std::result::Result<T, ApiError>;

struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: &'static str,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
        }
    }

    fn unavailable(message: &'static str) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "unavailable", message)
    }

    fn busy() -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "mutation_in_progress",
            "A manual reconciliation or cleanup is already in progress",
        )
    }

    fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "The management operation failed. Check the manager logs.",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({ "code": self.code, "message": self.message })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[tokio::test]
    async fn runtime_probe_distinguishes_failure_from_exhausted_budget() {
        let mut probe = RuntimeProbe {
            deadline: Instant::now() + CAPABILITY_DEADLINE,
            remaining: 2,
        };
        assert_eq!(
            probe.run(async { Ok(7) }).await,
            (Observation::Supported, Some(7))
        );
        assert_eq!(
            probe
                .run(async { anyhow::bail!("private upstream error") })
                .await,
            (Observation::Unavailable, None::<()>)
        );
        assert_eq!(
            probe
                .run(async { panic!("exhausted probes must not be polled") })
                .await,
            (Observation::Unverified, None::<()>)
        );
    }

    #[test]
    fn accepts_only_one_matching_bearer_token() {
        let mut headers = HeaderMap::new();
        let expected = SecretString::from("management-secret");
        assert!(!authorized(&headers, &expected));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Basic management-secret"),
        );
        assert!(!authorized(&headers, &expected));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer management-secreu"),
        );
        assert!(!authorized(&headers, &expected));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("bearer management-secret"),
        );
        assert!(authorized(&headers, &expected));
        headers.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer management-secret"),
        );
        assert!(!authorized(&headers, &expected));
    }

    #[test]
    fn includes_actual_locked_versions() -> Result<()> {
        let versions = build_versions()?;
        assert_eq!(versions.version, env!("CARGO_PKG_VERSION"));
        assert!(
            versions
                .dependencies
                .iter()
                .any(|dependency| dependency.name == "axum")
        );
        Ok(())
    }
}
