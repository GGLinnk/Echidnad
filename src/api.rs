use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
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
use echidnad_core::ManagedWorker;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::{
    config::Pool,
    manager::{Manager, Plan, Reconciliation},
};

const OPENAPI: &str = include_str!("../docs/openapi.yaml");
const LOCKFILE: &str = include_str!("../Cargo.lock");

struct ApiState {
    manager: Arc<Manager>,
    ready: Arc<AtomicBool>,
    versions: Versions,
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
    }))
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
    tokio::spawn(async move { state.manager.reconcile().await })
        .await
        .map_err(|_| ApiError::internal())?
        .map(Json)
        .map_err(|_| {
            ApiError::unavailable("Reconciliation could not complete. Run echidnad doctor.")
        })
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
    tokio::spawn(async move { state.manager.cleanup(&name).await })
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
