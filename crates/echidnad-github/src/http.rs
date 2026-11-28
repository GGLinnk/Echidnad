use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, bail, ensure};
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{Client, Method, Response, StatusCode, Url};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::sync::Mutex;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const MIN_RATE_BACKOFF: Duration = Duration::from_secs(60);

pub(crate) struct GitHubHttp {
    client: Client,
    base: Url,
    blocked_until: Mutex<Instant>,
}

impl GitHubHttp {
    pub(crate) fn new(token: SecretString, base: Url, https_only: bool) -> Result<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let value = token.expose_secret().trim();
        ensure!(
            !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_graphic()),
            "GitHub token must be a nonempty HTTP bearer credential"
        );
        let mut authorization = HeaderValue::from_str(&format!("Bearer {value}"))
            .map_err(|_| anyhow::anyhow!("invalid GitHub bearer credential"))?;
        authorization.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, authorization);
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        headers.insert(
            "X-GitHub-Api-Version",
            HeaderValue::from_static("2026-03-10"),
        );
        let client = Client::builder()
            .default_headers(headers)
            .user_agent(concat!("echidnad/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(5))
            .timeout(REQUEST_TIMEOUT)
            .https_only(https_only)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .context("could not initialize GitHub HTTPS client")?;
        Ok(Self {
            client,
            base,
            blocked_until: Mutex::new(Instant::now()),
        })
    }

    pub(crate) async fn send(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, &str)],
        operation: &str,
    ) -> Result<Response> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("GitHub base URL has a hierarchical path")
            .pop_if_empty()
            .extend(path);

        // Serialize GitHub requests so concurrent reconcile operations share rate-limit backoff.
        let mut blocked_until = self.blocked_until.lock().await;
        let remaining = blocked_until.saturating_duration_since(Instant::now());
        ensure!(
            remaining.is_zero(),
            "GitHub rate limit prevents {operation} for another {} seconds",
            remaining.as_secs().saturating_add(1)
        );
        let mut response = self
            .client
            .request(method, url)
            .query(query)
            .send()
            .await
            .map_err(|error| error.without_url())
            .with_context(|| format!("GitHub {operation} request failed"))?;
        let retry_after = numeric_header(response.headers(), RETRY_AFTER.as_str());
        let exhausted = numeric_header(response.headers(), "x-ratelimit-remaining") == Some(0);
        let reset = numeric_header(response.headers(), "x-ratelimit-reset");
        let status = response.status();
        let secondary_limit = status == StatusCode::FORBIDDEN
            && !exhausted
            && (retry_after.is_some() || is_rate_limit_error(&mut response).await);
        let rate_limited = secondary_limit || status == StatusCode::TOO_MANY_REQUESTS;
        let now = Instant::now();
        if exhausted || rate_limited {
            let delay = backoff(
                exhausted.then_some(reset).flatten(),
                retry_after,
                unix_now(),
            );
            *blocked_until = now.checked_add(delay).unwrap_or(now + MIN_RATE_BACKOFF);
            if rate_limited || status == StatusCode::FORBIDDEN {
                bail!(
                    "GitHub rate limit blocked {operation} for {} seconds",
                    delay.as_secs()
                );
            }
        }
        Ok(response)
    }
}

fn numeric_header(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers.get(name)?.to_str().ok()?.parse().ok()
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn backoff(reset: Option<u64>, retry_after: Option<u64>, now: u64) -> Duration {
    let reset_seconds = reset.map(|value| value.saturating_sub(now).saturating_add(1));
    let delay = reset_seconds.into_iter().chain(retry_after).max();
    delay.map_or(MIN_RATE_BACKOFF, |value| Duration::from_secs(value.max(1)))
}

async fn is_rate_limit_error(response: &mut Response) -> bool {
    #[derive(Deserialize)]
    struct ErrorResponse {
        message: String,
    }

    // GitHub can report a secondary limit in the body alone. Never include that body in an error.
    let body = read_body(response, 16 * 1024).await;
    body.ok()
        .and_then(|body| serde_json::from_slice::<ErrorResponse>(&body).ok())
        .is_some_and(|body| body.message.to_ascii_lowercase().contains("rate limit"))
}

pub(crate) fn require_status(
    response: &Response,
    expected: StatusCode,
    operation: &str,
) -> Result<()> {
    let status = response.status();
    if status == expected {
        return Ok(());
    }
    let hint = match status {
        StatusCode::UNAUTHORIZED => "verify or replace the manager credential",
        StatusCode::FORBIDDEN => {
            "verify the credential permissions, organization policies, and SSO access"
        }
        StatusCode::NOT_FOUND => "verify the target and its visibility to the manager credential",
        StatusCode::UNPROCESSABLE_ENTITY => "verify the target state and runner eligibility",
        status if status.is_server_error() => "GitHub reported a server failure",
        _ => "GitHub returned an unexpected response status",
    };
    bail!(
        "GitHub {operation} failed with HTTP {}. {hint}",
        status.as_u16()
    );
}

async fn read_body(response: &mut Response, limit: usize) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| error.without_url())?
    {
        ensure!(
            chunk.len() <= limit - body.len(),
            "GitHub response exceeded {limit} bytes"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

pub(crate) async fn decode<T: DeserializeOwned>(
    mut response: Response,
    operation: &str,
) -> Result<T> {
    let body = read_body(&mut response, MAX_RESPONSE_BYTES)
        .await
        .with_context(|| format!("could not read GitHub {operation} response"))?;
    serde_json::from_slice(&body)
        .map_err(|_| anyhow::anyhow!("GitHub {operation} returned an invalid response body"))
}
