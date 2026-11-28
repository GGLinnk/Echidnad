//! Manager-side GitHub REST authentication, runner management, and demand discovery.

mod discovery;
mod http;

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use echidnad_core::{
    DemandDiscovery, GitHubRunners, GitHubTarget, QueuedJob, RunnerRecord, RunnerRegistrationAuth,
};
use reqwest::header::LINK;
use reqwest::{Method, Response, StatusCode};
use secrecy::SecretString;
use serde::Deserialize;
use serde::de::DeserializeOwned;

pub use discovery::TargetSuggestions;
use http::{GitHubHttp, decode, require_status};

const API_BASE: &str = "https://api.github.com";
const PAGE_SIZE: usize = 100;
const MAX_RUNNER_REQUESTS: usize = 20;
const MAX_DEMAND_REQUESTS: usize = 64;
const MAX_FILTERED_RUNS: usize = 999;
const DEMAND_TIMEOUT: Duration = Duration::from_secs(30);

pub struct GitHubBackend {
    http: GitHubHttp,
}

/// GitHub's primary REST API request quota for the manager credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct RateLimit {
    pub limit: u64,
    pub remaining: u64,
    pub reset_unix_seconds: u64,
}

impl GitHubBackend {
    pub fn new(token: SecretString) -> Result<Self> {
        Ok(Self {
            http: GitHubHttp::new(token, API_BASE.parse()?, true)?,
        })
    }

    pub async fn rate_limit(&self) -> Result<RateLimit> {
        #[derive(Deserialize)]
        struct Resource {
            limit: u64,
            remaining: u64,
            reset: u64,
        }
        #[derive(Deserialize)]
        struct Resources {
            core: Resource,
        }
        #[derive(Deserialize)]
        struct RateLimits {
            resources: Resources,
        }

        let operation = "read REST API rate limit";
        let response = self
            .http
            .send(Method::GET, &["rate_limit"], &[], operation)
            .await?;
        require_status(&response, StatusCode::OK, operation)?;
        let rate_limit = decode::<RateLimits>(response, operation)
            .await?
            .resources
            .core;
        Ok(RateLimit {
            limit: rate_limit.limit,
            remaining: rate_limit.remaining,
            reset_unix_seconds: rate_limit.reset,
        })
    }

    async fn read_queued_jobs(
        &self,
        target: &GitHubTarget,
        repository: &str,
    ) -> Result<Vec<QueuedJob>> {
        let mut request_budget = MAX_DEMAND_REQUESTS;
        let mut runs = BTreeMap::<u64, u64>::new();
        for status in ["queued", "in_progress"] {
            let listed = self
                .pages(
                    Listing {
                        path: &["repos", target.owner(), repository, "actions", "runs"],
                        filters: &[("status", status)],
                        operation: "list active workflow runs",
                        max_items: MAX_FILTERED_RUNS,
                    },
                    &mut request_budget,
                    |page: RunRows| page.workflow_runs,
                    |run| run.id,
                )
                .await?;
            for run in listed {
                ensure!(
                    run.run_attempt > 0,
                    "GitHub returned an invalid workflow run attempt"
                );
                runs.entry(run.id)
                    .and_modify(|attempt| *attempt = (*attempt).max(run.run_attempt))
                    .or_insert(run.run_attempt);
            }
        }
        ensure!(
            runs.len() <= request_budget,
            "too many active GitHub runs for the bounded demand poll of {target}"
        );

        let mut queued = Vec::new();
        let mut job_ids = HashSet::new();
        for (run, attempt) in runs {
            let listed = self
                .pages(
                    Listing {
                        path: &[
                            "repos",
                            target.owner(),
                            repository,
                            "actions",
                            "runs",
                            &run.to_string(),
                            "attempts",
                            &attempt.to_string(),
                            "jobs",
                        ],
                        filters: &[],
                        operation: "list jobs for an active workflow run attempt",
                        max_items: MAX_DEMAND_REQUESTS * PAGE_SIZE,
                    },
                    &mut request_budget,
                    |page: JobRows| page.jobs,
                    |job| job.id,
                )
                .await?;
            for job in listed {
                if job.status == "queued" && job.runner_id.unwrap_or_default() == 0 {
                    ensure!(
                        job_ids.insert(job.id),
                        "GitHub repeated a queued job across workflow runs"
                    );
                    queued.push(QueuedJob {
                        id: job.id,
                        target: target.clone(),
                        labels: job.labels,
                    });
                }
            }
        }
        Ok(queued)
    }

    async fn pages<P, Row>(
        &self,
        listing: Listing<'_>,
        request_budget: &mut usize,
        rows: fn(P) -> Vec<Row>,
        key: fn(&Row) -> u64,
    ) -> Result<Vec<Row>>
    where
        P: DeserializeOwned,
    {
        let mut all = Vec::new();
        let mut ids = HashSet::new();
        let mut total = None;
        let mut page_number = 1;
        let page_size = PAGE_SIZE.to_string();
        loop {
            ensure!(
                *request_budget > 0,
                "GitHub {} exceeded its request budget",
                listing.operation
            );
            *request_budget -= 1;
            let page = page_number.to_string();
            let mut query = listing.filters.to_vec();
            query.extend([("per_page", page_size.as_str()), ("page", page.as_str())]);
            let response = self
                .http
                .send(Method::GET, listing.path, &query, listing.operation)
                .await?;
            require_status(&response, StatusCode::OK, listing.operation)?;

            let next = has_next_page(&response)?;
            let page: Page<P> = decode(response, listing.operation).await?;
            ensure!(
                page.total_count <= listing.max_items,
                "GitHub {} exceeds the supported listing size of {} items",
                listing.operation,
                listing.max_items
            );
            ensure!(
                page.total_count == *total.get_or_insert(page.total_count),
                "GitHub {} changed during pagination. Retry the observation",
                listing.operation
            );
            let items = rows(page.rows);
            ensure!(
                items.len() <= PAGE_SIZE && (!next || !items.is_empty()),
                "GitHub {} returned an invalid page size",
                listing.operation
            );
            for item in items {
                let id = key(&item);
                ensure!(
                    id > 0 && ids.insert(id),
                    "GitHub {} returned an invalid or duplicate ID",
                    listing.operation
                );
                all.push(item);
            }
            if !next {
                ensure!(
                    all.len() == page.total_count,
                    "GitHub {} returned an incomplete listing",
                    listing.operation
                );
                return Ok(all);
            }
            ensure!(
                all.len() < page.total_count,
                "GitHub {} returned inconsistent pagination",
                listing.operation
            );
            page_number += 1;
        }
    }
}

#[async_trait]
impl GitHubRunners for GitHubBackend {
    async fn runners(&self, target: &GitHubTarget) -> Result<Vec<RunnerRecord>> {
        let mut budget = MAX_RUNNER_REQUESTS;
        let path = runner_path(target);
        let listed = self
            .pages(
                Listing {
                    path: &path,
                    filters: &[],
                    operation: "list runners",
                    max_items: MAX_RUNNER_REQUESTS * PAGE_SIZE,
                },
                &mut budget,
                |page: RunnerRows| page.runners,
                |runner| runner.id,
            )
            .await
            .with_context(|| format!("could not observe GitHub runners for {target}"))?;
        listed.into_iter().map(runner_record).collect()
    }

    async fn delete_runner(&self, target: &GitHubTarget, id: u64) -> Result<()> {
        ensure!(id > 0, "GitHub runner ID must be positive");
        let id_segment = id.to_string();
        let mut path = runner_path(target);
        path.push(&id_segment);
        let operation = "delete runner registration";
        let response = self
            .http
            .send(Method::DELETE, &path, &[], operation)
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            // GitHub also uses 404 to hide resources from credentials without sufficient access.
            let runners = self.runners(target).await?;
            if !runners.iter().any(|runner| runner.id == id) {
                return Ok(());
            }
        }
        require_status(&response, StatusCode::NO_CONTENT, operation)
    }
}

#[async_trait]
impl RunnerRegistrationAuth for GitHubBackend {
    async fn registration_token(&self, target: &GitHubTarget) -> Result<SecretString> {
        let operation = "create runner registration token";
        let mut path = runner_path(target);
        path.push("registration-token");
        let response = self.http.send(Method::POST, &path, &[], operation).await?;
        require_status(&response, StatusCode::CREATED, operation)?;
        let registration: Registration = decode(response, operation).await?;
        ensure!(
            !registration.token.trim().is_empty(),
            "GitHub returned an empty registration token"
        );
        Ok(registration.token.into())
    }
}

#[async_trait]
impl DemandDiscovery for GitHubBackend {
    async fn queued_jobs(&self, target: &GitHubTarget) -> Result<Vec<QueuedJob>> {
        let Some(repository) = target.repository() else {
            bail!(
                "GitHub organization demand discovery for {target} requires explicit eligible repositories and runner-group access"
            );
        };
        tokio::time::timeout(DEMAND_TIMEOUT, self.read_queued_jobs(target, repository))
            .await
            .with_context(|| format!("GitHub demand polling timed out for {target}"))?
            .with_context(|| format!("could not observe GitHub demand for {target}"))
    }
}

fn has_next_page(response: &Response) -> Result<bool> {
    response
        .headers()
        .get_all(LINK)
        .iter()
        .try_fold(false, |next, header| {
            let link = header
                .to_str()
                .context("invalid GitHub pagination header")?;
            Ok(next || link.split(',').any(|part| part.contains("rel=\"next\"")))
        })
}

fn runner_path(target: &GitHubTarget) -> Vec<&str> {
    match target.repository() {
        Some(repository) => vec!["repos", target.owner(), repository, "actions", "runners"],
        None => vec!["orgs", target.owner(), "actions", "runners"],
    }
}

fn runner_record(row: RunnerWire) -> Result<RunnerRecord> {
    let online = match row.status.as_str() {
        "online" => true,
        "offline" => false,
        _ => bail!("GitHub returned an unknown status for runner {}", row.id),
    };
    Ok(RunnerRecord {
        id: row.id,
        name: row.name,
        online,
        busy: row.busy,
        labels: row.labels.into_iter().map(|label| label.name).collect(),
    })
}

struct Listing<'a> {
    path: &'a [&'a str],
    filters: &'a [(&'a str, &'a str)],
    operation: &'a str,
    max_items: usize,
}

#[derive(Deserialize)]
struct Page<T> {
    total_count: usize,
    #[serde(flatten)]
    rows: T,
}

#[derive(Deserialize)]
struct RunnerRows {
    runners: Vec<RunnerWire>,
}

#[derive(Deserialize)]
struct RunRows {
    workflow_runs: Vec<RunWire>,
}

#[derive(Deserialize)]
struct JobRows {
    jobs: Vec<JobWire>,
}

#[derive(Deserialize)]
struct Registration {
    token: String,
}

#[derive(Deserialize)]
struct RunnerWire {
    id: u64,
    name: String,
    status: String,
    busy: bool,
    labels: Vec<RunnerLabel>,
}

#[derive(Deserialize)]
struct RunnerLabel {
    name: String,
}

#[derive(Deserialize)]
struct RunWire {
    id: u64,
    run_attempt: u64,
}

#[derive(Deserialize)]
struct JobWire {
    id: u64,
    status: String,
    labels: Vec<String>,
    runner_id: Option<u64>,
}

#[cfg(test)]
mod tests;
