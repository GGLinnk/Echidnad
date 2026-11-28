use std::collections::HashSet;

use anyhow::{Context, Result, ensure};
use echidnad_core::GitHubTarget;
use reqwest::{Method, StatusCode};
use serde::{Deserialize, de::DeserializeOwned};

use crate::http::{decode, require_status};
use crate::{GitHubBackend, has_next_page};

const DISCOVERY_LIMIT: usize = 20;

/// A bounded first page of GitHub targets visible to the authenticated user.
pub struct TargetSuggestions {
    pub targets: Vec<GitHubTarget>,
    pub more: bool,
}

impl GitHubBackend {
    pub async fn discover_repositories(&self) -> Result<TargetSuggestions> {
        let (repositories, more) = self.repository_candidates().await?;
        let mut targets = Vec::with_capacity(repositories.len());
        for repository in repositories {
            let target = GitHubTarget::parse(&repository.full_name)
                .context("GitHub returned an invalid repository name")?;
            ensure!(
                target.repository().is_some(),
                "GitHub returned an invalid repository name"
            );
            targets.push(target);
        }
        Ok(TargetSuggestions { targets, more })
    }

    pub async fn discover_organizations(&self) -> Result<TargetSuggestions> {
        let memberships = self
            .discovery_page::<Organization>(&["user", "orgs"], &[], "discover organizations")
            .await;
        if let Ok((organizations, more)) = &memberships
            && !organizations.is_empty()
        {
            let targets = organizations
                .iter()
                .map(|organization| organization_target(&organization.login))
                .collect::<Result<_>>()?;
            return Ok(TargetSuggestions {
                targets,
                more: *more,
            });
        }

        // Visible repository owners can supply suggestions when a fine-grained
        // token's membership list is empty.
        let (repositories, more) = match self.repository_candidates().await {
            Ok(candidates) => candidates,
            Err(error) => return Err(memberships.err().unwrap_or(error)),
        };
        let mut seen = HashSet::new();
        let mut targets = Vec::new();
        for repository in repositories {
            if repository.owner.kind == "Organization" {
                let target = organization_target(&repository.owner.login)?;
                if seen.insert(target.clone()) {
                    targets.push(target);
                }
            }
        }
        Ok(TargetSuggestions { targets, more })
    }

    pub async fn check_demand_access(&self, target: &GitHubTarget) -> Result<()> {
        let repository = target
            .repository()
            .context("demand polling requires a repository target")?;
        let operation = "check read access to workflow runs";
        let response = self
            .http
            .send(
                Method::GET,
                &["repos", target.owner(), repository, "actions", "runs"],
                &[("per_page", "1")],
                operation,
            )
            .await?;
        require_status(&response, StatusCode::OK, operation)
    }

    async fn repository_candidates(&self) -> Result<(Vec<Repository>, bool)> {
        self.discovery_page(
            &["user", "repos"],
            &[("sort", "updated"), ("direction", "desc")],
            "discover repositories",
        )
        .await
    }

    async fn discovery_page<T: DeserializeOwned>(
        &self,
        path: &[&str],
        filters: &[(&str, &str)],
        operation: &str,
    ) -> Result<(Vec<T>, bool)> {
        let per_page = DISCOVERY_LIMIT.to_string();
        let mut query = filters.to_vec();
        query.push(("per_page", per_page.as_str()));
        let response = self.http.send(Method::GET, path, &query, operation).await?;
        require_status(&response, StatusCode::OK, operation)?;
        let more = has_next_page(&response)?;
        let rows = decode::<Vec<T>>(response, operation).await?;
        ensure!(
            rows.len() <= DISCOVERY_LIMIT,
            "GitHub {operation} returned an invalid page size"
        );
        Ok((rows, more))
    }
}

fn organization_target(login: &str) -> Result<GitHubTarget> {
    let target =
        GitHubTarget::parse(login).context("GitHub returned an invalid organization name")?;
    ensure!(
        target.repository().is_none(),
        "GitHub returned an invalid organization name"
    );
    Ok(target)
}

#[derive(Deserialize)]
struct Organization {
    login: String,
}

#[derive(Deserialize)]
struct Repository {
    full_name: String,
    owner: RepositoryOwner,
}

#[derive(Deserialize)]
struct RepositoryOwner {
    login: String,
    #[serde(rename = "type")]
    kind: String,
}
