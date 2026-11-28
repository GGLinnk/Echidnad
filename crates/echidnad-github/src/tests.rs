use secrecy::ExposeSecret;
use serde_json::{Value, json};
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;

const MANAGER_TOKEN: &str = "github_pat_fixture";
const REGISTRATION_TOKEN: &str = "runner-registration-fixture";
const RUNNER_PATH: &str = "/repos/example/project/actions/runners";
const RUNS_PATH: &str = "/repos/example/project/actions/runs";

fn backend(server: &MockServer) -> GitHubBackend {
    GitHubBackend {
        http: GitHubHttp::new(MANAGER_TOKEN.into(), server.uri().parse().unwrap(), false).unwrap(),
    }
}

fn repository() -> GitHubTarget {
    GitHubTarget::parse("example/project").unwrap()
}

fn runner(id: u64, name: &str, status: &str, busy: bool) -> Value {
    json!({"id": id, "name": name, "status": status, "busy": busy, "labels": [{"name": "Linux"}]})
}

async fn register_mock(server: &MockServer, registration_path: &str) {
    Mock::given(method("POST"))
        .and(path(registration_path))
        .and(header("authorization", format!("Bearer {MANAGER_TOKEN}")))
        .and(header("x-github-api-version", "2026-03-10"))
        .respond_with(
            ResponseTemplate::new(201).set_body_json(json!({"token": REGISTRATION_TOKEN})),
        )
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn repository_and_organization_mint_scope_specific_registration_credentials() {
    let server = MockServer::start().await;
    register_mock(&server, &format!("{RUNNER_PATH}/registration-token")).await;
    register_mock(&server, "/orgs/example/actions/runners/registration-token").await;
    let backend = backend(&server);
    let registration: &dyn RunnerRegistrationAuth = &backend;
    let org = GitHubTarget::parse("example").unwrap();
    for target in [repository(), org] {
        let token = registration.registration_token(&target).await.unwrap();
        assert_eq!(token.expose_secret(), REGISTRATION_TOKEN);
        assert!(!format!("{token:?}").contains(REGISTRATION_TOKEN));
    }
}

#[tokio::test]
async fn runner_listing_paginates_without_following_response_urls() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(RUNNER_PATH))
        .and(query_param("page", "1"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Link", "<http://example.invalid/transmit>; rel=\"next\"")
                .set_body_json(
                    json!({"total_count": 2, "runners": [runner(1, "first", "online", true)]}),
                ),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(RUNNER_PATH))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "total_count": 2, "runners": [runner(2, "second", "offline", false)]
        })))
        .expect(1)
        .mount(&server)
        .await;
    let runners = backend(&server).runners(&repository()).await.unwrap();
    assert_eq!(runners.len(), 2);
    assert!(runners[0].online && runners[0].busy);
    assert_eq!(runners[0].labels, ["Linux"]);
    assert!(!runners[1].online && !runners[1].busy);
}

#[tokio::test]
async fn incomplete_runner_list_is_rejected() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(RUNNER_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"total_count": 2, "runners": []})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let error = backend(&server).runners(&repository()).await.unwrap_err();
    assert!(format!("{error:#}").contains("incomplete listing"));
}

#[tokio::test]
async fn deletion_404_is_verified_against_runner_visibility() {
    let server = MockServer::start().await;
    for id in [1, 2] {
        Mock::given(method("DELETE"))
            .and(path(format!("{RUNNER_PATH}/{id}")))
            .respond_with(ResponseTemplate::new(404))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path(RUNNER_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "total_count": 1, "runners": [runner(2, "second", "offline", false)]
        })))
        .expect(2)
        .mount(&server)
        .await;
    let backend = backend(&server);
    backend.delete_runner(&repository(), 1).await.unwrap();
    let error = backend.delete_runner(&repository(), 2).await.unwrap_err();
    assert!(error.to_string().contains("HTTP 404"));
}

#[tokio::test]
async fn demand_checks_active_runs_once_at_the_latest_observed_attempt() {
    let server = MockServer::start().await;
    for (status, attempt) in [("queued", 1), ("in_progress", 2)] {
        Mock::given(method("GET"))
            .and(path(RUNS_PATH))
            .and(query_param("status", status))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "total_count": 1, "workflow_runs": [{"id": 8, "run_attempt": attempt}]
            })))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path(format!("{RUNS_PATH}/8/attempts/2/jobs")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "total_count": 3,
            "jobs": [
                {"id": 5, "status": "queued", "labels": ["self-hosted", "echidnad"], "runner_id": null},
                {"id": 6, "status": "queued", "labels": ["echidnad"], "runner_id": 199},
                {"id": 7, "status": "in_progress", "labels": ["echidnad"], "runner_id": 194}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;
    let jobs = backend(&server).queued_jobs(&repository()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id, 5);
    assert_eq!(jobs[0].target, repository());
    assert_eq!(jobs[0].labels, ["self-hosted", "echidnad"]);
}

#[tokio::test]
async fn demand_above_request_budget_fails_without_fetching_jobs() {
    let server = MockServer::start().await;
    let runs: Vec<_> = (1..=MAX_DEMAND_REQUESTS)
        .map(|id| json!({"id": id, "run_attempt": 1}))
        .collect();
    for (status, runs) in [("queued", runs), ("in_progress", vec![])] {
        Mock::given(method("GET"))
            .and(path(RUNS_PATH))
            .and(query_param("status", status))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "total_count": runs.len(), "workflow_runs": runs
            })))
            .expect(1)
            .mount(&server)
            .await;
    }
    let error = backend(&server)
        .queued_jobs(&repository())
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("too many active GitHub runs"));
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn rate_limit_cooldown_suppresses_a_second_network_request() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(RUNNER_PATH))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({
            "message": format!("You have exceeded a secondary rate limit for {MANAGER_TOKEN}")
        })))
        .expect(1)
        .mount(&server)
        .await;
    let backend = backend(&server);
    for _ in 0..2 {
        let error = backend.runners(&repository()).await.unwrap_err();
        let rendered = format!("{error:#}");
        assert!(rendered.contains("rate limit"));
        assert!(!rendered.contains(MANAGER_TOKEN));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn successful_rate_limit_lookup_maps_primary_quota() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/rate_limit"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "resources": {"core": {"limit": 5_000, "remaining": 4_999, "reset": 1_234_567_891}}
        })))
        .expect(1)
        .mount(&server)
        .await;
    assert_eq!(
        backend(&server).rate_limit().await.unwrap(),
        RateLimit {
            limit: 5_000,
            remaining: 4_999,
            reset_unix_seconds: 1_234_567_891
        },
    );
}

#[tokio::test]
async fn redirect_cannot_replay_authenticated_requests() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(RUNNER_PATH))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", "/unexpected"))
        .expect(1)
        .mount(&server)
        .await;
    let error = backend(&server).runners(&repository()).await.unwrap_err();
    assert!(format!("{error:#}").contains("HTTP 302"));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn repository_discovery_returns_a_bounded_first_page() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/user/repos"))
        .and(query_param("per_page", "20"))
        .and(query_param("sort", "updated"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Link", "<http://example.invalid/next>; rel=\"next\"")
                .set_body_json(json!([{
                    "full_name": "Example/Project",
                    "owner": {"login": "Example", "type": "Organization"}
                }])),
        )
        .expect(1)
        .mount(&server)
        .await;
    let suggestions = backend(&server).discover_repositories().await.unwrap();
    assert_eq!(suggestions.targets, [repository()]);
    assert!(suggestions.more);
}

#[tokio::test]
async fn organization_discovery_uses_memberships_when_available() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/user/orgs"))
        .and(query_param("per_page", "20"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"login": "Example"}])))
        .expect(1)
        .mount(&server)
        .await;
    let suggestions = backend(&server).discover_organizations().await.unwrap();
    assert_eq!(
        suggestions.targets,
        [GitHubTarget::parse("example").unwrap()]
    );
    assert!(!suggestions.more);
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn organization_discovery_falls_back_to_visible_repository_owners() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/user/orgs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/user/repos"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"full_name": "Example/Project", "owner": {"login": "Example", "type": "Organization"}},
            {"full_name": "Example/Other", "owner": {"login": "Example", "type": "Organization"}},
            {"full_name": "User/Project", "owner": {"login": "User", "type": "User"}}
        ])))
        .expect(1)
        .mount(&server)
        .await;
    let suggestions = backend(&server).discover_organizations().await.unwrap();
    assert_eq!(
        suggestions.targets,
        [GitHubTarget::parse("example").unwrap()]
    );
    assert!(!suggestions.more);
}

#[tokio::test]
async fn demand_access_check_uses_a_single_read_request() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(RUNS_PATH))
        .and(query_param("per_page", "1"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    backend(&server)
        .check_demand_access(&repository())
        .await
        .unwrap();
}
