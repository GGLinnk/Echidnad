use std::{fs, path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use chimera::{
    cache::scope::ScopeRegistry,
    config::{
        ChimeraPaths, OAuthCredentials, RunnerCredentials, RunnerInfo, load_runner_credentials,
        private_key_to_rsa_params, save_runner_credentials,
    },
    daemon::{DaemonState, RunnerPhase},
    github::registration::unregister,
    runner::Runner,
};
use echidnad_core::{GitHubTarget, Lifecycle, WorkerSpec};
use rsa::{RsaPrivateKey, rand_core::OsRng};
use serde_json::json;
use tempfile::tempdir;
use tokio::{sync::watch, time::timeout};
use tokio_util::sync::CancellationToken;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_partial_json, body_string_contains, header, method, path},
};

const NAME: &str = "echidnad-probe";
const RUNNER_AUTH: &str = "Bearer local-runner-token";
const JOB_AUTH: &str = "Bearer local-job-token";
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn public_library_connects_and_drains_a_persistent_runner() -> Result<()> {
    let server = mock_broker_session().await;
    let root = tempdir()?;
    let (runner, state) = registered_runner(root.path(), &server)?;
    let poll = Mock::given(method("GET"))
        .and(path("/message"))
        .and(header("authorization", RUNNER_AUTH))
        .respond_with(ResponseTemplate::new(202).set_delay(Duration::from_secs(10)))
        .expect(1)
        .mount_as_scoped(&server)
        .await;
    let (drain, receiver) = watch::channel(false);
    let worker = tokio::spawn(runner.start(receiver));
    timeout(STOP_TIMEOUT, poll.wait_until_satisfied()).await?;
    assert_eq!(
        state.snapshot().await.runners[NAME].phase,
        RunnerPhase::Idle
    );
    drain.send_replace(true);
    timeout(STOP_TIMEOUT, worker).await???;
    assert_eq!(
        state.snapshot().await.runners[NAME].phase,
        RunnerPhase::Stopping
    );
    let requests = server.received_requests().await.unwrap().len();
    unregister(NAME, root.path()).await?;
    assert_eq!(server.received_requests().await.unwrap().len(), requests);
    assert!(!root.path().join("runners").join(NAME).exists());
    Ok(())
}

#[tokio::test]
async fn persistent_runner_executes_and_cleans_up_a_shell_job() -> Result<()> {
    exercise_shell_job(false).await
}

#[tokio::test]
#[ignore = "requires Node.js 20 and 24 paths and a Docker-free worker environment"]
async fn echidnad_worker_executes_and_cleans_up_a_shell_job() -> Result<()> {
    exercise_shell_job(true).await
}

async fn exercise_shell_job(use_echidnad_worker: bool) -> Result<()> {
    let server = mock_broker_session().await;
    let root = tempdir()?;
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    let paths = ChimeraPaths::new(root.path().to_path_buf());
    stage_node_runtime_paths(&paths.externals_dir(), use_echidnad_worker)?;
    save_runner_credentials(&paths.runners_dir(), NAME, &test_credentials(&server)?)?;
    let mode = if use_echidnad_worker {
        "worker"
    } else {
        "upstream"
    };
    let job_id = format!("echidnad-probe-job-{mode}-{}", std::process::id());
    let job_request = json!({"runner_request_id": "request-001", "run_service_url": server.uri()});
    let shell = r#"test "$PWD" -ef "$GITHUB_WORKSPACE"
test "$GITHUB_REPOSITORY" = 'example/project'
test ! -e "$RUNNER_TEMP/../../registration-token"
result=$((21 * 2))
printf '%s\n' "$result" > "$RUNNER_TEMP/../../job-proof"
printf 'shell result %s\n' "$result""#;
    let manifest = json!({
        "plan": {"planId": "plan-001"},
        "jobId": job_id,
        "timeline": {"id": "timeline-001"},
        "steps": [{
            "id": "step-001",
            "displayNameToken": "Run a shell step",
            "reference": {"name": "script", "type": "script"},
            "inputs": {"script": shell, "shell": "bash"}
        }],
        "resources": {"endpoints": [{
            "name": "SystemVssConnection",
            "url": server.uri(),
            "authorization": {"scheme": "OAuth", "parameters": {"AccessToken": "local-job-token"}}
        }]},
        "contextData": {"github": {"repository": "example/project", "ref": "refs/heads/main"}}
    });
    Mock::given(method("GET"))
        .and(path("/message"))
        .and(header("authorization", RUNNER_AUTH))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "messageId": 1,
            "messageType": "RunnerJobRequest",
            "body": job_request.to_string()
        })))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/message"))
        .respond_with(ResponseTemplate::new(202).set_delay(Duration::from_secs(30)))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/acknowledge"))
        .and(header("authorization", RUNNER_AUTH))
        .and(body_partial_json(json!({"runnerRequestId": "request-001"})))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/acquirejob"))
        .and(header("authorization", RUNNER_AUTH))
        .and(body_partial_json(json!({"jobMessageId": "request-001"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(manifest))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/_apis/pipelines/workflows/plan-001/logs"))
        .and(header("authorization", JOB_AUTH))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": 1})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/_apis/pipelines/workflows/plan-001/logs/1"))
        .and(header("authorization", JOB_AUTH))
        .and(body_string_contains("shell result 42"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(path(
            "/_apis/pipelines/workflows/plan-001/timelines/timeline-001/records",
        ))
        .and(header("authorization", JOB_AUTH))
        .respond_with(ResponseTemplate::new(200))
        .expect(2)
        .mount(&server)
        .await;
    let completion = Mock::given(method("POST"))
        .and(path("/completejob"))
        .and(header("authorization", JOB_AUTH))
        .and(body_partial_json(json!({
            "planId": "plan-001",
            "jobId": job_id,
            "conclusion": "succeeded"
        })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount_as_scoped(&server)
        .await;

    let registration_token_file = root.path().join("registration-token");
    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();
    let runner_paths = paths.clone();
    let worker = if use_echidnad_worker {
        use std::{io::Write, os::unix::fs::OpenOptionsExt};

        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&registration_token_file)?
            .write_all(b"unused-test-registration-token\n")?;
        let spec = WorkerSpec {
            name: NAME.into(),
            target: GitHubTarget::parse("example/project")?,
            labels: Vec::new(),
            lifecycle: Lifecycle::Persistent,
            state_dir: root.path().to_path_buf(),
            registration_token_file: registration_token_file.clone(),
        };
        tokio::spawn(echidnad_chimera::run_worker(spec, worker_shutdown))
    } else {
        let (runner, _) = load_runner(runner_paths)?;
        tokio::spawn(async move {
            let (drain, receiver) = watch::channel(false);
            let run = runner.start(receiver);
            tokio::pin!(run);
            tokio::select! {
                result = &mut run => result,
                () = worker_shutdown.cancelled() => {
                    drain.send_replace(true);
                    run.await
                }
            }
        })
    };
    let finished = timeout(Duration::from_secs(15), completion.wait_until_satisfied()).await;
    shutdown.cancel();
    let exit = timeout(STOP_TIMEOUT, worker).await??;
    if let Err(error) = &exit {
        eprintln!("Worker startup or loop exited with error: {error:#}");
    }
    exit?;
    finished.context("Chimera did not report a successful job conclusion")?;

    // The shell computes and writes this external proof. Chimera must remove
    // the remaining job directories before closing the runner session.
    assert_eq!(fs::read_to_string(root.path().join("job-proof"))?, "42\n");
    assert!(!paths.work_dir().join(NAME).exists());
    assert!(!paths.tmp_dir().join(NAME).exists());
    assert!(paths.runner_dir(NAME).is_dir());
    assert!(!registration_token_file.exists());
    Ok(())
}

async fn mock_broker_session() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "local-runner-token",
            "expires_in": 3600
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/session"))
        .and(header("authorization", RUNNER_AUTH))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"sessionId": "test-session"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/session"))
        .and(header("authorization", RUNNER_AUTH))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    server
}

fn registered_runner(root: &Path, server: &MockServer) -> Result<(Runner, Arc<DaemonState>)> {
    let paths = ChimeraPaths::new(root.to_path_buf());
    save_runner_credentials(&paths.runners_dir(), NAME, &test_credentials(server)?)?;
    load_runner(paths)
}

fn test_credentials(server: &MockServer) -> Result<RunnerCredentials> {
    Ok(RunnerCredentials {
        info: RunnerInfo {
            agent_id: 42,
            agent_name: NAME.into(),
            pool_id: 1,
            server_url: server.uri(),
            server_url_v2: server.uri(),
            git_hub_url: "https://github.com/example/project".into(),
            work_folder: "_work".into(),
            use_v2_flow: true,
        },
        oauth: OAuthCredentials {
            scheme: "OAuth".into(),
            client_id: "echidnad-probe-local-only".into(),
            authorization_url: format!("{}/token", server.uri()),
        },
        rsa_params: private_key_to_rsa_params(&RsaPrivateKey::new(&mut OsRng, 2048)?)?,
    })
}

fn load_runner(paths: ChimeraPaths) -> Result<(Runner, Arc<DaemonState>)> {
    let credentials = load_runner_credentials(&paths.runners_dir(), NAME)?;
    let state = Arc::new(DaemonState::new(&[NAME.into()]));
    let runner = Runner::with_state(
        NAME.into(),
        credentials,
        paths,
        Arc::clone(&state),
        0,
        Arc::new(ScopeRegistry::default()),
        CancellationToken::new(),
    );
    Ok((runner, state))
}

fn stage_node_runtime_paths(externals: &Path, actual_node: bool) -> Result<()> {
    let platform = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => "linux-x64",
        ("linux", "aarch64") => "linux-arm64",
        ("macos", "x86_64") => "darwin-x64",
        ("macos", "aarch64") => "darwin-arm64",
        (os, arch) => anyhow::bail!("unsupported Chimera test platform {os}/{arch}"),
    };
    for major in [20, 24] {
        let bin = externals.join(format!("node{major}-{platform}/bin"));
        fs::create_dir_all(&bin)?;
        if actual_node {
            let variable = format!("ECHIDNAD_TEST_NODE{major}");
            let runtime = std::env::var_os(&variable).with_context(|| {
                format!("set {variable} to an installed Node.js {major} binary")
            })?;
            std::os::unix::fs::symlink(fs::canonicalize(runtime)?, bin.join("node"))?;
        } else {
            // Chimera looks for both runtimes for every job. The shell doesn't use them.
            // Non-executable markers keep CI offline and fail if Node is ever selected.
            fs::write(bin.join("node"), [])?;
        }
    }
    Ok(())
}
