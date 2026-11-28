use std::{sync::Arc, time::Duration};

use chimera::{
    cache::scope::ScopeRegistry,
    config::{
        ChimeraPaths, OAuthCredentials, RunnerCredentials, RunnerInfo, load_runner_credentials,
        private_key_to_rsa_params, save_runner_credentials,
    },
    daemon::{DaemonState, RunnerPhase},
    github::registration::{GitHubTarget, unregister},
    runner::Runner,
};
use rsa::{RsaPrivateKey, rand_core::OsRng};
use tempfile::tempdir;
use tokio::{sync::watch, time::timeout};
use tokio_util::sync::CancellationToken;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

#[tokio::test]
async fn public_library_connects_and_drains_a_persistent_runner() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    let root = tempdir()?;
    let paths = ChimeraPaths::new(root.path().to_path_buf());
    let name = "echidnad-probe";
    let scope = GitHubTarget::parse("https://github.com/example/project")?;
    let credentials = RunnerCredentials {
        info: RunnerInfo {
            agent_id: 42,
            agent_name: name.into(),
            pool_id: 1,
            server_url: server.uri(),
            server_url_v2: server.uri(),
            git_hub_url: scope.github_url(),
            work_folder: "_work".into(),
            use_v2_flow: true,
        },
        oauth: OAuthCredentials {
            scheme: "OAuth".into(),
            client_id: "echidnad-probe-local-only".into(),
            authorization_url: format!("{}/token", server.uri()),
        },
        rsa_params: private_key_to_rsa_params(&RsaPrivateKey::new(&mut OsRng, 2048)?)?,
    };
    save_runner_credentials(&paths.runners_dir(), name, &credentials)?;
    let credentials = load_runner_credentials(&paths.runners_dir(), name)?;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "{\"access_token\":\"local-test-only\",\"expires_in\":3600}",
            "application/json",
        ))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/session"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("{\"sessionId\":\"test-session\"}", "application/json"),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/session"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    let state = Arc::new(DaemonState::new(&[name.into()]));
    let poll = Mock::given(method("GET"))
        .and(path("/message"))
        .respond_with(ResponseTemplate::new(202).set_delay(Duration::from_secs(10)))
        .expect(1)
        .mount_as_scoped(&server)
        .await;
    let (drain, receiver) = watch::channel(false);
    let runner = Runner::with_state(
        name.into(),
        credentials,
        paths,
        Arc::clone(&state),
        0,
        Arc::new(ScopeRegistry::default()),
        CancellationToken::new(),
    );
    let worker = tokio::spawn(runner.start(receiver));
    timeout(Duration::from_secs(5), poll.wait_until_satisfied()).await?;
    assert_eq!(
        state.snapshot().await.runners[name].phase,
        RunnerPhase::Idle
    );
    drain.send_replace(true);
    timeout(Duration::from_secs(5), worker).await???;
    assert_eq!(
        state.snapshot().await.runners[name].phase,
        RunnerPhase::Stopping
    );
    let requests = server.received_requests().await.unwrap().len();
    unregister(name, root.path()).await?;
    assert_eq!(server.received_requests().await.unwrap().len(), requests);
    assert!(!root.path().join("runners").join(name).exists());
    Ok(())
}
