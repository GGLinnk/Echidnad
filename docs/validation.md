# Validation and release gates

## Upstream integration

| Area | Evidence |
|---|---|
| Chimera execution interface | A local protocol service supplied a job through Chimera v0.5.2. The Echidnad worker adapter executed a real Bash step, returned its output and success result, cleaned the workspace, and closed its broker session. See [Chimera integration](chimera.md). |
| runnerd scheduling interface | A consumer compiled and exercised the published `runnerd-core` 0.1.8 planner for queued labels, CPU and memory admission, warm capacity and idle selection. Echidnad uses the planner's admission decisions for scale-up with application-owned pool limits. |
| runnerd WebUI | The published `runnerd-web` 0.1.8 server constructs a runnerd Unix-socket client and its renderers are private. An Echidnad WebUI would require a frontend consuming the REST API. |
| GitHub provider | HTTP fixtures exercise authentication headers, repository and organization runner endpoints, pagination, rate limits and incomplete demand. |
| Docker adapter | A live smoke test on Docker Engine 29.10.1, Linux AMD64 and cgroup v2 exercised worker creation and cleanup with a small fixture image. The worker checked UID/GID 10001, private bootstrap files, and effective CPU, memory, swap and PID limits. The adapter rejected cleanup of an active worker and removed the exited worker and its dedicated network. |

The manager and worker use separate Cargo workspaces and locked dependencies. Chimera and runnerd select incompatible Bollard model versions. Their communication stays at the existing container boundary.

## Local Compose smoke test

The Compose service started a manager built from the pinned source on Docker Engine 29.10.1. This run used a local image with the compiled manager binary and an offline network override. Liveness returned HTTP 200, readiness returned HTTP 503 while GitHub connectivity was absent, and unauthenticated management requests returned HTTP 401. The authenticated doctor check reached the real Docker API and reported host capacity. The same daemon ran the worker shell fixture in a nonroot container with networking disabled except for loopback. The fixture exited successfully with seeded registration credentials and a local GitHub protocol service. The release Dockerfile builds, ARM64 runtime checks and GitHub.com lifecycle still require separate validation.

The native-bootstrap revision was also started in Docker Engine 29.10.1 with Compose 2.40.3 using the rebuilt release binary on the published Debian image runtime. The manager validated the generated pool and reached liveness, its PAT was available as a private file, and the manager-generated token survived a container restart. Network access was disabled and the PAT was a fixture, so live GitHub registration still needs validation.

## Correction branch checks

The locked suites passed 47 manager-workspace tests and 7 worker-workspace tests. The worker run included the protocol fixture with real Node.js 20 and 24. Clippy passed in both workspaces. The manager also passed compilation with each optional feature combination. Actionlint passed on the GitHub workflows.

Local `cargo llvm-cov` line coverage was 64.54% for the manager workspace and 67.96% for the worker workspace. The suites do not yet meet the full coverage target. These totals do not include the separate Docker probes.

The final Docker AMD64 probe booted both the native bootstrap configuration and the explicit pool mode with Compose 2.40.3. It verified structured environment overrides, file-secret permissions and the same management credential after restart. This probe used development images and a local fixture credential with network access disabled.

## Capability boundaries

- Chimera's current registration is persistent. Its runner loop can acquire more work after a completed job, and it exposes neither JIT bootstrapping nor a verified acquisition barrier for active drain. Cleanup only accepts an owned inactive worker and an offline and idle GitHub runner.
- Workers run trusted shell, Node and composite workflows with the tooling present in the image. Container jobs, Docker actions, Docker-backed services, Docker builds, and cache are unavailable in the standard worker profile. GitHub's workflow compatibility must be tested against a staging repository.
- Docker host RAM and disk availability are reported as unknown when the daemon supplies no trustworthy metric. A configured minimum availability floor blocks provisioning when its metric cannot be verified. Docker CPU and memory totals and worker reservations still bound placement.
- The manager supports file-based tokens and repository demand polling for scale-up. Organization demand, GitHub App key exchange, configuration hot reload, multiple coordinated manager replicas, isolation for hostile workloads, automatic active-worker drain and shared cache remain open work.
- Local state is limited to worker/container state and the manager lock. GitHub and Docker remain authoritative for runners and containers. The retry circuit is in memory and is reset when the manager restarts.

## Dependency audit

The manager lockfile passed `cargo audit --deny warnings`. The worker lockfile failed with [RUSTSEC-2023-0071](https://rustsec.org/advisories/RUSTSEC-2023-0071.html) in RSA 0.9.10 and unmaintained dependencies [Chrono](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) and [unsafe-libyaml](https://rustsec.org/advisories/RUSTSEC-2024-0449.html). Chimera v0.5.2 permits only RSA 0.9. The fix requires an upstream dependency update or another compatible worker backend.

## Pre-release checklist

1. Run the locked checks from the repository root and inspect dependency and image scan results. CI audits both lockfiles independently.
2. Build both images with the Dockerfile on native AMD64 and ARM64. Check that the Docker daemon reports cgroup limits, that the worker starts as UID 10001, and that the manager's liveness and readiness reflect API connectivity.
3. In a dedicated private repository, register a persistent runner, confirm a shell job and representative Node/composite actions complete, and run two jobs against the same worker. Confirm administrative credentials and the Docker socket are absent from workflows.
4. Queue multiple jobs with exact custom labels and verify duplicate jobs, incomplete demand observations, missing images, a low budget, and registration failures leave global and pool caps intact. Verify dry-run creates no runner, container, network, or state directory.
5. Test restart and explicit cleanup with a pre-start and an exited worker. Confirm busy or online registrations cannot be deleted, and that cleanup still uses the originally selected GitHub scope.
6. For a future strict ephemeral backend, queue two eligible jobs against one JIT or native ephemeral worker and verify exactly one assignment and execution before deregistration.
7. Publish GHCR manifests only after the scans and native runtime checks. Record the GitHub workflow runs and image digests with the release.
