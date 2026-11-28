# Validation and release gates

## Upstream integration

| Area | Evidence |
|---|---|
| Chimera execution interface | A consumer compiled against the public library at Chimera v0.5.2. A mock runner protocol exercised OAuth, broker session creation, long polling, idle shutdown, and cleanup. See [Chimera integration](chimera.md). |
| runnerd scheduling interface | A consumer compiled and exercised the published `runnerd-core` 0.1.8 planner for queued labels, CPU and memory admission, warm capacity and idle selection. Echidnad uses the planner's admission decisions for scale-up with application-owned pool limits. |
| runnerd WebUI | The published `runnerd-web` 0.1.8 server constructs a runnerd Unix-socket client and its renderers are private. An Echidnad WebUI would require a frontend consuming the REST API. |
| GitHub provider | HTTP fixtures exercise authentication headers, repository and organization runner endpoints, pagination, rate limits and incomplete demand. |
| Docker adapter | Unit tests inspect generated container restrictions, credential staging, capacity and ownership checks. A live daemon is required to verify image startup, worker file extraction, resource enforcement and removal. |

The manager and worker use separate Cargo workspaces and locked dependencies. Chimera and runnerd select incompatible Bollard model versions. Their communication stays at the existing container boundary.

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
