# Echidnad conformance

This audit follows the 23 sections of the original Echidnad specification. It records evidence from the source and from [validation and release gates](validation.md). A configured interface or workflow establishes implementation intent. A passing check establishes only the behavior and environment it exercised.

## Architectural requirements

| Spec area | Current evidence | Work remaining for acceptance |
|---|---|---|
| 1. Project identity | Echidnad has separate manager and worker binaries named `echidnad`, MIT licensing, version `0.1.0`, English source and docs, and container definitions for Linux AMD64 and ARM64. | Verify and publish the advertised GHCR images for both architectures. Previous AMD64 Forgejo test images are development artifacts. |
| 2. Fundamental requirements | Independent Rust application using the two upstream libraries. Configuration is typed and most external operations have focused adapters. | Complete operational validation and the specific configuration, modularity, reliability, documentation and automation requirements below. |
| 3. Default architecture | Chimera executes jobs, runnerd plans new capacity, and Docker provisions workers. The manager provides a versioned REST API. Persistent execution requires explicit policy selection. | Enable demand-based scaling by default where verified and make lifecycle, scale-in, scale-to-zero and reload defaults follow discovered backend capabilities. Validate Portainer installation through published images. |
| 4. Component independence | The core has application-owned models and interfaces for worker execution, scheduling, provisioning, registration authentication, runner management and demand discovery. Worker and manager have independent build graphs. | Provide independent isolation, persistence and cache interfaces. Move concrete selection to the composition roots and validate only what the selected configuration needs. Test disabled-component runtime paths and actionable failures. |
| 5. Upstream reuse | The worker links Chimera through its public Rust library. The scheduler adapter calls the published `runnerd-core` planner. The separate Cargo workspaces resolve an incompatibility between their Bollard model dependencies. | Keep upstream types inside adapters. Use upstream contributions for missing supported hooks and preserve the no-fork, no-vendoring and library integration requirements. |
| 6. Dependency policy | Both Cargo lockfiles are committed. Build definitions use locked resolution. Renovate configuration and separate audit jobs exist. | Resolve the worker audit findings documented in [validation](validation.md). Verify dependency update automation and required build, test, security and Docker checks before publication. |
| 7. Unified configuration | One typed loader resolves discovered TOML, dedicated environment and CLI inputs, dotted environment overrides in `ECHIDNAD_OVERRIDES`, and dotted `--set` overrides. Secret files are supported. The typed schema, source loading and storage have distinct modules. Nested precedence was exercised by the Rust tests. | Extend the coverage to every supported setting and configuration source. Add transactional reload and report the effects of changes that require recreation, draining or restart. The Portainer installation must work without operator-authored configuration files. |
| 8. First-run configuration | The CLI wizard discovers or accepts GitHub targets, configures pools, labels, resources and scaling, validates read access and Docker, and writes reviewed TOML. Native bootstrap derives a first pool from a target and explicit `trusted-persistent` policy. The manager generates and retains an API key if a supplied token is absent. | Complete authentication and policy selection, permission validation and configuration parity across entry points. Validate the noninteractive Portainer flow and equivalent setup through any shipped WebUI. |
| 9. Capability discovery | Docker checks the daemon architecture and resource-enforcement flags. Worker startup checks the installed Node versions. The management API combines declared lifecycle capabilities with bounded, read-only observations of the Docker host, pool image access and GitHub runner inventory visibility. | Gather runtime capability observations from each selected component and use them to validate policy before provisioning. Distinguish supported, unsupported, unavailable, degraded and unverified results. |
| 10. Doctor | Human and JSON output cover GitHub read access and limits, Docker connectivity and reported totals, worker image compatibility, planning, credentials and key lifecycle limitations. | Add actionable runtime, storage, network, dependency version and permission checks. Clearly identify checks requiring a separate live test. Preserve non-destructive defaults and redact secrets. |
| 11. Dry-run | CLI and API use the manager's real planner and do not apply provisioning operations. Output includes demand, inventory, capacity, placements, prospective image pulls and blocked reasons. | Report all applicable lifecycle proposals, resource and capability selections, and rejection reasons. Verify with traces that no GitHub registration, image pull, Docker mutation or durable orchestration write occurs. |
| 12. Provisioning safeguards | Global and pool caps, resource reservation limits, bounded starts per reconciliation, GitHub rate handling and per-pool failure backoff are present. | Complete independent provisioning and registration budgets, service failure circuits, usable host memory and disk headroom measurements, and restart-safe recovery. Verify repeated failures reach the configured limit without terminating healthy workers. |
| 13. Management API | OpenAPI documents health, readiness, inspection, listing, diagnostics, dry-run, reconciliation and inactive worker cleanup. A bearer token protects versioned routes. | Complete authorized configuration and pool changes, job and resource visibility, lifecycle actions and draining where supported. Share management operations across interfaces and test authorization and error schemas. |
| 14. WebUI | The evaluation found that `runnerd-web` consumes runnerd's Unix-socket API and its renderers are private. No Echidnad WebUI is shipped. | Preserve the optional UI boundary. If a WebUI is shipped, use the shared API for setup, dashboard, pool and worker management, job and resource visibility, diagnostics and configuration. |
| 15. Persistence | Docker and GitHub inventories are authoritative. A local lock protects a manager instance and workers retain their credentials in container state. | Store only the application-owned state needed for configuration, reconciliation, restart-safe limits and recovery. If durable state requires SQLite, use migrations. Verify credentials, backup and restoration. |
| 16. Security boundaries | Workflow execution runs in worker containers with nonroot UID/GID, separate networks and resource limits. Manager Docker access and administrative secrets are excluded from worker environments and mounts. Local Docker tests exercised several of these controls. | Verify the full boundary on both supported architectures and during a live GitHub job. Keep unsupported workflow modes gated and make each isolation policy's guarantees explicit. |
| 17. Ephemeral execution | Chimera v0.5.2 registers persistently and can poll for further jobs. Its public adapter lacks JIT registration and a verified acquisition barrier. See [Chimera integration](chimera.md). | Continue to expose persistent execution independently. Mark unsupported capabilities explicitly. Enable strict ephemeral execution only after public interfaces and tests establish one-job behavior, completion, termination and deregistration. |
| 18. Docker distribution | The manager-only Compose stack uses a named state volume and an environment-backed GitHub secret. Provisioning can pull missing public worker images anonymously. The original and native-bootstrap managers and the separate worker fixture ran on Docker Engine for AMD64. Compose 2.40.3 exercised native startup, secret separation and token persistence with network disabled. | Validate the Dockerfile-built images on native AMD64 and ARM64. Publish the release manifests and validate the revised [Portainer installation](../README.md#deploy-with-portainer) without host files, local builds or a separate public image pull. Private worker registries require authenticated pre-pull. |
| 19. Automated maintenance | Renovate and GitHub-hosted workflows are defined for locked builds, configuration validation, CI tests, coverage, image scans and gated GHCR publication. CI also defines a local broker job in the worker image. | Run the complete pipeline and verify the worker fixture on both native hosted architectures. Verify deployment reference updates and drain-aware update, rollback and state-compatibility behavior. |
| 20. Quality | The source includes unit, adapter, protocol and Docker fixture tests. CI is configured for feature checks, lint, tests, coverage, audits, docs and Compose validation. | The [local results](validation.md#correction-branch-checks) include line coverage for both workspaces. Close the remaining coverage gaps and verify the release pipeline. Check all supported configurations and backend combinations, concurrency and recovery, credential separation, Docker builds and package scanning. Close dependency audit findings. |
| 21. Implementation priorities | Upstream feasibility is documented. Persistent shell execution, runnerd scheduling, a Docker adapter and management primitives have local evidence. | Complete functional integration, automation, advanced lifecycle and isolation gates, production distribution and independent validation in the specified order. |
| 22. Agent orchestration | Upstream, Docker, GitHub, scheduling, distribution and independent review have been assigned to separate work streams. | Record final evidence at the integrated revision, fix remaining defects, and keep Conventional Commits in the reviewable project history. |
| 23. Final acceptance | A limited development build and offline integration evidence exist. | Validate a fresh installation and live GitHub Actions execution, automated runner management, security, reproducible builds, dependency maintenance and documentation. Release MIT `0.1.0` after these checks succeed. |

## MMCP reference

The component segregation and configuration conventions are taken from MMCP revision `c39e41d`. Apply those conventions to Echidnad's requirements and its own domain models.

| MMCP reference | Applicable convention | Echidnad acceptance |
|---|---|---|
| `docs/DESIGN.md` §§2–3 and `docs/STACK.md` §1 | Responsibilities have explicit module and crate boundaries. Domain models, state, authentication, transports and frontends have clear owners. | Keep orchestration decisions in the application and external integrations in their adapters. Keep worker execution out of the manager. Test the build graphs and runtime behavior with optional components disabled. |
| `docs/DESIGN.md` §13 | A backend interface isolates concrete implementations and server configuration selects the backend. | Select execution, scheduling, provisioning and support providers in composition code. Return an actionable validation result when a configuration selects an unavailable component. |
| `docs/DESIGN.md` §9, `crates/mmcp-server/src/config/cascade.rs`, `crates/mmcp-server/src/config/overrides.rs` | Typed TOML configuration and explicit, testable override resolution. | Use one Echidnad schema across file, environment and CLI inputs. Define defaults once, maintain `CLI > ENV > CONFIG > DEFAULT`, and validate the merged settings before applying them. Cover all four precedence levels with explicit tests. |
| `docs/DESIGN.md` §§3, 12 and `docs/STACK.md` §1.3 | Frontends consume shared application services. The server owns authentication and authorization. | Keep CLI, REST and any optional UI aligned through shared management operations. Keep the frontend independent of Docker, GitHub and upstream types. |

## Acceptance gates

The upstream feasibility pass established native bindings for Chimera and runnerd. The worker dependency audit still blocks the release. The local protocol fixture establishes shell execution and session behavior with seeded credentials. Live GitHub validation covers registration, real job delivery and external cleanup.

1. **Fresh install and configuration.** Deploy the published stack from Portainer on an empty Docker host. Confirm that platform defaults and explicitly supplied GitHub authorization, target and execution policy are sufficient. Exercise TOML, environment and CLI configuration independently and with conflicting values. Confirm invalid configuration preserves the active revision and existing jobs, and demonstrate restart or reload behavior for each affected setting.
2. **Isolation and selection.** Build and exercise each supported feature combination. Verify disabled providers fail only when selected. Under real Docker, inspect worker UID, mount and socket visibility, network boundaries, CPU, memory, swap and PID limits, and manager-only credentials. Confirm readiness reports failed or unavailable capabilities and prevents an incompatible pool from provisioning.
3. **Live runner lifecycle.** In a private GitHub staging repository, use one authorized pool and a unique workflow label. Verify registration, online status, successful shell and representative Node/composite jobs, and persistent reuse. Confirm authenticated cleanup removes an inactive owned worker and its offline GitHub registration. Test cancellations, safe draining and strict single-job behavior only where the chosen backend exposes the required controls. For strict ephemeral execution, queue two eligible jobs and verify at most one execution by the same worker and reliable deregistration.
4. **Management and recovery.** Verify `GET /health` returns `200` while the manager is serving, and `GET /health/ready` returns `503` until the configured minimum capacity is online and `200` after successful reconciliation. Verify unauthenticated `/v1` routes return `401`. Exercise authorized diagnostics, dry-run, configuration and lifecycle calls against [OpenAPI](openapi.yaml). Verify dry-run side-effect freedom, bounded failures, restart recovery and preservation of active work.
5. **Build and publication.** Run formatting, Clippy, locked tests, coverage, docs and dependency audits in both Cargo workspaces. Build and scan both Docker targets on native AMD64 and ARM64 hosts. Run Compose validation and image-level smoke tests on both. Record provenance, test evidence and image digests before publishing the final version and deployment references.

Run the local Rust and Compose checks from the Echidnad repository root.

```sh
cargo fmt --all --check
cargo fmt --manifest-path worker/Cargo.toml --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo clippy --locked --manifest-path worker/Cargo.toml --workspace --all-targets -- -D warnings
cargo test --locked --workspace --all-features
cargo test --locked --manifest-path worker/Cargo.toml --workspace
cargo audit --file Cargo.lock --deny warnings
cargo audit --file worker/Cargo.lock --deny warnings
ECHIDNAD_BOOTSTRAP_TARGET=example/private-repository \
  ECHIDNAD_BOOTSTRAP_POLICY=trusted-persistent ECHIDNAD_GITHUB_PAT=fixture-token \
  docker compose config --quiet
```

See [Chimera integration](chimera.md) for the separate worker functional fixture invocation with real Node.js runtimes. Historical results and remaining live tests are listed in [validation](validation.md).

During a staging test, check the management API from the manager's network namespace because Compose keeps it internal. The commands below use the default API bind and Docker Compose service name. Supply an already configured staging management credential through `ECHIDNAD_STAGING_MANAGEMENT_TOKEN` and leave shell tracing disabled.

```sh
manager_id="$(docker compose ps -q manager)"
docker run --rm --network "container:$manager_id" curlimages/curl \
  -fsS http://127.0.0.1:8787/health
docker run --rm --network "container:$manager_id" curlimages/curl \
  -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8787/health/ready
docker run --rm --network "container:$manager_id" curlimages/curl \
  -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8787/v1/pools
printf 'Authorization: Bearer %s\n' "$ECHIDNAD_STAGING_MANAGEMENT_TOKEN" |
  docker run --rm -i --network "container:$manager_id" curlimages/curl \
    -fsS -H @- http://127.0.0.1:8787/v1/dry-run
```
