# Echidnad

**Mother of runners.** Echidnad is a Docker-native GitHub Actions runner orchestrator written in Rust. The manager uses runnerd's library to plan capacity. Each worker runs Chimera's library in its own Docker container. The project is MIT-licensed and targets Linux AMD64 and ARM64.

## Development status

Version `0.1.0` is under validation. Local fixtures have exercised Chimera shell execution and Docker provisioning. The worker dependency audit, live GitHub lifecycle, native ARM64 runtime and release images still require validation. See [conformance](docs/conformance.md), [validation evidence](docs/validation.md) and [Chimera capabilities](docs/chimera.md).

## Deploy with Portainer

The stack needs a Docker Standalone environment, a private GitHub repository or organization, and manager and worker images built from this revision. The current GHCR release defaults remain blocked by validation. The Forgejo images tagged `0.1.0-test-f2d870a` predate native bootstrap and require the previous deployment configuration.

1. In GitHub, create a fine-grained personal access token scoped to the target. For a repository, grant **Administration** read and write and **Actions** read. For an organization, grant **Self-hosted runners** read and write. [GitHub runner permissions](https://docs.github.com/en/rest/actions/self-hosted-runners)
2. In Portainer, select the Docker Standalone environment and open **Stacks → Add stack → Web editor**. Name the stack `echidnad` and paste the complete contents of [compose.yaml](compose.yaml). [Portainer stack documentation](https://docs.portainer.io/user/docker/stacks/add)
3. Under **Environment variables**, add the following entries. Paste the GitHub token in Portainer and keep it out of the Compose editor.

   | Name | Value |
   |---|---|
   | `ECHIDNAD_BOOTSTRAP_TARGET` | GitHub `owner/private-repository` or organization name |
   | `ECHIDNAD_BOOTSTRAP_POLICY` | `trusted-persistent` |
   | `ECHIDNAD_GITHUB_PAT` | The fine-grained GitHub token |
   | `ECHIDNAD_MANAGER_IMAGE` | Manager image from this revision while the default GHCR tag is unavailable |
   | `ECHIDNAD_WORKER_IMAGE` | Worker image from the same revision while the default GHCR tag is unavailable |

4. If the worker image is private, open **Images** in the same Portainer environment, select the authenticated registry and pull the exact `ECHIDNAD_WORKER_IMAGE` reference. [Portainer image pull documentation](https://docs.portainer.io/user/docker/images/pull)
5. Select **Deploy the stack**. Open the manager's logs in Portainer, then check **Settings → Actions → Runners** in GitHub for an online runner with the `echidnad` label. Docker health reports manager liveness. GitHub runner status confirms registration.

The bootstrap only needs those Portainer inputs. Compose materializes the GitHub token as `/run/secrets/github_token` for the manager. The manager generates its own API token at `/var/lib/echidnad/management-token` and keeps it in the `state` volume. Keep that volume and the manager instance name stable across redeployments. An explicit `api.token_file` takes precedence, followed by a mounted `/run/secrets/management_token`, then the generated token. Use Docker Standalone because the Compose environment-backed secret requires Docker Compose support. [Docker Compose secret sources](https://docs.docker.com/reference/compose-file/secrets/)

Bootstrap creates one persistent pool. A repository pool starts at one worker and can scale up to two. An organization pool uses one worker. The manager pulls a missing public worker image anonymously when provisioning and verifies its platform.

To verify an online runner, add this workflow to `.github/workflows/echidnad-smoke.yml` on the GitHub repository's default branch and run **Echidnad smoke** from the **Actions** tab.

```yaml
name: Echidnad smoke
on: workflow_dispatch
permissions: {}
jobs:
  smoke:
    runs-on: [self-hosted, linux, echidnad]
    timeout-minutes: 5
    steps:
      - run: printf 'Echidnad shell job completed\n'
```

## Build and configure locally

Run these commands from the repository root with Rust 1.99 or newer.

```sh
cargo build --locked
cargo build --locked --manifest-path worker/Cargo.toml
./target/debug/echidnad setup
./target/debug/echidnad --config ./echidnad.toml validate
./target/debug/echidnad --config ./echidnad.toml doctor
./target/debug/echidnad --config ./echidnad.toml dry-run --json
```

The CLI wizard accepts a GitHub token file and an optional existing management token file. A supplied management token must contain at least 32 printable ASCII bytes and differ from the GitHub token. Review the target and labels before starting reconciliation.

For fully configured automation, use [the TOML example](echidnad.example.toml), environment variables, or CLI flags. Explicit pool definitions take precedence over deriving a pool from bootstrap inputs. An explicit pool requires `lifecycle = "persistent"` and `trust = "trusted"` and can select its own image, labels and resource limits.

To build test images on a Docker host, run these commands from the repository root.

```sh
docker build --target manager -t echidnad:dev .
docker build --target worker -t echidnad-worker:dev .
```

Supply the bootstrap variables above and set `ECHIDNAD_MANAGER_IMAGE=echidnad:dev` and `ECHIDNAD_WORKER_IMAGE=echidnad-worker:dev` in the Compose environment. Run `docker compose up -d manager` from the repository root. Only `manager` is a Compose service. The manager allocates individual workers through Docker.

The manager's Docker socket grants control of the Docker host. Workers receive a short-lived registration credential in a private file before startup. Their filesystem, isolated bridge, and Docker resource reservations apply to trusted workflows. A workflow can act with its own worker's identity. Keep the manager socket, its secrets, and other workers' state off worker mounts and networks.

## Operation

Pools start at their configured minimums. Repository pools with `autoscale = true` can add workers for queued jobs whose labels match that pool. Persistent scale-in, scale-to-zero, and strict ephemeral execution are unavailable. An inactive worker blocks replacement in its pool until an operator inspects it and requests cleanup. Cleanup checks the worker's original GitHub scope from Docker inventory and requires any corresponding registration to be offline and idle.

The loopback management service exposes `/health` for liveness and `/health/ready` for readiness. Versioned endpoints require a management bearer token. See the [OpenAPI document](docs/openapi.yaml). The Compose deployment keeps the port inside the manager container. `echidnad doctor` reports configuration and connectivity checks. `echidnad dry-run --json` reports the next plan, including images that reconciliation would need to pull.

## Configuration precedence

| TOML setting | Environment | CLI override |
|---|---|---|
| Config file path | `ECHIDNAD_CONFIG` | `--config` |
| `github.token_file` | `ECHIDNAD_GITHUB_TOKEN_FILE` | `--github-token-file` |
| `api.bind` | `ECHIDNAD_API_BIND` | `--api-bind` |
| `api.token_file` | `ECHIDNAD_API_TOKEN_FILE` | `--api-token-file` |
| `docker.socket` | `ECHIDNAD_DOCKER_SOCKET` | `--docker-socket` |
| `docker.instance` | `ECHIDNAD_DOCKER_INSTANCE` | `--docker-instance` |
| `state.directory` | `ECHIDNAD_STATE_DIRECTORY` | `--state-directory` |
| `limits` | `ECHIDNAD_LIMITS` | `--limits` with a JSON object |
| `pools` | `ECHIDNAD_POOLS` | `--pools` with a JSON array |
| `bootstrap.target` | `ECHIDNAD_BOOTSTRAP_TARGET` | `--bootstrap-target` |
| `bootstrap.policy` | `ECHIDNAD_BOOTSTRAP_POLICY` | `--bootstrap-policy` |
| `bootstrap.worker_image` | `ECHIDNAD_BOOTSTRAP_WORKER_IMAGE` | `--bootstrap-worker-image` |
| Dotted configuration keys | `ECHIDNAD_OVERRIDES` with a JSON object | Repeat `--set KEY=TOML_VALUE` |

Precedence is `CLI > ENV > CONFIG > DEFAULT`. In Portainer, set `ECHIDNAD_OVERRIDES`, `ECHIDNAD_POOLS`, or `ECHIDNAD_LIMITS` in the stack’s Environment variables to supply advanced configuration. The dedicated `limits` and `pools` inputs replace the corresponding group. Use dotted overrides to change individual fields. Within the same source, dotted overrides apply after dedicated settings. Dotted array indices address existing elements, for example `pools.0.maximum`. Without a path, discovery checks `./echidnad.toml`, `$XDG_CONFIG_HOME/echidnad/echidnad.toml` (or `~/.config/echidnad/echidnad.toml`), and `/etc/echidnad/echidnad.toml`. Config changes take effect when the manager restarts. Existing workers retain their registration, labels, and container settings.

This validation command reads `./echidnad.toml` from the repository root. The CLI sets the final `limits.maximum_workers` to `4`, and the environment supplies `limits.maximum_starts_per_cycle = 2`.

```sh
ECHIDNAD_OVERRIDES='{"limits.maximum_workers":6,"limits.maximum_starts_per_cycle":2}' \
  ./target/debug/echidnad --config ./echidnad.toml --set limits.maximum_workers=4 validate
```

## Quality checks

Run `cargo fmt --all --check`, `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`, and `cargo test --locked --workspace --all-features` from the repository root.

Run the same Cargo checks for the independent worker workspace using `--manifest-path worker/Cargo.toml`. Each workspace has a separate lockfile.
