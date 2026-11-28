# Echidnad

**Mother of runners.** Echidnad is a Docker-native GitHub Actions runner orchestrator written in Rust. The manager uses runnerd's library to plan capacity. Each worker runs Chimera's library in its own Docker container. The project is MIT-licensed and targets Linux AMD64 and ARM64.

## Development status

Version `0.1.0` is under validation. The supported configuration for testing uses persistent runners, trusted workflows, and host steps inside the worker container. GitHub and Docker lifecycle tests, native ARM64 runtime tests, and release security checks are required before distribution. See [validation and release gates](docs/validation.md) and [Chimera capability evidence](docs/chimera.md).

## Build and configure

Run these commands from the repository root with Rust 1.99 or newer.

```sh
cargo build --locked
cargo build --locked --manifest-path worker/Cargo.toml
./target/debug/echidnad setup
./target/debug/echidnad --config ./echidnad.toml validate
./target/debug/echidnad --config ./echidnad.toml doctor
./target/debug/echidnad --config ./echidnad.toml dry-run --json
```

Use a repository-scoped token with Administration write access for runner management and Actions read access when repository autoscaling is enabled. Organization pools need organization Self-hosted runners write access. Put each credential in a separate file. The GitHub manager token and the management API token are distinct, and the latter requires at least 32 bytes. Generate a random management token, for example with `openssl rand -hex 32`. Supply file paths to the wizard. Review the target and labels before starting reconciliation.

For automation, use [the configuration example](echidnad.example.toml), environment variables, or CLI flags. A pool requires explicit `lifecycle = "persistent"` and `trust = "trusted"`. Use a private, controlled GitHub repository and a custom label matching the workflow's `runs-on`, such as `[self-hosted, echidnad]`.

## Docker Compose and Portainer

The Compose manifest references `ghcr.io/gglinnk/echidnad:0.1.0` and `ghcr.io/gglinnk/echidnad-worker:0.1.0`. Those references require the validated release images. For a local development build, from the repository root on a Docker host, run the following commands and use the resulting local worker tag in the pool configuration.

```sh
docker build --target manager -t echidnad:dev .
docker build --target worker -t echidnad-worker:dev .
ECHIDNAD_MANAGER_IMAGE=echidnad:dev docker compose up -d manager
```

After release publication, use the source repository as a Portainer Git stack with `compose.yaml`. Pre-pull every configured worker image on the target Docker engine. With the default image references, use the following commands.

```sh
docker compose --profile tools pull manager worker-image
docker compose up -d manager
docker compose exec manager echidnad --config /etc/echidnad/echidnad.toml doctor
docker compose exec manager echidnad --config /etc/echidnad/echidnad.toml dry-run
```

Compose expects `./echidnad.toml`, `./secrets/github-token` and `./secrets/management-token` by default. Set `ECHIDNAD_CONFIG_PATH`, `ECHIDNAD_GITHUB_SECRET_PATH` and `ECHIDNAD_MANAGEMENT_SECRET_PATH` on the Compose host to override their locations. Keep the state volume and the Docker instance identifier stable. Use one manager per Docker instance namespace and share the same state volume when replacing a manager. The worker image must be available locally so dry-run can inspect it without pulling.

The manager's Docker socket grants control of the Docker host. Workers receive a short-lived registration credential in a private file before startup. Their filesystem, isolated bridge, and Docker resource reservations apply to trusted workflows. A workflow can act with its own worker's identity. Keep the manager socket, its secrets, and other workers' state off worker mounts and networks.

## Operation

Pools start at their configured minimums. Repository pools with `autoscale = true` can add workers for queued jobs whose labels match that pool. Persistent scale-in, scale-to-zero, and strict ephemeral execution are unavailable. An inactive worker blocks replacement in its pool until an operator inspects it and requests cleanup. Cleanup checks the worker's original GitHub scope from Docker inventory and requires any corresponding registration to be offline and idle.

The loopback management service serves liveness and readiness endpoints at `/health` and `/health/ready`. Versioned endpoints require a management bearer token. See the [OpenAPI document](docs/openapi.yaml). The Compose deployment leaves the management port inside the manager container.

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

CLI settings override environment variables, which override TOML, which overrides defaults. Without a path, discovery checks `./echidnad.toml`, `$XDG_CONFIG_HOME/echidnad/echidnad.toml` (or `~/.config/echidnad/echidnad.toml`), and `/etc/echidnad/echidnad.toml`. Config changes take effect when the manager restarts. Existing workers retain their registration, labels, and container settings.

Run `cargo fmt --all --check`, `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`, and `cargo test --locked --workspace --all-features` from the repository root.

Run the same Cargo checks for the independent worker workspace using `--manifest-path worker/Cargo.toml`. Each workspace has a separate lockfile.
