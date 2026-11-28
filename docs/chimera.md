# Chimera execution backend

Echidnad embeds the MIT-licensed [Quinck Chimera](https://github.com/quinck-io/chimera) Rust library in its worker. The `chimera` feature selects the adapter. The Git dependency resolves through `Cargo.lock` since the package named `chimera` on crates.io belongs to a different project. The feasibility audit examined [v0.5.2, commit `1be7ae4`](https://github.com/quinck-io/chimera/tree/1be7ae451b1f98c15c681af22158f9cf2537e05d).

## Capability evidence

| Capability | Evidence and operating status |
| --- | --- |
| Repository and organization registration | Public `GitHubTarget` and `register` accept both scopes. Chimera uses the default runner group and supplies the standard self-hosted runner labels. Live GitHub registration and delivery require end-to-end verification. |
| Persistent worker and session lifecycle | Public `Runner::with_state` and `Runner::start` start a reconnectable registered runner. A local protocol test exercises OAuth, opening a broker session, long polling, an idle drain and session closing. Live workflow execution requires verification. |
| Strict ephemeral execution and JIT | Unsupported by this integration. [V2 registration](https://github.com/quinck-io/chimera/blob/v0.5.2/src/github/registration.rs#L346-L355) sends `ephemeral: false`, the [runner loop](https://github.com/quinck-io/chimera/blob/v0.5.2/src/runner/instance.rs#L131-L159) can poll for a subsequent job, and the public registration interface has no JIT mode. `ephemeral: true` in the broker session does not configure runner registration. |
| State observation | Public `DaemonState::snapshot` exposes runner phase and current job. The manager obtains external runner state from GitHub. |
| Draining and cancellation | `Runner::start` observes a watch signal between jobs and accepts a separate active-job cancellation token. Idle drain is tested with a local broker. In-flight completion and cancellation require live verification. |
| Deregistration | Chimera's [public `unregister`](https://github.com/quinck-io/chimera/blob/v0.5.2/src/github/registration.rs#L269-L289) deletes local state. The manager must reconcile and remove the remote runner through GitHub. |
| Docker actions, service containers and workflow Docker builds | Unsupported with the worker's standard isolation configuration because the worker cannot access a Docker engine. |
| Actions cache | Unsupported. Chimera's cache quota applies to committed blobs. Partial upload files need a dedicated storage limit before the service can be enabled safely. |

## Worker startup and recovery

Every worker runs in a separate Linux AMD64 or ARM64 container, with a private state directory. The image supplies Node.js 20 and 24 in Chimera's runtime lookup paths. The worker verifies the executable versions before registration so a missing runtime produces a startup error. Node.js 20 is retained for actions that request that major. Its upstream end-of-life limits the security of workloads that depend on it.

The manager obtains a scoped, short-lived GitHub registration token and stages it as a private file for one worker. The worker unlinks that file before requesting a persistent registration and consumes the token in memory. Runner credentials are distinct from the registration token and stay in the worker state directory. On restart the worker reuses a complete credential set matching its name and scope. Incomplete credentials, registration failure and timeouts require manager reconciliation before creating a replacement, as GitHub can already have accepted the registration.

On shutdown the worker first stops polling and gives an active job up to 300 seconds to finish. If the job continues past that deadline, the adapter requests cancellation and gives Chimera its cancellation grace period plus 30 seconds to finish reporting. The worker has no manager credentials or Docker access. A workflow running with the worker's identity can access its own worker state. Keep runner access limited to private repositories and workflows trusted to share that identity. Custom autoscaling labels affect Echidnad's scaling decisions, while GitHub dispatch also matches the standard labels. [GitHub self-hosted runner guidance](https://docs.github.com/en/actions/how-tos/manage-runners/self-hosted-runners/add-runners)

## Validation

From the repository root, `cargo test --locked --manifest-path worker/Cargo.toml -p echidnad-chimera` exercises credential handling, lifecycle validation, state locking and the upstream protocol client against a loopback service. The functional fixture sends a job, runs a real Bash step, checks its file and log output, and verifies the completion response, workspace cleanup and session closing.

To run the same fixture through the Echidnad `run_worker` adapter, use a Linux worker environment without a Docker socket or `DOCKER_HOST`, and provide paths to installed Node.js runtimes. The fixture uses seeded runner credentials and a loopback service for GitHub's broker, OAuth and job endpoints.

```sh
ECHIDNAD_TEST_NODE20=/path/to/node20 ECHIDNAD_TEST_NODE24=/path/to/node24 \
  cargo test --locked --manifest-path worker/Cargo.toml -p echidnad-chimera --test upstream \
  echidnad_worker_executes_and_cleans_up_a_shell_job -- --ignored
```

Chimera 0.5.2 depends on `rsa` 0.9 for worker-side JWT signing. That dependency is within the affected range for [RUSTSEC-2023-0071](https://rustsec.org/advisories/RUSTSEC-2023-0071.html), which lists `rsa` 0.10.0 or newer as fixed. A release that requires a clean dependency audit needs an upstream Chimera update or a different execution backend.
