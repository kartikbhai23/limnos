# Contributing to Limnos

Thanks for taking a look. Limnos is young: nothing is released yet and the design still moves, so the most useful contributions right now are bug reports from trying the development stack, and small, focused pull requests.

By taking part you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md). To report a security problem, don't open an issue: see [SECURITY.md](SECURITY.md).

## Your first contribution

If you haven't contributed to Limnos before:

1. Look for issues labelled [`good first issue`](https://github.com/naaico-tech/limnos/labels/good%20first%20issue). Each one says what to change, which files, and what "done" looks like.
2. Comment on the issue to say you'd like to take it. A maintainer will confirm, and answer questions there.
3. Docs-only changes, the cron parser's self-check (`python3 control/cron.py`) and the gateway's Go unit tests don't need the full Docker stack. The gateway tests still need Go and a C compiler. Changes to how the services behave usually do (see [Running the tests](#running-the-tests)).
4. Open a draft pull request early if you'd like feedback before the change is finished.

## Ways to help

- **Try it and report what breaks.** Follow the [quick start](README.md#quick-start) and open an issue with the bug form if a step fails or the docs are wrong.
- **Pick up an issue.** Issues labelled [`good first issue`](https://github.com/naaico-tech/limnos/labels/good%20first%20issue) are small and self-contained; [`help wanted`](https://github.com/naaico-tech/limnos/labels/help%20wanted) ones are bigger. Say in the issue that you're working on it, so two people don't do the same work.
- **Propose a feature.** Open a feature request first and wait for a maintainer's reply before writing a large change. A change that hasn't been discussed may not fit where the project is going.

## The repository

| Directory | What it is | Language |
|---|---|---|
| `gateway/` | Arrow Flight SQL gateway: tokens, table grants, routing to Quack servers | Go |
| `quack/` | DuckDB server image with a locked-down configuration | Python, DuckDB |
| `control/` | Control plane: REST API, admin panel (server-rendered, no front-end build) and scheduler | Python, FastAPI |
| `worker/` | dbt worker: claims runs from the PostgreSQL queue and runs dbt through the gateway | Python |
| `dbt-limnos/` | dbt adapter that sends dbt-duckdb's SQL through the gateway | Python |
| `deploy/compose/` | Docker Compose stack for development and trials | YAML, shell |
| `deploy/helm/` | Helm chart | YAML, Go templates |
| `deploy/k8s-tests/`, `deploy/exit-test/` | Test scripts for kind and for timed installs | shell, Python |
| `bench/` | Load-test harness for Quack servers | Python |
| `examples/shop/` | Sample dbt project used by the tests | SQL, YAML |

Words you'll meet in the code and docs:

- **Quack server**: a DuckDB process serving DuckDB's Quack client-server protocol. The gateway sends statements to these.
- **Gateway**: the Flight SQL server every client connects through. It checks each statement against the caller's grants.
- **Edge**: the Caddy proxy in front of everything, and the only service with a published port.
- **Break-glass token**: the gateway's admin token, with full SQL access and no grant checks. Tests use it; people use personal tokens.
- **Pin**: a dbt model's transaction held on one Quack server from `BEGIN` to `COMMIT`.

## Development setup

You need:

- Docker with Compose v2, and `make`. Give Docker at least 8 GB of memory.
- For the Kubernetes tests: [kind](https://kind.sigs.k8s.io), `helm` and `kubectl`.
- For the gateway's unit tests: Go (the version in `gateway/Dockerfile`) and a C compiler, since the gateway links DuckDB through cgo.
- For linting: [ruff](https://docs.astral.sh/ruff/).

Start the stack:

```bash
make up
```

On first run this writes `deploy/compose/.env` with a random secret for each setting and prints the admin panel's first password, once. `make init` does the same without starting anything. The stack then serves Flight SQL at `grpc+tls://localhost:8443` and the admin panel at <https://localhost:8443> (sign in as `admin`).

Other commands you'll use:

```bash
make logs   # follow every service's logs
make ca     # write the development CA certificate to deploy/compose/ca.pem, for clients
make down   # stop the stack and delete its data
```

To run a second stack beside the first, for example in another checkout, give it its own Compose project and port:

```bash
COMPOSE_PROJECT_NAME=limnos-mine EDGE_PORT=9443 make up
```

Use the same variables for every later `make` command in that shell, including `make down`.

## Running the tests

Run the checks that cover what you changed. The `make` targets run in containers. The Go tests, `ruff` and `helm lint` run on your machine, with the tools listed above. `python3 control/cron.py` needs only Python 3. Pull requests run every row marked yes.

| Command | What it checks | Needs | Runs on pull requests |
|---|---|---|---|
| `make smoke` | Quack server lockdown, and queries, writes, prepared statements and queueing through the edge | `make up` | yes |
| `make worker-smoke` | dbt worker runs, failures, run ordering and shutdown, with two workers | `make up` | yes |
| `make control-smoke` | Admin panel and API, CI tokens, roles, and per-user access through the gateway | `make up` | yes |
| `go test -tags duckdb_arrow ./...` (in `gateway/`) | Gateway unit tests, including the grant checks against real DuckDB plans | Go | yes |
| `ruff check .` | Python lint | ruff | yes |
| `python3 control/cron.py` | The cron parser's self-check | Python 3 | yes, inside the control image build |
| `helm lint deploy/helm/limnos` | Chart lint; CI also renders it with production and trial values | helm | yes |
| `make dbt-gateway-smoke` | The `dbt-limnos` adapter building the sample project from outside the stack | `make up` | no |
| `make dbt-distributed-test` | One dbt run spread over two Quack servers, including a server killed mid-run | `make up` | no |
| `make exit-test` | A timed install from nothing to a first query, on a fresh Compose project | Docker | no |
| `make kind-smoke` | The Helm chart on a throwaway kind cluster, with every smoke suite, a backup and the network policies | kind, helm, kubectl | no |
| `make kind-netpol-test` | The chart's network policies (after `kind-smoke`) | kind cluster | no |
| `make kind-distributed-test`, `kind-upgrade-test`, `kind-shadow-test`, `kind-autoscale-test`, `kind-pgbouncer-test`, `kind-external-test`, `kind-exit-test` | Distributed dbt, a rolling upgrade under load, restore to a shadow copy, autoscaling, PgBouncer, an external PostgreSQL and bucket, and a timed install, all on kind | kind, helm, kubectl | no |

The kind targets create a cluster named `limnos-dev` with its own kubeconfig in `~/.kube/`, so your current `kubectl` context is left alone. Delete it with `make kind-down`. Set `KIND_CLUSTER` and `KIND_TAG` to keep two checkouts apart. The README describes each suite in more detail.

If you change the Helm chart or anything the Kubernetes deployment depends on, run `make kind-smoke` before asking for review, and say in the pull request which other kind tests you ran.

## Making a change

1. Fork the repository and create a branch from `master`.
2. Keep the change to one thing. Unrelated fixes go in their own pull request.
3. Add or extend a test that fails without your change. Most behaviour is tested end to end by the smoke suites; the gateway also has Go unit tests.
4. Update the README or `docs/` when behaviour, configuration or a command changes.
5. Sign off every commit with `git commit -s` (see [Licence and sign-off](#licence-and-sign-off)).
6. Run the tests that cover the change, then open a pull request and fill in the template.

### Code style

- **Go:** `gofmt`, and `go vet -tags duckdb_arrow ./...` must pass.
- **Python:** `ruff check .` must pass. Keep to the surrounding code's style; there is no type checker.
- **Shell:** POSIX `sh` with `set -eu`, as the existing scripts do.
- **Comments** say why, not what. Keep them short.
- **Docs** are plain English in short sentences, in British spelling, with commands in their own code blocks.

### Commit messages

Look at `git log` for the style. In short:

- A subject line in the imperative mood that says what the change does, without a type prefix or a trailing full stop: `Retry a gateway run whose gateway or Quack servers were unreachable`.
- A body, wrapped at about 72 characters, that says why, what changed in behaviour, and how you tested it (for example `Tested: control-smoke green`).
- One logical change per commit. Squash fix-up commits before review.
- A `Signed-off-by:` line at the end, which `git commit -s` adds.

### Review

The maintainers are listed in [MAINTAINERS.md](MAINTAINERS.md). A maintainer reviews every pull request. CI must pass. Expect questions; reviews are about the code, not about you. If nobody has replied within a week, comment on the pull request to ask.

## Releases

Limnos follows [Semantic Versioning](https://semver.org). Until 1.0.0, a minor version (0.x.0) may break compatibility, and the [changelog](CHANGELOG.md) says how to upgrade. Every user-visible change adds a line under **Unreleased** in `CHANGELOG.md`.

A release is a `vX.Y.Z` tag on `master`. Pushing the tag builds and publishes the four images (`ghcr.io/naaico-tech/limnos-quack`, `-gateway`, `-worker` and `-control`) for linux/amd64 and linux/arm64. Before tagging, the maintainer sets the chart's `appVersion` (and bumps its `version`) in `deploy/helm/limnos/Chart.yaml`, moves the Unreleased notes under the new version, and runs the kind tests. See [docs/upgrade.md](docs/upgrade.md) for how upgrades are tested.

## Licence and sign-off

Limnos is licensed under the [Apache License 2.0](LICENSE). By submitting a contribution you agree that it is licensed under the same terms, as section 5 of the licence describes.

Every commit must be signed off to certify the [Developer Certificate of Origin](https://developercertificate.org/) (DCO), version 1.1. In short, it says you wrote the change, or otherwise have the right to submit it under the project's licence, and that you know it will be public. Signing off adds a line with your name and email to the end of the commit message:

```text
Signed-off-by: Your Name <you@example.com>
```

`git commit -s` adds it, using the `user.name` and `user.email` in your git config, so set those to your real name and an address you're happy to publish. Nothing in CI looks for the line. Confirm it yourself; the pull request template has a box for it. If you forgot it, add it to every commit on your branch, then force-push:

```bash
git rebase --signoff master
```

Commits made in GitHub's web editor do not get a sign-off on their own. Add the same `Signed-off-by:` line to the commit message there.
