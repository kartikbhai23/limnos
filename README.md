# Drakehouse

Drakehouse is an open-source, self-hosted lakehouse platform built on DuckDB 2.0 and DuckLake. It is meant to run on Docker Compose or Kubernetes and gives a team:

- one gateway that every SQL client connects through, with per-user table grants
- optional scheduled dbt runs against the same lake
- a central admin panel for users, roles, servers and projects

> **Status: early development.** Nothing is released yet and there is nothing to install for production. The repository has a development stack: a DuckLake catalog in PostgreSQL, S3-compatible storage, two locked-down Quack servers, a Flight SQL gateway that checks every statement against the caller's grants, optional dbt workers and an admin panel.

## Quick start

You need Docker with Compose v2 (give it at least 8 GB of memory), `make`, `git` and Python 3.10 or later. The first start builds the images, which takes a few minutes.

```bash
git clone https://github.com/naaico-tech/drakehouse.git && cd drakehouse
```

```bash
make up
```

`make up` writes `deploy/compose/.env` with random secrets, starts the stack and prints the admin panel's first password, once. Write the development CA's certificate for clients, and install a Flight SQL client:

```bash
make ca
```

```bash
python3 -m venv .venv && .venv/bin/pip install adbc-driver-flightsql pyarrow
```

Then write and read a lake table through the gateway. This first query uses the gateway's break-glass admin token from `.env`, which skips grant checks; for anything else, sign in to the admin panel at <https://localhost:8443> as `admin` and create a personal token on the **SQL tokens** page.

```bash
GATEWAY_TOKEN=$(sed -n 's/^GATEWAY_ADMIN_TOKEN=//p' deploy/compose/.env) .venv/bin/python deploy/exit-test/client.py grpc+tls://localhost:8443 deploy/compose/ca.pem
```

`make down` stops the stack and deletes its data. [Development](#development) explains what runs and how to test it, and [Kubernetes (Helm)](#kubernetes-helm) covers the chart.

## Architecture

| Component | Language | Role |
|---|---|---|
| Gateway | Go | Speaks Arrow Flight SQL to clients, checks tokens and table grants, sends each statement to the least busy of its Quack servers, and streams results back |
| Quack servers | DuckDB 2.0 (configured) | Stock DuckDB processes that attach the lake and accept only the gateway's service token |
| Control plane | Python | REST API, admin panel, user and role store, and the scheduler |
| dbt worker | Python | Claims dbt jobs from a PostgreSQL queue, clones the project, and runs dbt through the gateway as the project's service account |
| Catalog and state | PostgreSQL | DuckLake catalog plus users, roles, grants, job queue and audit log |
| Data | Object storage (S3-compatible) | Parquet data files, dbt logs and artifacts |

Each Quack server runs DuckDB with a locked-down configuration: no access to local files, URLs or extension installs, and only the lake's bucket allowed.

## Dependencies

- [DuckDB](https://duckdb.org) 2.0, including its Quack client-server protocol, which is currently experimental
- [DuckLake](https://ducklake.select), the lakehouse table format
- [dbt](https://www.getdbt.com) v2 or dbt-core with dbt-duckdb, for transformations
- [Apache Arrow](https://arrow.apache.org) Flight SQL, for client connections

## Development

The stack needs Docker with Compose v2 and `make`. Start it, then run the smoke tests:

```bash
make up
```

```bash
make smoke
```

On first run, `make up` writes `deploy/compose/.env` from `.env.example` with a random value for each secret: the PostgreSQL password, the S3 secret key, the Quack token, the gateway's admin token and the first admin's password for the admin panel. It prints only that password, once. `make init` does the same on its own, and on an existing `.env` it fills in only what is missing, keeping every other value. The stack refuses to start while any secret in `.env` is still a `change-me` placeholder.

To run released images instead of building them (none are published yet; the first release will be 0.1.0), pull them from the GitHub Container Registry (`ghcr.io/naaico-tech/drakehouse-quack`, `-gateway`, `-worker` and `-control`, for linux/amd64 and linux/arm64). `DRAKEHOUSE_VERSION` picks the release, by default the one this checkout's Helm chart names; a commit SHA on `main` also works. Pass `IMAGES=published` to every `make` command that starts services (`up`, `worker-smoke`, `restore`), or export it. The smoke test images are still built locally.

```bash
make up IMAGES=published
```

`make up` builds the images and starts PostgreSQL, RustFS (S3-compatible storage), two Quack servers, the gateway, one dbt worker, the control plane and the edge. The edge is a Caddy proxy and the only service with a published port. On `localhost:8443` it serves TLS for both kinds of client: Flight SQL at `grpc+tls://localhost:8443`, and the admin panel at <https://localhost:8443>. Behind it, the gateway reaches the Quack servers over TLS too. All these certificates come from a development certificate authority the stack creates on first start. To have clients trust it, write its certificate to `deploy/compose/ca.pem`:

```bash
make ca
```

`make smoke` runs two sets of checks:

- **Inside the Quack server:** lake reads and writes, statement planning and spilling to disk work, and local files, URLs, other buckets, extension installs and setting changes are refused. It also records a current Quack limit: bound query parameters are refused on a connected session.
- **Through the edge over TLS, like any SQL client:** queries, lake writes and large results work, prepared statements take bound parameters (quotes, NULLs and dates included, with an injection attempt staying a plain value), more queries than the gateway's cap at once all succeed by queueing, and a missing or wrong token is refused. These checks use the break-glass admin token; per-user access is tested by `make control-smoke` (see [Access to data](#access-to-data)).

The gateway works around the Quack parameter limit by writing each bound value into the SQL as a typed literal. It attaches every Quack server in `QUACK_URIS` (comma-separated) and sends each statement to the one with the most free query slots, so load spreads and a busy server gets new work last. Each server gets `MAX_CONCURRENT_QUERIES` slots (default 4); the rest queue, and a query that waits longer than `QUEUE_TIMEOUT` (default `30s`) fails with `RESOURCE_EXHAUSTED`. A server the gateway can't reach leaves rotation, statements go to the others, and the gateway checks it every two seconds until it answers again. Statements fail with `UNAVAILABLE` only while no server answers. One statement still runs on one server: more servers add room for more statements at once, not speed for a single one.

`make down` stops the stack and deletes its data.

The stack also runs a dbt worker (`worker/`, dbt-core with dbt-duckdb and `dbt-drakehouse`). It takes its runs from a queue in the `control` schema of the catalog database, which the control plane creates: `control.projects` holds each project's kind (`dbt`), Git URL, ref and target schema, and `control.runs` holds each run's status, log and per-model results. To run a project, insert a row into `control.runs`. A worker claims it, fetches the project at its ref, runs `dbt build` through the gateway as the project's service account (see [Access to data](#access-to-data)) and records the outcome. Workers can run side by side without taking the same run, and a project runs one run at a time: its next run waits until the current one ends. A waiting worker touches its row in `control.workers` every 15 seconds, which is how the panel's Workers page knows it is up. A stopped worker (SIGTERM) finishes its current run first. The worker is optional: start the stack with `docker compose up -d --scale worker=0` (from `deploy/compose`) and everything else works; runs stay queued until a worker starts. To check it:

```bash
make worker-smoke
```

It starts two workers, serves the sample project in `examples/shop` over Git, and checks that a good run succeeds with its models readable in the lake, and that a run with a broken model fails with that model's error in the stored log. Both go through the gateway. A run whose post-hook macro writes a schema the service account may not write is refused by the gateway and fails with the refusal in its log. Each run's token is gone once it ends and shows in none of its logs or artifacts. A worker started with `DIRECT_ATTACH=true` runs the same hook unchecked. It also checks that two runs of one project go one after the other while runs of two projects go side by side, that a run whose worker is gone is marked failed, and that a worker given SIGTERM mid-run finishes the run and exits.

### Control plane and admin panel

The control plane (`control/`, Python with FastAPI) serves the admin panel at <https://localhost:8443>, through the edge: server-rendered pages with no front-end build. Your browser warns about the development certificate unless you trust `deploy/compose/ca.pem`. Sign in as `admin` with the password `make up` printed on first run (`CONTROL_ADMIN_PASSWORD` in `.env`), or, if that is empty, with the one-time password printed in `docker compose logs control`. Either way you choose your own password at first sign-in.

- **Overview:** the Quack server's health and DuckDB version, read through the gateway, and each project's latest run, failures first.
- **Workers:** a live view of what runs SQL and dbt. It lists the Quack servers, the workers that run statements: whether each is up or out of rotation, the statements it is running and its slots in use across all gateways, its memory in use and spilled to disk, and the gateways that attach it. Then the gateways, the coordinators in front of them: their Quack servers, query slots in use, statements waiting for a slot, and statements finished since each started. Below are the statements running now, with who sent each, on which Quack server and through which gateway, for how long and how many rows it has sent, and a button to kill each. You see and kill your own statements; a platform admin sees and kills everyone's, and every kill is in the audit log. It also lists the dbt workers, whether each is up and the run it is on. The page reloads every five seconds until you pause it.
- **Projects and runs:** add projects (today only dbt projects: Git URL, ref, target schema), run them now, schedule them with cron expressions (UTC), and read each run's full log and per-model results. Failed runs can be retried. The scheduler runs inside the control plane and queues runs in the same `control.runs` table the workers claim from.
- **Lake:** schemas, tables and views, and the snapshots that changed each table, read through the gateway with its admin token.
- **Connectors:** a platform admin names the databases and buckets outside the lake that will be mounted as catalogs of the same name: PostgreSQL, MySQL, an Iceberg REST catalog, or files in S3. Each is a *source* (read-only) or a *destination* (written by service accounts). Options are checked against strict patterns, and passwords and keys are encrypted in the catalog database with `CONNECTOR_KEY` and never shown again. Nothing mounts connectors yet. Give a source a read-only login, and a destination one that can write only its own database: a mount shows every schema its login can see.
- **Users and audit log:** local accounts with built-in roles (Platform admin, Security admin, Data engineer, Analyst, Viewer) and each user's effective permissions. Passwords and session tokens are stored only as hashes. Only a platform admin can grant or change platform admins, and the last platform admin can't be removed, disabled or demoted. Every change to users, roles, grants, tokens, projects, schedules, runs and connectors is written to the audit log with who made it.
- **Roles and SQL tokens:** custom roles and data grants, and personal tokens for SQL clients. See [Access to data](#access-to-data).
- **Single sign-on (optional):** people can sign in through an OpenID Connect provider, beside local sign-in. See [Single sign-on](#single-sign-on).

#### Single sign-on

Set these on the control plane (in the Helm chart, `control.oidc`):

| Variable | Meaning |
| --- | --- |
| `OIDC_ISSUER` | The provider's issuer URL; it must serve `/.well-known/openid-configuration`. Single sign-on is off while this is empty. |
| `OIDC_CLIENT_ID`, `OIDC_CLIENT_SECRET` | The client registered with the provider, whose redirect URL is `https://<edge host>/login/sso/callback`. |
| `OIDC_ROLE_MAP` | Which roles each group gives, as `group=role` pairs: `data-team=analyst,ops=platform_admin`. |
| `OIDC_GROUPS_CLAIM` | The ID token claim that lists the person's groups (default `groups`). |
| `OIDC_SCOPES` | Scopes to ask for (default `openid profile email`). |
| `OIDC_LABEL` | How the sign-in page names the provider (default `single sign-on`). |

The first sign-in creates an account named after the `preferred_username` claim (or the email address before the `@`), tied to the provider's subject. It has no password, so it can only sign in through the provider. Every sign-in sets the account's roles from the groups in the ID token (or, if the ID token has no groups claim, from the provider's userinfo endpoint), so changes made to them in the panel last only until the next sign-in. Someone whose groups map to no role is refused, and a disabled account stays disabled. If the name is already taken by another account, the sign-in is refused rather than linked to it. Settings shows the provider and the mapping.

Each page is also the API: send `Accept: application/json` to get JSON, and post changes as form fields. Permissions are checked the same way for both.

#### Triggering runs from CI

A few routes also take a token instead of a session cookie, sent as `Authorization: Bearer <token>`: `POST /projects/{id}/run` queues a run, `GET /runs/{id}` returns its status and log, and `GET /runs/{id}/artifacts/{name}` returns `manifest.json`, `run_results.json` or `run.log`. Every other route refuses a token, so a leaked token can't manage users or projects. The token can be a personal one from the **SQL tokens** page, which acts with its user's permissions, or a project's **CI token**, which someone who manages users makes on the projects page (`POST /projects/{id}/tokens` with `name` and optional `expires_minutes`). A CI token belongs to the project's service account. It acts with that account's roles, so give the account a role with *Run and retry projects* and *View* beside its write grants, and it reaches only its own project. The control plane reads the token on every request, so a revoked or expired token stops working at once. For example, from GitHub Actions or Airflow:

```bash
run=$(curl -fsS -X POST -H "Authorization: Bearer $DRAKEHOUSE_TOKEN" -H "Accept: application/json" https://lake.example.com/projects/3/run | jq .id)
until status=$(curl -fsS -H "Authorization: Bearer $DRAKEHOUSE_TOKEN" -H "Accept: application/json" https://lake.example.com/runs/$run | jq -r .run.status); [ "$status" = success ] || [ "$status" = failed ]; do sleep 10; done
[ "$status" = success ]
```

To test the control plane and per-user access over HTTP and Flight SQL:

```bash
make control-smoke
```

It runs over HTTPS and Flight SQL through the edge. It signs in as the first admin, adds the sample project in `examples/shop` with a schedule, checks that a run with a broken model fails with its log readable, and checks that the lake page shows the project's tables and their snapshots. It checks that a CI token queues a run and polls it to success, and that a token without *Run and retry projects*, another project's token, and a revoked or expired token are refused. It then has a security admin create a Viewer, and checks that the Viewer can read every page but can't change anything. Finally it runs the access checks listed under [Access to data](#access-to-data).

### Access to data

People reach the lake through the gateway with **personal tokens**. Each user creates their own on the **SQL tokens** page. A token is shown once, stored only as a SHA-256 hash, and can be revoked by its owner or by anyone who manages users. It can be given an expiry, from a minute to 366 days (`expires_minutes` in the API; the page offers 90 days by default), after which the gateway refuses it. The page shows when each token was last used: each gateway records that about once a minute, in one write for all tokens, not on every query. The Queries page's own token expires with the session.

What a token can do comes from its user's **roles**. A role combines platform permissions (such as *Run SQL*) with **data grants**: *read* or *write* (write includes read) on one lake schema, or on one table in it. Roles only add access; there are no deny rules. Built-in roles can be given data grants too. Custom roles carry any permission except *Grant, remove or change platform admins*, which stays with the built-in Platform admin role, so the last-platform-admin protection keeps working. A token works only if its user's roles include *Run SQL*. Platform admins aren't limited by grants.

The admin panel's **Connect** page shows the client setups below, for Python, dbt and JDBC tools, filled in with your deployment's address. To query the gateway from your own machine with Python (`pip install adbc-driver-flightsql pyarrow`), after `make ca`:

```python
import adbc_driver_flightsql.dbapi as flightsql

conn = flightsql.connect(
    "grpc+tls://localhost:8443",
    autocommit=True,
    db_kwargs={
        "adbc.flight.sql.authorization_header": "Bearer <your token from the SQL tokens page>",
        "adbc.flight.sql.client_option.tls_root_certs": open("deploy/compose/ca.pem").read(),
    },
)
cur = conn.cursor()
cur.execute("SELECT count(*) FROM lake.my_schema.my_table")
print(cur.fetchall())
```

How the gateway enforces it:

- **Token lookup.** The gateway reads tokens, users, roles and grants straight from the control plane's tables in the catalog database (`PG_DSN`), with a PostgreSQL login of its own, `drakehouse_gateway`. The control plane creates that role at start-up, or updates its password, and grants it only what the gateway needs: reading those tables (not users' password hashes), recording when tokens were last used, writing the statement log, and reporting its status and taking kills for the Workers page. It has no access to the lake's catalog or anything else. Compose takes its password from `GATEWAY_PG_PASSWORD` in `.env`; the Helm chart generates one. Creating the role needs a catalog login that may create roles; with one that can't, create `drakehouse_gateway` yourself with that password, and the control plane only grants it. It does not call the control plane, so SQL clients keep working while the panel is down or being upgraded, and no internal API or service credential is needed between the two. A token's user and grants are cached for 30 seconds: a revoked token, a disabled user or a removed grant stops working within that time.
- **Plan-based checks.** Before running a statement, the gateway asks the Quack server to plan it, without running it, with `json_serialize_plan`. It then checks every table the plan reads or writes against the caller's grants. This catches tables reached through CTEs, joins, subqueries and views, because a view is expanded into its tables for whoever reads it. The plan and the statement run inside one transaction, so a view replaced in between can't change what runs. This applies to plain statements, prepared statements (each row of parameters) and updates. A Flight ticket or prepared-statement handle carries its SQL, which is checked again against whoever redeems it, so a made-up or replayed ticket gains nothing.
- **Catalog metadata shows only what you may read.** `SHOW TABLES`, `SHOW ALL TABLES`, `DESCRIBE`, `information_schema` and the `duckdb_tables()`, `duckdb_columns()`, `duckdb_schemas()` and `duckdb_views()` family work for everyone with *Run SQL*. A statement that reads only catalog metadata runs on a private, empty DuckDB in the gateway that holds just the lake schemas, tables and columns the caller may read, with no files, extensions or settings. So no query can show more than the grants. Views there show their columns but not their definitions. A statement that mixes metadata with table reads is refused. Flight SQL's own metadata calls (GetCatalogs, GetDbSchemas, GetTables and GetTableTypes, which BI tools and ADBC's `get_objects` and `get_table_schema` use to browse) answer from the same private catalog.
- **Fail closed.** Anything the check doesn't recognise is refused: statements that don't plan, more than one statement at a time, plan operators not on a known list, and table functions other than `range`, `generate_series`, `unnest` and the catalog functions above. The Quack server's own lockdown (no files, URLs, `ATTACH`, `INSTALL` or `SET`) still applies underneath.
- **Statement log.** Each gateway records every statement it runs or refuses: who sent it and with which token, its SQL (the first 4,000 characters, with bound parameters written in), the rows it returned or changed, how long it took, and whether it was refused and why. Queries only hand the entry to a buffer, and each gateway writes the buffer to `control.statement_log` every two seconds in one insert, so logging never slows a query. If the database can't be reached, those entries are dropped and the gateway logs how many. The Queries page shows the history: your own statements, or everyone's for a platform admin. The control plane deletes entries older than `STATEMENT_LOG_DAYS` (default 30; `control.statementLogDays` in the Helm chart) once an hour.
- **Live statements and kills.** The Workers page has no connection to the gateways: they meet in the catalog database, like everything else. Every two seconds each gateway writes its status and the statements it is running to its own row in `control.gateways`, and takes the kills the panel left for it in `control.query_kills`. So the page and a kill lag by up to two seconds, and a statement shorter than that may never show as running. A killed statement is cancelled on its Quack server, its client gets an `ABORTED` error naming who killed it, and the statement log records the same. The Quack server's figures are read through a free query slot every ten seconds; while every slot is busy the last ones stand. Statements aren't measured one by one: memory is the Quack server's total. The gateway's metrics on port 9090 include [`drakehouse_gateway_quack_up`](#gateway-metrics) for each of its Quack servers.
- **Break-glass token.** `GATEWAY_ADMIN_TOKEN` (`ADMIN_TOKEN` in the gateway) still works and skips grant checks, though not the Quack lockdown. The control plane uses it for the overview and lake pages, which read catalog metadata. Keep it out of people's hands, and rotate it by changing the secret and restarting the gateway and control plane.

Current limits of the checks:

- Tables must be named in full, as `lake.schema.table`.
- DuckLake's snapshot functions, such as `lake.snapshots()`, are refused for anyone checked, since they read the lake's history. So are `SET`, transactions sent as SQL and `EXPLAIN`.

**dbt projects run as service accounts.** Each project gets its own service account (`dbt-project-<id>`), a user that can't sign in. It holds only the CI tokens made for it (see [Triggering runs from CI](#triggering-runs-from-ci)) and the workers' run tokens. Give it a role with *Run SQL* and *write* grants on the schemas the project builds.

**Runs go through the gateway by default.** The worker runs dbt with the `drakehouse` adapter against the gateway (`GATEWAY_URI`), not against the lake. So every statement of the run, hooks, macros and `run_query` included, is checked against the service account's grants and logged under its name, like any SQL client's, and the models are spread over the Quack servers. A hook that writes a schema the account has no grant on is refused, and the run fails with the gateway's refusal in its log. A run now also needs the gateway and a Quack server, which restart in a rolling upgrade: models that fail because they can't be reached run again with `dbt retry`, after 15, 30 and 60 seconds (`RETRY_PAUSES`), and the run's results combine the attempts. This is the default because a project's Git repository then can't reach any further into the lake than its service account's grants allow, whoever can push to it.

The run's token works like this:

- The worker makes it when it claims the run: a new random token for the project's service account, stored as a hash in `control.api_tokens` like a CI token and named `worker run <id>`, so it shows on the SQL tokens page while the run goes and revoking it there stops the run's SQL. It is never the gateway's admin token.
- It expires two minutes after it is made. The run's heartbeat pushes that out every 15 seconds, so a worker that dies takes its token with it within two minutes, as it does its run. The worker deletes the token once dbt ends, and the gateway may honour it for its 30-second cache time after that.
- dbt gets it as `DBT_ENV_SECRET_DRAKEHOUSE_TOKEN`. dbt masks such variables in its output and lets only `profiles.yml` read them, so a project's macros can't print it. The worker logs commands, not the environment, and the token is in neither the run's log nor its artifacts.
- dbt sees only `DBT_*` variables, `PATH`, `HOME`, the proxy settings and `GATEWAY_URI` from the worker's environment. It gets no PostgreSQL, catalog or bucket credentials. The adapter refuses Python models and dbt-duckdb plugins, the only ways a project could run Python in the worker.

The worker itself still holds the catalog login (for the run queue and the run tokens) and the bucket keys (to upload artifacts to `runs/<id>/`), so it can't drop them yet; dbt just never sees them. A worker database login limited to the control tables, and bucket keys limited to `runs/`, would take them away.

Before `dbt build`, the worker runs `dbt ls` to list every model, seed and snapshot the project will create, and starts the run only if the service account may write each one and, through the gateway, has *Run SQL*. Otherwise the run fails with the missing grants in its log. On the gateway path this check is no longer what enforces the grants; the gateway is. It stays because it fails a run before any of its models are written and names every missing grant at once, rather than one model at a time halfway through.

**Direct attach is an option per worker.** A worker with `DIRECT_ATTACH=true` (Compose: `WORKER_DIRECT_ATTACH=true` in `.env`; Helm: `worker.directAttach: true`) attaches the lake itself with its own catalog and bucket credentials, as workers did before. Python models and dbt-duckdb plugins work only there. dbt projects are then trusted code: the `dbt ls` check covers the tables dbt says it builds, but SQL in hooks, `run-operation` macros, or any other SQL the project issues runs with the worker's full access to the lake. Only run projects from repositories you trust on such a worker. The switch is per worker, not per project: every project a direct-attach worker claims runs that way, so mixing the two means separate deployments, and today either kind may claim any project.

Upgrading from a version whose workers attached the lake directly: give each project's service account a role with *Run SQL* (or set the workers to direct attach), or its runs fail with a message saying so.

`make control-smoke` covers this end to end, over HTTP and Flight SQL:

- A project's run is refused until its service account has a write grant.
- A user with a read-only role creates a token in the panel and reads the granted schema.
- That token is refused when it writes, reads another schema directly or through a CTE, join or prepared statement, calls `read_csv`, or reads the Quack server's token table.
- Its `SHOW ALL TABLES`, `information_schema`, `duckdb_schemas()`, `duckdb_columns()` and `DESCRIBE` show the granted schema and nothing else.
- A ticket the client made up is checked like any statement.
- Its statements, refused ones included, show in that user's Queries page history, and in a platform admin's.
- The token stops working within the cache window once revoked, and a token given a one-minute expiry stops once it expires, with its last use shown.
- On Compose only, a second control plane signs people in through a mock OpenID Connect provider (`control/smoke/oidc_mock.py`): the account is created with the role its group maps to, the roles follow the groups at the next sign-in, unmapped groups and a local user's name are refused, and the account can't sign in with a password. It also checks that the gateway's database role can't read password hashes or any whole table.

The plan checks themselves are unit-tested in `gateway/access_test.go` against real plans from an embedded DuckDB.

### dbt from outside Drakehouse (prototype)

`dbt-drakehouse/` is a dbt adapter for running a dbt project from a laptop or a CI runner through the gateway, instead of on Drakehouse's own workers. dbt-duckdb generates the SQL, as on the workers, and the adapter sends each statement over Flight SQL (ADBC) with a token. So the gateway checks every statement against the token's grants and logs it, like any SQL client. Use a personal token, or a project's CI token whose service account has a role with *Run SQL* and *write* on the target schema. The gateway accepts CI tokens as well as personal ones.

```bash
pip install ./dbt-drakehouse
```

```yaml
# profiles.yml
shop:
  target: lake
  outputs:
    lake:
      type: drakehouse
      uri: grpc+tls://lake.example.com:443
      token: "{{ env_var('DRAKEHOUSE_TOKEN') }}"
      tls_root_certs: ca.pem   # only for a private CA, such as the development stack's
      pool: bi                 # optional, on Helm: run on another pool's gateways (see Pools)
      database: lake
      schema: shop
      threads: 4
```

To check it, from a container on a network of its own that reaches only the edge:

```bash
make dbt-gateway-smoke
```

It signs in as the first admin through the edge, adds a project with a CI token, and gives the project's service account *Run SQL* and *write* on one schema. It then builds `examples/shop` twice with extra models and checks the results. Every model must hold the seed's rows exactly once, with no staging tables left behind. A model in a schema without a grant must fail with the gateway's refusal, and the statements must show in the statement log. It also checks that the gateway, control plane, PostgreSQL and Quack server can't be reached from that network.

#### One run over several Quack servers

A gateway with several Quack servers (`QUACK_URIS`) spreads one dbt run's models over them. dbt opens a transaction per model, and its query comment names the model (`"node_id": "model.shop.orders"`). dbt leaves the comment off `BEGIN`, `COMMIT` and seed inserts, so the adapter adds it. The adapter also sends a session id per dbt connection (the `x-drakehouse-session` header). A `BEGIN` with that header *pins* the model to a server: the gateway picks the server with the fewest pinned models, then the most free slots, among those that answer, run the gateway's DuckDB version and have the lake attached. It then holds that query slot and its Quack session until `COMMIT` or `ROLLBACK`. The model's statements run there, inside its transaction, each still checked against the token's grants. Statements outside a model, such as dbt's metadata queries, go to any server. A server takes at most one fewer pinned models than it has slots (`MAX_CONCURRENT_QUERIES`), so other clients' statements always find a slot. A `BEGIN` that finds every server at that cap waits up to `QUEUE_TIMEOUT` like any statement, then fails the model. So keep dbt's `threads` at or below `(MAX_CONCURRENT_QUERIES - 1) × servers`, or raise `QUEUE_TIMEOUT`.

Each model reads the lake as of its own `BEGIN`, so it sees every model that committed before it, on any server. When a server dies mid-model, the statement fails, dbt rolls back and marks the model as an error, and the models after it are skipped. A statement already running on the server can hang until the connection times out or the server restarts (22 seconds in the Compose test; on Kubernetes, where a deleted pod's name stops resolving, 60 to 80 seconds). `dbt retry` reruns them; the gateway takes the dead server out of rotation within seconds. Only a failure before `BEGIN` is retried by the gateway itself, on another server. A pin that waits 10 minutes for its next statement, as when the client died, is rolled back. With several gateway replicas, the edge sends all of a session's calls to one gateway (Caddy's `lb_policy header X-Drakehouse-Session`), since only that gateway holds its pins; calls without the header still go to any replica. When the gateways change (one stops, or the pool is scaled), the edge sends some sessions to another gateway, which has none of their pins. The adapter marks each statement it sends inside an open transaction (`/* drakehouse: in transaction */`), and a gateway refuses a marked statement it holds no pin for, so a model fails whole, for `dbt retry`, instead of running its remaining statements one transaction each.

The gateway logs each pin (`pin open: model.shop.orders on quack:quack-1:9494, session <id>`, and `pin close` with how long it was held). Its metrics show [`drakehouse_gateway_models_pinned{server}`](#gateway-metrics) (now) and [`drakehouse_gateway_models_total{server}`](#gateway-metrics). To check it, in Compose:

```bash
make dbt-distributed-test
```

It builds a 20-model project with four layers of dependencies (tables, two views and an incremental model) twice, each time through a gateway with both Quack servers and through `gateway-single`, which has only the first. Both servers must have models pinned at the same moment, and every table must match the single-server run. No model may read stale data: each run writes a new salt in the base models, and every model passes it on only when all its inputs carry it. It also checks the adapter's refusals. Then it kills `quack-1` as soon as a model is pinned to it: the run must fail those models, `dbt retry` must finish it, and the tables must still match.

`make kind-distributed-test` runs the same test on kind, through the edge, against a release with two Quack servers and two gateways (and a one-server pool for the comparison run). It also checks from the gateways' logs that models ran through both gateways and that each dbt session stayed on one. Then it deletes a Quack pod mid-run, and then a gateway pod, and `dbt retry` must finish each run with matching tables.

What works through the gateway: seeds, views, tables (including with an enforced contract), ephemeral models, incremental models with the `delete+insert` (the default), `append` and `merge` strategies, snapshots, data tests, hooks the grants allow, `dbt show` and `dbt docs generate`.

Limits:

- **One statement at a time.** The gateway refuses scripts, so the adapter splits dbt's scripts into statements (with DuckDB's parser) and sends them one by one. dbt's `BEGIN`, `COMMIT` and `ROLLBACK` go through: each model runs in one transaction, on one Quack server (see below).
- **Seeds are inserted with bound parameters**, 1,000 rows per statement, because dbt-duckdb's usual `COPY` reads a file that is on the client, not the server. The gateway writes each value into the SQL as a literal, so large seeds are slow. Keep big data out of seeds.
- **Staging tables are real tables.** Incremental models and snapshots stage rows in a table beside the model, named `<model>__dbt_tmp…`, instead of a temporary table, which would live in one gateway query slot only. dbt drops it afterwards. A run that dies midway leaves it behind.
- **Refused:** Python models, models with a `database` other than the lake (a table in one Quack server's own database is invisible to the others), projects that turn off dbt's query comment or drop its `node_id`, dbt-duckdb plugins and `external` materializations (they need a local DuckDB), and anything the gateway refuses for every checked token, such as `ANALYZE`, `SET`, `EXPLAIN`, `COPY`, `ATTACH` and DuckLake's snapshot functions. Statements must name tables in full, which dbt always does.
- **Query slots.** Each dbt thread holds a gateway connection, and a gateway runs `MAX_CONCURRENT_QUERIES` statements at once (default 4) and queues the rest for up to `QUEUE_TIMEOUT`. Keep `threads` at or below that.
- **No cancellation.** Stopping dbt doesn't cancel a statement already sent.

### The edge and TLS

The edge sends every Flight SQL call (the gRPC methods under `/arrow.flight.protocol.FlightService/`) to the gateway, and everything else to the admin panel, so one port and one certificate serve both. Docker Compose and the Helm chart use the same `deploy/helm/drakehouse/files/Caddyfile`. The gateway and the control plane have no published ports of their own.

To serve a real hostname with a Let's Encrypt certificate, set these in `.env` and run `make up`. The hostname's DNS must point at the machine, and port 443 must be reachable from the internet:

```bash
EDGE_HOST=lake.example.com
EDGE_TLS=ops@example.com
EDGE_BIND=0.0.0.0
EDGE_PORT=443
```

`EDGE_TLS` is the rest of Caddy's `tls` directive. An email address requests a certificate from Let's Encrypt. Two paths, as files mounted into the `edge` service, use your own certificate and key. Clients then connect to `grpc+tls://lake.example.com` and <https://lake.example.com> and need no `ca.pem`.

### Backing up the catalog

The catalog database holds DuckLake's metadata, the list of tables, snapshots and data files, and the control plane's `control` schema with users, projects and runs. To dump it with `pg_dump` and upload it to the lake bucket as `backups/catalog/ducklake-<UTC time>.dump`:

```bash
make backup
```

Connector passwords and keys in the dump are encrypted with `CONNECTOR_KEY` (in `deploy/compose/.env`, or the chart's Secret). Keep the key with the backups: a restored catalog's connectors can't reach their systems without it.

To restore the latest backup, or a named one with `BACKUP=ducklake-20261205T184035Z.dump`:

```bash
make restore
```

`make restore` stops every service that uses the catalog, downloads the backup, and replaces the catalog's tables with `pg_restore --clean --single-transaction`. It then runs `make up`. If the restore fails, nothing is changed; run `make up` to start the services again.

The backup holds the catalog, not the data. Data files stay in the bucket, and a restored catalog points at the files of its own snapshots. So a backup restores fully only while those files still exist. Don't expire snapshots or delete old files further back than your oldest backup you might restore. Files written after the backup are left in the bucket, unreferenced. Backups aren't deleted automatically.

### Timed install test

The install test goes from nothing to a Python ADBC client running a query through the edge over TLS, with a goal of ten minutes. One `make` target runs it for each target and prints the time taken:

```bash
make exit-test
```

```bash
make kind-exit-test
```

`make exit-test` uses a fresh Compose project, `drakehouse-exit` by default (set `COMPOSE_PROJECT_NAME` to change it), and deletes its volumes first. `make kind-exit-test` creates a fresh kind cluster, also `drakehouse-exit` by default (set `KIND_CLUSTER`), deleting any cluster of that name first. Both build the images without the build cache, as on a new machine. With `PREBUILT=1`, `make kind-exit-test` instead loads `drakehouse/<name>:exit` images built beforehand, as a stand-in for pulling the published ones. They then install the client into a new virtual environment, and write and read a lake table through the edge. Both leave the stack running: stop it with `make down` or `make kind-down` with the same name.

Measured on 6 December 2026 on an Apple-silicon Mac with Docker Desktop:

| Target | Install to first query | Goal |
|---|---|---|
| Docker Compose, images built | 7m11s: image builds 6m15s, start 42s, client and query 14s | met |
| kind, images loaded (`PREBUILT=1`) | 4m23s: cluster 42s, image load and `helm install --wait` 3m29s, client and query 12s | met |

Building the images from source takes most of the Compose time, set by the package mirrors; an earlier kind run that built them took 13m07s. The kind run loads the four images (2.7 GB unpacked) from the local Docker into the cluster instead of pulling them from GHCR, so a real install adds the download time on top. Neither run is on a fresh machine: the base images and the client's packages may be in local caches.

### Kubernetes (Helm)

The Helm chart in `deploy/helm/drakehouse` runs the same images, pulled from `ghcr.io/naaico-tech/drakehouse-<name>` at the chart's `appVersion` (set `<component>.image.repository` and `.tag` to use your own registry). The kind targets below build the images locally instead, with `deploy/k8s-tests/local-images.yaml`. By default it expects your own PostgreSQL and S3-compatible bucket, as a production install should have. Set `postgresql.host` and `s3.endpoint`, plus the password and keys under `secrets`; `values.yaml` lists the rest. For a trial, install with `-f deploy/helm/drakehouse/values-trial.yaml` instead: it adds a bundled PostgreSQL and RustFS, each a single pod with no replication or backups of its own.

```bash
helm install drakehouse deploy/helm/drakehouse -n drakehouse --create-namespace -f my-values.yaml
```

What runs:

- **Quack servers**, a StatefulSet per pool (`quack.replicas`), with a PodDisruptionBudget so drains take them one at a time.
- **Flight SQL gateways**, a StatefulSet per pool with two replicas and a PodDisruptionBudget (`gateway.replicas`). Every gateway attaches all of its pool's Quack servers and sends each statement to the least busy one. `gateway.maxConcurrentQueries` is per gateway and server, so a server can run up to that many times the pool's gateways at once: size its `memoryLimit` for that.
- **dbt workers**, a Deployment scaled by a HorizontalPodAutoscaler on CPU, from 1 to 4 (`worker.autoscaling`); `values-trial.yaml` caps it at 2, since four dbt runs at once plus the rest of the stack overrun an 8 GB Docker VM. The autoscaler needs the cluster's metrics-server; without one it keeps the minimum. A stopping worker finishes its current run first, for up to `worker.terminationGracePeriodSeconds` (15 minutes; see [Upgrading](docs/upgrade.md)). One that loses PostgreSQL while it stops, as when its namespace is deleted along with the bundled PostgreSQL, exits within a minute and leaves its run for the dead-run sweep to fail. Set `worker.enabled: false` to run without workers.
- **The control plane and the edge**, Deployments.
- Optionally **PgBouncer** in front of PostgreSQL (`pgbouncer.enabled`), in transaction mode by default. The gateways, the workers, the control plane and Quack's DuckLake catalog then connect through it. Backups and restores still go straight to PostgreSQL. Transaction pooling suits them all: none keeps session state between transactions, their advisory locks are per transaction, and PgBouncer keeps track of the prepared statements the gateway (pgx) and the workers and control plane (psycopg) make. `make kind-pgbouncer-test` runs the full smoke suite through it on kind.

**Pools.** `quack.pools` adds named pools of Quack servers, each with its own gateways, for example to keep a heavy team's queries off everyone else's servers. Each pool reads the same lake. A client picks a pool by sending the `X-Drakehouse-Pool: <name>` header with its Flight SQL calls; without the header it uses the default pool. The header picks servers, not permissions: what a user may read is still decided by their grants.

These are generated on first install and kept on upgrade:

- the PostgreSQL password, the S3 keys, the Quack token, the gateway's break-glass admin token and the first admin's password for the admin panel, all in the `<release>-drakehouse-secrets` Secret
- the gateway's own PostgreSQL password, in the `<release>-drakehouse-gateway-db` Secret (`gateway.database`; PgBouncer's user list includes it when PgBouncer is on)
- a private CA and the Quack servers' certificate, which the gateway uses to reach them over TLS; set `quack.tls.existingSecret` to bring your own (for example from cert-manager)

The edge is the chart's way in, using the same Caddyfile as Docker Compose. It is a Service on port 443 serving Flight SQL (`grpc+tls://<host>:443`) and the admin panel (`https://<host>/`). It spreads Flight SQL calls over every ready gateway of the pool and stops sending to one that is going away. The gateway and the control plane stay cluster-internal. The Service is `ClusterIP` by default, so reach it with `kubectl port-forward`. Set `edge.service.type=LoadBalancer` (or `NodePort`) to expose it. The edge terminates TLS itself, so it needs no Ingress controller. Put any load balancer in front of it in TCP (passthrough) mode.

By default the edge's certificate comes from its own private CA, generated on install. It covers the Service's names, `localhost` and `127.0.0.1`, plus any names in `edge.tls.hosts`. Clients trust `ca.crt` from the `<release>-drakehouse-edge-tls` Secret. For a real hostname, set `edge.tls.existingSecret` to a `kubernetes.io/tls` Secret for it, for example a cert-manager Certificate. For a release named `drakehouse`:

```bash
kubectl get secret drakehouse-edge-tls -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.pem
```

```bash
kubectl get secret drakehouse-secrets -o jsonpath='{.data.gateway-admin-token}' | base64 -d
```

```bash
kubectl get secret drakehouse-secrets -o jsonpath='{.data.control-admin-password}' | base64 -d
```

```bash
kubectl port-forward svc/drakehouse-edge 8443:443
```

Then open <https://localhost:8443> and sign in as `admin` with that password; you choose your own password at first sign-in. Create a personal token on the SQL tokens page and connect as in the Python example above, using `ca.pem` from the Secret. The gateway reads personal tokens from the control plane's tables in the catalog database.

**Network policies** are on by default (`networkPolicy.enabled`). Every pod of the release refuses connections except these:

- Only gateways reach the Quack servers, on port 9494.
- Only the edge reaches the gateways and the control plane; the control plane also reaches the gateways, for its own queries.
- The Quack servers, gateways, workers, control plane and backup jobs reach PostgreSQL, or PgBouncer when it is on.
- The Quack servers, workers and backup jobs reach the bucket.
- Workers may also reach the internet on ports 22, 80, 443 and 9418, to fetch dbt projects and packages (`networkPolicy.workerEgress`).
- Workers reach the gateways, which run their dbt, unless `worker.directAttach` is on.
- Anyone may reach the edge, and anyone in the cluster may scrape the gateways' metrics (`networkPolicy.metricsFrom`).

With an external PostgreSQL or bucket, the chart doesn't know their addresses and allows egress to them anywhere on their port. Set `networkPolicy.postgresql.to` and `networkPolicy.s3.to` to narrow that. The policies need a CNI that enforces them, such as Calico, Cilium or kind's kindnet. On a managed cluster, check that enforcement is turned on.

<a id="gateway-metrics"></a>
**Metrics.** Each gateway serves Prometheus metrics on port 9090 at `/metrics`, through the `<release>-gateway-pods` headless Service:

| Metric | Type | Labels | What it shows |
|---|---|---|---|
| `drakehouse_gateway_calls_total` | counter | `method`, `code` | Flight SQL calls by method and gRPC status code |
| `drakehouse_gateway_refusals_total` | counter | `reason` | Calls refused by reason (`busy`, `denied`, `unauthenticated`) |
| `drakehouse_gateway_queue_wait_seconds` | histogram | `le` (on `_bucket`) | Time queries waited for a query slot, including those refused as `busy` (also exports `_bucket`, `_sum`, `_count`) |
| `drakehouse_gateway_queries_waiting` | gauge | — | Queries waiting for a query slot now |
| `drakehouse_gateway_query_slots` | gauge | `state` | Query slots on Quack servers in rotation (`total`, `free`) |
| `drakehouse_gateway_quack_up` | gauge | `server` | Whether each Quack server is in rotation (`1`) or unreachable (`0`) |
| `drakehouse_gateway_models_pinned` | gauge | `server` | dbt models pinned to each Quack server now |
| `drakehouse_gateway_models_total` | counter | `server` | dbt models pinned to each Quack server since the gateway started |

**Quack restarts.** A gateway reconnects to a Quack server by itself after the server restarts: each statement's first round trip checks the connection, and if the server no longer knows it, the gateway opens a new one and goes on. While a server can't be reached, it is out of rotation and statements go to the pool's other servers, so clients don't see the restart unless a statement was running on it at that moment. A Quack server exits as soon as it is asked to stop (SIGTERM, as when Kubernetes deletes or drains its pod), so the gateways move new statements to the pool's other servers at once rather than after the grace period. Only while none of the pool's servers can be reached do statements fail with `UNAVAILABLE` and the gateway's `/ready` on port 9090 answers 503, so the edge sends calls to other gateways.

**Upgrading.** [docs/upgrade.md](docs/upgrade.md) is the runbook: back up the catalog, try the new version on a shadow copy, then roll it out. Every component rolls without stopping the service.

The `<release>-drakehouse-backup` CronJob dumps the catalog to the lake bucket every night at 03:00 UTC, the same way `make backup` does (`backup.schedule`; `backup.enabled=false` turns it off). To take a backup now:

```bash
kubectl create job --from=cronjob/drakehouse-backup drakehouse-backup-now
```

To restore one, stop the catalog's users first. Then run a Job from the suspended `<release>-drakehouse-restore` CronJob, which restores the latest backup. To restore a named one, first run `kubectl set env cronjob/drakehouse-restore -c download BACKUP=<file name>`. Then start everything again:

```bash
kubectl scale deploy/drakehouse-edge deploy/drakehouse-control deploy/drakehouse-worker statefulset/drakehouse-gateway statefulset/drakehouse-quack --replicas 0
```

```bash
kubectl create job --from=cronjob/drakehouse-restore drakehouse-restore-1 && kubectl wait --for=condition=complete job/drakehouse-restore-1 --timeout 5m
```

```bash
helm upgrade drakehouse deploy/helm/drakehouse --reuse-values
```

With pools, scale their StatefulSets too (`drakehouse-quack-<pool>`, `drakehouse-gateway-<pool>`).

To try it on a throwaway [kind](https://kind.sigs.k8s.io) cluster you need Docker, `kind`, `helm` and `kubectl`:

```bash
make kind-smoke
```

```bash
make kind-down
```

`make kind-smoke` creates the cluster, builds the images and loads them into the cluster, then installs the chart with the trial values and two workers, and waits until everything is ready. It runs the Quack smoke tests inside the Quack pod. The gateway, control plane and worker smoke tests then run as `helm test` Pods; the gateway and control plane tests go through the edge over TLS. Then it runs a catalog backup from the CronJob, and last checks the network policies: a pod that isn't allowed to connect fails, and an allowed one succeeds. The cluster uses its own kubeconfig in `~/.kube/`, so your current `kubectl` context is left alone. `make kind-down` deletes the cluster.

Two more tests run on the same cluster, each in namespaces of its own that it deletes at the end:

```bash
make kind-upgrade-test
```

```bash
make kind-shadow-test
```

`make kind-upgrade-test` tests a rolling upgrade under load. It installs the chart, starts six dbt runs of over a minute each, and queries through the edge every second. Mid-run, it upgrades to the next patch version of the chart with new image tags and a changed Quack setting. It passes if the upgrade completes, every pod runs the new images, PostgreSQL wasn't restarted, and every dbt run succeeds. Set `QUACK_REPLICAS=2` to run it with two Quack servers. `make kind-shadow-test` runs the runbook's shadow-copy step and checks the copy.

Measured on 7 December 2026 on kind on an Apple-silicon Mac, with dbt runs of about 66 seconds:

| Quack servers | Upgrade took | dbt runs | Queries through the edge during the upgrade |
|---|---|---|---|
| 1 (the default) | 45s: `helm upgrade` 37s, then the old workers finishing their runs | 6 of 6 succeeded | 35 ok, 2 failed while the Quack server restarted |
| 2 (`QUACK_REPLICAS=2`) | 1m09s; the old workers had finished by the time `helm upgrade` returned | 6 of 6 succeeded | 58 ok, 0 failed |

Both times two runs finished on old workers during the upgrade and four ran on the new ones.

More tests cover what the trial install leaves out, each in its own namespace on the same cluster:

```bash
make kind-autoscale-test
```

`make kind-autoscale-test` installs metrics-server, which kind lacks, and queues six dbt runs that each keep a CPU busy for two minutes. On 6 December 2026 the autoscaler added a second worker 26 seconds after the runs were queued and a third after 56 seconds. Every run succeeded, and it went back to one worker 5½ minutes after the last run ended, the autoscaler's default scale-down delay. The test caps the autoscaler at three workers (`MAX_WORKERS`): four dbt runs at once plus the rest of the stack overran a shared 8 GB Docker VM.

```bash
make kind-pgbouncer-test
```

`make kind-pgbouncer-test` installs the chart with `pgbouncer.enabled=true` and runs `make kind-smoke`'s suites through it, including the gateway's own database role and the statement log. It checks that every connection to PostgreSQL comes from PgBouncer and that the gateway logs in as its own role. Then it runs a load: 32 SQL clients through the edge, 100 queries each, while two dbt runs go. It turns PgBouncer off and runs the same load again. On 6 December 2026, with two gateways and two workers:

| | Peak PostgreSQL connections | Queries |
|---|---|---|
| With PgBouncer | 5 (gateway 2, catalog user 3) | 3,200 ok in 22s, median 0.18s |
| Without | 12 (gateway 2, catalog user 10) | 3,200 ok in 23s, median 0.19s |

Every connection the Quack server, the workers and the control plane hold for the catalog goes to PostgreSQL itself without PgBouncer. That count grows with each replica, while PgBouncer's stays at what is in use at once (at most `pgbouncer.defaultPoolSize` per user).

```bash
make kind-external-test
```

`make kind-external-test` runs PostgreSQL and an S3 service (RustFS) as plain manifests in a namespace of their own, then installs the chart against them with the production defaults, not `values-trial.yaml`. Its PostgreSQL login is like a managed database's admin: not a superuser, but it owns the database and may create roles, so the control plane can create the gateway's login. `networkPolicy.postgresql.to` and `networkPolicy.s3.to` allow only those two pods, and the network policy probes check that a decoy pod listening on both ports in the same namespace can't be reached. Then it runs `make kind-smoke`'s suites.

kindnet enforces the policies with two gaps the tests work around: a new pod's first second or two isn't filtered yet, and traffic to the node's own addresses, such as the Kubernetes API, is never filtered.

## Contributing

Bug reports from trying the development stack are the most useful help right now. [CONTRIBUTING.md](CONTRIBUTING.md) covers the development setup, how to run each test suite and how to send a change. Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report security problems privately, as [SECURITY.md](SECURITY.md) describes. Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## Trademarks

Drakehouse is an independent project. It is not affiliated with DuckDB Labs, the DuckDB Foundation, or dbt Labs. DuckDB, DuckLake and dbt are the names of their respective owners.

## Licence

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).
