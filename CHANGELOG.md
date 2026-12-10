# Changelog

All notable changes to Limnos are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org). Until 1.0.0, a minor version may break compatibility; each such change says how to upgrade.

## [Unreleased]

The first release, 0.1.0, will contain:

- **Gateway:** an Arrow Flight SQL server that checks every statement against the caller's table grants, spreads statements over its Quack servers by free query slots, queues the rest, and takes unreachable servers out of rotation.
- **Quack servers:** DuckDB 2.0 with DuckLake, locked down to the lake's bucket, with no local files, URLs or extension installs.
- **Control plane and admin panel:** users, roles and grants, personal and CI tokens, single sign-on over OpenID Connect, projects with cron schedules, run logs, a Workers page, connectors, and an audit log.
- **dbt workers:** scheduled dbt runs through the gateway as each project's service account, with retries when the gateway or a Quack server is briefly unreachable.
- **dbt-limnos:** a prototype dbt adapter for running dbt from outside Limnos through the gateway, including one run spread over several Quack servers.
- **Deployment:** a Docker Compose stack with a Caddy edge serving TLS, catalog backup and restore, and a Helm chart with pools, PgBouncer, network policies and worker autoscaling.
