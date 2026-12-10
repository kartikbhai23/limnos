# Security policy

## Reporting a vulnerability

Please don't report security problems in public issues, pull requests or discussions.

Report them privately through GitHub: on the repository's **Security** tab, choose **Report a vulnerability**. Only the maintainers see the report. If you can't use GitHub's form, email [shahzad@naaico.com](mailto:shahzad@naaico.com) instead. Include what you found, how to reproduce it, and what an attacker could do with it.

We aim to acknowledge a report within a week, keep you updated while we fix it, and credit you in the advisory unless you'd rather not be named. Please give us a reasonable time to release a fix before you disclose the problem.

## Supported versions

Limnos has no release yet. Until it does, fixes go to `master` only. After 0.1.0, fixes go to the latest release.

## What counts

Limnos sits between SQL clients and the data, so we treat these as vulnerabilities:

- A way to read or write a table, or run a statement, that the caller's grants don't allow, through the gateway or the control plane.
- A way for a Quack server to reach local files, URLs, other buckets or extension installs that its locked-down configuration refuses.
- Token, password, session or connector-secret handling that leaks a secret or lets one be guessed or reused after it is revoked or expired.
- Privilege escalation in the admin panel or API, such as a user giving themselves a role they may not grant.
- A Helm chart or Compose default that exposes a service or secret it shouldn't.

These are not vulnerabilities in Limnos:

- Anything a holder of the gateway's break-glass admin token or the Quack token can do: those tokens grant full access by design.
- The development stack's self-signed certificates and its listening on localhost only.
- Bugs in DuckDB, DuckLake, dbt or other dependencies that Limnos doesn't make worse. Report those to their projects. If Limnos exposes one in a way it shouldn't, report it here too.
