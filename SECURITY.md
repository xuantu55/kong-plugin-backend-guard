# Security Policy

## Supported versions

| Version | Supported |
|---|---|
| 0.1.x | Yes |

## Reporting a vulnerability

Please report suspected vulnerabilities **privately**, not in a public issue or
pull request. Use GitHub's private vulnerability reporting for this repository:
open the **Security** tab of
[xuantu55/kong-plugin-backend-guard](https://github.com/xuantu55/kong-plugin-backend-guard),
choose **Report a vulnerability**, and describe the problem, the affected
version and a way to reproduce it.

You can expect an acknowledgement within a few days. Fixes are prepared in a
private advisory and released together with a [changelog](CHANGELOG.md) entry
and a GitHub security advisory.

## Scope

In scope: a way for a client to get past the limit other than the cases that
[the documentation](kong/plugins/backend-guard/README.md) describes, exposure
of credentials in logs, metrics or responses, and denial of service through the
plugin's own state in Redis or in the shared dictionary. Vulnerabilities in
Kong, Redis or the kong-redis-cluster library that are not specific to this
plugin should be reported to those projects.
