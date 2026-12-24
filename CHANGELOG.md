# Changelog

All notable changes to the backend-guard plugin are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.1.2] - 2026-12-24

### Changed

- All Lua code is now in `kong/plugins/backend-guard/`. The modules
  `kong.traffic.metrics`, `kong.traffic.redis` and `kong.traffic.response` are
  now `kong.plugins.backend-guard.metrics`, `.redis` and `.response`. A copy
  install needs only that directory; delete an old `kong/traffic/` copy. The
  plugin behaves as in 0.1.1.

## [0.1.1] - 2026-12-24

The plugin behaves as in 0.1.0.

### Added

- Documentation: how to install from LuaRocks, a security policy and this
  changelog.
- `spec/backend-guard/e2e/split.py`, a load test of a split network with two
  Redis primaries.

## [0.1.0] - 2026-12-24

First release: limits the number of requests in flight to a backend, on one
Kong node or across a cluster through Redis (standalone, Sentinel or Redis
Cluster).

[0.1.2]: https://github.com/xuantu55/kong-plugin-backend-guard/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/xuantu55/kong-plugin-backend-guard/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/xuantu55/kong-plugin-backend-guard/releases/tag/v0.1.0
