# Changelog

All notable changes to the backend-guard plugin are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.1.3] - 2026-12-30

### Fixed

- Cluster scope with `hold_timeout` below 1: a client that waited as long as
  `Retry-After` said could be refused every time while there was a free slot,
  because the node gave the slot back before the client returned. The node now
  keeps asking for one slot more than it uses until that time is over.
  This helps a client that returns to the same Kong node; see "Choosing
  `hold_timeout`" in the README for the others.

### Changed

- The fix has a cost when clients do not come back. Measured with 4 Kong nodes,
  `limit: 50`, `hold_timeout: 0` and more load than the limit allows: 29.30% of
  the requests were rejected instead of 28.75% in 0.1.2, and all 50 slots were in
  use at some moment in 93.2% of the 5 s windows instead of 99.0%. In-flight
  requests never went over `limit`.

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

[0.1.3]: https://github.com/xuantu55/kong-plugin-backend-guard/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/xuantu55/kong-plugin-backend-guard/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/xuantu55/kong-plugin-backend-guard/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/xuantu55/kong-plugin-backend-guard/releases/tag/v0.1.0
