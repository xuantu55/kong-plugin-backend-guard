# backend-guard

A plugin for Kong OSS that keeps the number of requests in flight to a backend near a configured
`limit`, on one Kong node or across a cluster (through Redis). Over the limit, a request gets `429`.

It is not a per-user queue and does not deliver requests in order.
[The plugin's documentation](kong/plugins/backend-guard/README.md) describes what it does, every
configuration field, the metrics and the known limits.

Needs Kong 3.5 or later: older versions do not call a plugin's `configure`, so the plugin guards nothing
and answers 503 (with `enforce: false` it lets requests pass). Tested with Kong OSS 3.9.1 and 3.9.5; a
short test also runs on 3.5.0 and 3.8.0. Cluster scope needs Redis 6.2 or later.

## Install

Use LuaRocks 3.12 or later (`luarocks --version`). On LuaJIT, 3.11.1 and older can run bytecode that a
server sends in place of a rockspec; see the
[LuaRocks incident report](https://luarocks.org/security-incident-september-2026). The `kong:3.9.1`
image has 3.11.1, the `kong:3.9.5` image has 3.12.2.

On a machine or image that has Kong, as a user that may write to its LuaRocks tree (`root` in the Kong
images):

```sh
luarocks install kong-plugin-backend-guard
```

Or, from a checkout of this repository:

```sh
luarocks make kong-plugin-backend-guard-0.1.1-1.rockspec
```

Both also install `kong-redis-cluster` 1.8.0 from luarocks.org. The official Kong images have
neither `curl` nor `wget`, which LuaRocks needs to download: install one of them first.

Then enable the plugin and give it its shared dictionary:

```sh
export KONG_PLUGINS=bundled,backend-guard
export KONG_NGINX_HTTP_LUA_SHARED_DICT="kong_backend_guard 10m"
```

See [Install](kong/plugins/backend-guard/README.md#install) for the size of the dictionary.

## Tests

They need Docker and Python 3, and use the images `kong:3.9.1` and `redis:7.2`. Set `KONG_IMAGE`, for
example to `kong:3.9.5`, to test another Kong.

```sh
sh spec/backend-guard/run-unit.sh
sh spec/backend-guard/run-redis.sh redis model
python3 spec/backend-guard/e2e/test_score.py
mkdir -p ~/.cache
python3 spec/backend-guard/test_readme.py
python3 spec/backend-guard/e2e/smoke.py
```

[Pongo](https://github.com/Kong/kong-pongo) runs a short test on any Kong version:

```sh
KONG_VERSION=3.9.5 pongo run ./spec/backend-guard/pongo
```

`spec/backend-guard/vendor` holds an unchanged copy of
[kong-redis-cluster](https://github.com/Kong/resty-redis-cluster) for the tests, with its license.
It is not part of the installed plugin.

## Changes and security

See the [changelog](CHANGELOG.md). Report a vulnerability as the [security policy](SECURITY.md) says, not in
a public issue.

## License

[Apache-2.0](LICENSE). Copyright 2026 xuantu55. See [NOTICE](NOTICE).
