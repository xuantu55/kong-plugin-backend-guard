#!/bin/sh
# usage: [KONG_IMAGE=kong:3.9.5] run-unit.sh [name ...]   runs unit/<name>_spec.lua with real shared dicts, no Kong running
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
kong=${KONG_IMAGE:-kong:3.9.1}
[ $# -gt 0 ] || set -- $(cd "$root/spec/backend-guard/unit" && ls ./*_spec.lua | sed 's|^\./||; s|_spec\.lua$||')
rc=0
for name in "$@"; do
  docker run --rm -v "$root":/w:ro "$kong" resty --shdict 'guard 10m' --shdict 'tiny 12k' --shdict 'small 32k' \
    -I /w -I /w/spec/backend-guard "/w/spec/backend-guard/unit/${name}_spec.lua" || rc=1
done
exit $rc
