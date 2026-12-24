#!/bin/sh
# usage: [KONG_IMAGE=kong:3.9.5] run-redis.sh fuzz|model|redis ...   real redis:7.2 in Docker; everything is removed at the end
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd); id="bgt$$"
kong=${KONG_IMAGE:-kong:3.9.1}
trap 'docker rm -f $(docker ps -aq --filter "label=bg=$id") >/dev/null 2>&1 || :; docker network rm $id >/dev/null 2>&1 || :' EXIT
docker network create $id >/dev/null
r() { n=$1; shift; docker run -d --label bg=$id --network $id --name "$id-$n" --network-alias "$n" "$@" >/dev/null; }
up() { until docker exec "$id-$1" redis-cli ${2:-} ping >/dev/null 2>&1; do sleep 0.2; done; }
lua() { f=$1; shift; docker run --rm --label bg=$id --network $id -v "$root":/w:ro "$kong" resty --shdict 'guard 10m' --shdict 'kong_locks 1m' \
  -I /w -I /w/spec/backend-guard -I /w/spec/backend-guard/vendor "/w/spec/backend-guard/script/$f" "$@"; }
rc=0
wait_all() { for p in $pids; do wait "$p" || rc=1; done; pids=; }
pids=
r plain -p 127.0.0.1::6379 redis:7.2 --save ''; up plain
for what in "$@"; do case $what in
  fuzz) port=$(docker port "$id-plain" 6379 | sed 's/.*://')
    for s in 1 2 3 4; do python3 "$root/spec/backend-guard/script/fuzz.py" "$port" $s 5000 & pids="$pids $!"; done; wait_all ;;
  model) for s in 1 2 3 4; do lua model_spec.lua plain $s 300 & pids="$pids $!"; done; wait_all ;;
  redis) r locked redis:7.2 --save '' --requirepass test-only; ips=
    for i in 1 2 3; do r "c$i" redis:7.2 --save '' --cluster-enabled yes; done
    for i in 1 2 3; do up "c$i"; ips="$ips $(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id-c$i"):6379"; done
    docker exec "$id-c1" redis-cli --cluster create $ips --cluster-yes >/dev/null
    for i in 1 2 3; do until docker exec "$id-c$i" redis-cli cluster info | grep -q cluster_state:ok; do sleep 0.2; done; done
    lua redis_spec.lua plain locked c1 203.0.113.1 || rc=1
    # one primary, two replicas, three sentinels; Redis and Sentinel have different passwords
    auth='--requirepass test-only --masterauth test-only'
    r h1 redis:7.2 --save '' $auth
    h1=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id-h1")
    for i in 2 3; do r "h$i" redis:7.2 --save '' $auth --replicaof "$h1" 6379; done
    for i in 1 2 3; do r "s$i" redis:7.2 sh -c "printf '%s\\n' 'port 26379' 'requirepass sentinel-only' 'sentinel monitor main $h1 6379 2' \
      'sentinel auth-pass main test-only' 'sentinel down-after-milliseconds main 1000' 'sentinel failover-timeout main 5000' > /tmp/s.conf; exec redis-sentinel /tmp/s.conf"; done
    for i in 1 2 3; do n=0; until docker exec "$id-s$i" redis-cli -p 26379 -a sentinel-only --no-auth-warning sentinel master main 2>/dev/null | tr '\n' ' ' | grep -q 'num-slaves 2 num-other-sentinels 2'; do
      n=$((n + 1)); [ $n -lt 150 ] || { echo "sentinel s$i is not ready" >&2; exit 1; }; sleep 0.2; done; done
    lua sentinel_spec.lua s1 s2 s3 203.0.113.1 || rc=1 ;;
  *) echo "unknown: $what" >&2; rc=2 ;;
esac; done
exit $rc
