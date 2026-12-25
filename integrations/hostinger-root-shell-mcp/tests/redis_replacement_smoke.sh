#!/usr/bin/env bash
# Prove Redis fixture durability across replacement; no production data,
# credentials, external connections or published ports.
set -euo pipefail
image="${1:-redis:7-alpine}"
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image" >/dev/null
name="registry-continuity-fixture-$(cat /proc/sys/kernel/random/uuid | tr -d '-')"
vol="$name-data"
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || :
  docker volume rm "$vol" >/dev/null 2>&1 || :
}
trap cleanup EXIT
wait_ready() {
  for i in $(seq 1 40); do
    if docker exec "$name" redis-cli ping 2>/dev/null | grep -qx PONG; then return 0; fi
    sleep .25
  done
  return 1
}
start_fixture() {
  docker run -d --name "$name" --network none -v "$vol:/data" "$image" \
    redis-server --save '' --appendonly "$1" --appendfsync always >/dev/null
  wait_ready
}
stop_fixture() {
  docker stop "$name" >/dev/null
  docker rm "$name" >/dev/null
}
docker volume create "$vol" >/dev/null
for mode in ephemeral persistent; do
  if [ "$mode" = ephemeral ]; then aof=no; else aof=yes; fi
  start_fixture "$aof"
  docker exec "$name" redis-cli SET registry_fixture value EX 120 >/dev/null
  stop_fixture
  start_fixture "$aof"
  value=$(docker exec "$name" redis-cli --raw GET registry_fixture)
  ttl=$(docker exec "$name" redis-cli TTL registry_fixture)
  if [ "$mode" = ephemeral ]; then
    test -z "$value"
    test "$ttl" -eq -2
  else
    test "$value" = value
    test "$ttl" -gt 0
    test "$ttl" -le 120
  fi
  printf 'redis_replacement mode=%s value_preserved=%s ttl=%s\n' "$mode" "$([ "$value" = value ] && echo true || echo false)" "$ttl"
  stop_fixture
done
