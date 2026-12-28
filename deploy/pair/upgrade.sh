#!/bin/bash
# upgrade.sh ENV_FILE: replace both relays with the image that ENV_FILE names, one at a
# time. The other serves meanwhile, and open streams have an hour to finish. Set the new
# image in ENV_FILE and pull it first. When a new relay does not come up with its tunnels,
# its previous image is started again and nothing else is replaced.
set -euo pipefail
ENV_FILE=$(readlink -f "${1:?usage: upgrade.sh ENV_FILE}")
cd "$(dirname "$(readlink -f "$0")")"
WAIT=${TUNNEL_WAIT:-180} # seconds for a new relay to get its tunnels
die() { echo "upgrade: $*" >&2; exit 1; }
log() { echo "$(date -u +%T) $*"; }
compose() { docker compose --env-file "$ENV_FILE" -f docker-compose.yml "$@"; }
setting() { sed -n "s/^$1=//p" "$ENV_FILE" | tail -1; }
port() { [ "$1" = a ] && echo 7800 || echo 7801; }
other() { [ "$1" = a ] && echo b || echo a; }
count() { # RELAY FIELD: a number from its status, or nothing
  compose exec -T "relay-$1" curl -fsS --max-time 3 "http://127.0.0.1:$(port "$1")/statusz" 2>/dev/null \
    | grep -o "\"$2\":[0-9]*" | cut -d: -f2 || true
}
image() { docker inspect -f '{{.Image}}' "$(compose ps -aq "relay-$1")"; }
front() { # [RELAY]: send new requests to both, or to all but RELAY
  local file one; file=$(setting TRUSTED_ROUTER_FRONT)/relays.conf
  for one in a b; do
    echo "server 127.0.0.1:$(port $one) max_fails=1 fail_timeout=1s$([ "$one" != "${1:-}" ] || echo ' down');"
  done > "$file.new"
  chmod 644 "$file.new"; mv "$file.new" "$file"
  compose exec -T front nginx -t -q && compose exec -T front nginx -s reload 2>/dev/null
}
up() { # RELAY TUNNELS: started, and with as many tunnels
  local n
  compose up -d --no-deps --wait "relay-$1" || return 1
  for _ in $(seq "$WAIT"); do
    n=$(count "$1" tunnels)
    [ -z "$n" ] || [ "$n" -lt "$2" ] || { log "relay-$1 has $n tunnels"; return 0; }
    sleep 1
  done
  return 1
}

new=$(docker image inspect -f '{{.Id}}' "$(setting TRUSTED_ROUTER_IMAGE)") || die "pull the new image first"
for relay in a b; do
  peer=$(other $relay)
  old=$(image $relay)
  [ "$old" != "$new" ] || { log "relay-$relay already runs it"; continue; }
  have=$(count $relay tunnels); there=$(count "$peer" tunnels)
  [ -n "$there" ] || die "relay-$peer does not answer; nothing was stopped"
  [ "$there" -ge "${have:-0}" ] || die "relay-$peer has $there tunnels and relay-$relay $have; nothing was stopped"
  front $relay || die "the front did not take its new configuration; nothing was stopped"
  log "stopping relay-$relay: $(count $relay streams) open streams"
  compose stop "relay-$relay"
  if ! up $relay "$there"; then
    log "relay-$relay did not come up; starting its previous image"
    compose stop -t 5 "relay-$relay"
    TRUSTED_ROUTER_IMAGE=$old up $relay "$there" || die "nor did the previous one; relay-$peer serves alone"
    front
    die "relay-$relay runs its previous image again"
  fi
  front
done
log "both relays run $(setting TRUSTED_ROUTER_IMAGE)"
