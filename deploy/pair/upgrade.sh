#!/bin/bash
# upgrade.sh ENV_FILE: replace both relays with the image that ENV_FILE names, one at a
# time. The other serves meanwhile, and open streams have an hour to finish. Set the new
# image in ENV_FILE and pull it first. When a new relay does not come up with its tunnels,
# its previous image is started again and nothing else is replaced. An interrupted upgrade
# goes on when it is run again.
set -euo pipefail
ENV_FILE=$(readlink -f "${1:?usage: upgrade.sh ENV_FILE}")
cd "$(dirname "$(readlink -f "$0")")"
WAIT=${TUNNEL_WAIT:-180} # seconds for a relay to get its tunnels
DRAIN=3660               # a little longer than TRUSTED_ROUTER_DRAIN_SECONDS
die() { echo "upgrade: $*" >&2; exit 1; }
log() { echo "$(date -u +%T) $*"; }
compose() { docker compose --env-file "$ENV_FILE" -f docker-compose.yml "$@"; }
setting() { sed -n "s/^$1=//p" "$ENV_FILE" | tail -1 | tr -d "\"'"; }
address() { [ "$1" = a ] && echo 127.0.0.1:7800 || echo 127.0.0.2:7800; }
other() { [ "$1" = a ] && echo b || echo a; }
count() { # RELAY FIELD: a number from its status, or nothing
  compose exec -T "relay-$1" curl -fsS --max-time 3 "http://$(address "$1")/statusz" 2>/dev/null \
    | grep -o "\"$2\":[0-9]*" | cut -d: -f2 || true
}
front() { # [RELAY]: send new requests to both, or to all but RELAY
  # Every step is checked here: `set -e` does nothing where a caller handles the failure.
  local file one; file=$(setting TRUSTED_ROUTER_FRONT)/relays.conf
  for one in a b; do
    echo "server $(address $one) max_fails=0$([ "$one" != "${1:-}" ] || echo ' down');"
  done > "$file.new" && chmod 644 "$file.new" && mv "$file.new" "$file" \
    && compose exec -T front nginx -t -q && compose exec -T front nginx -s reload 2>/dev/null
}
level() { # RELAY OTHER: RELAY has as many tunnels as OTHER, which gains and loses some meanwhile
  local n there
  for _ in $(seq "$WAIT"); do
    n=$(count "$1" tunnels); there=$(count "$2" tunnels)
    [ -z "$n" ] || [ "$n" -lt "${there:-0}" ] || { log "relay-$1 has $n tunnels"; return 0; }
    sleep 1
  done
  return 1
}
up() { compose up -d --no-deps --wait "relay-$1" && level "$1" "$(other "$1")"; }

new=$(docker image inspect -f '{{.Id}}' "$(setting TRUSTED_ROUTER_IMAGE)") || die "pull the new image first"
for relay in a b; do
  peer=$(other $relay)
  old=$(docker inspect -f '{{.Image}}' "$(compose ps -aq relay-$relay)")
  if [ "$old" = "$new" ] && [ -n "$(count $relay tunnels)" ]; then
    log "relay-$relay already runs it"
    continue
  fi
  level "$peer" $relay || die "relay-$peer has fewer tunnels than relay-$relay; nothing was stopped"
  front $relay || die "the front did not take its new configuration; nothing was stopped"
  log "stopping relay-$relay: $(count $relay streams) open streams"
  compose stop -t $DRAIN "relay-$relay"
  if ! up $relay; then
    log "relay-$relay did not come up; starting its previous image"
    compose stop -t 5 "relay-$relay"
    TRUSTED_ROUTER_IMAGE=$old up $relay || die "nor did the previous one; relay-$peer serves alone"
    front || die "the front does not send requests to relay-$relay"
    die "relay-$relay runs its previous image again"
  fi
  front || die "the front does not send requests to relay-$relay"
done
front || die "the front did not take its configuration" # an earlier run may have left one out
log "both relays run $(setting TRUSTED_ROUTER_IMAGE)"
