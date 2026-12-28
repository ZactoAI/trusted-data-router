# Independent relay deployment

Run this Compose project on a dedicated public relay host, independently of Fleet,
ClawUp, Film and OpenShell. Only this host needs inbound TCP/443. Runtime nodes
connect outward using WSS; Fleet synchronization uses a separate outbound HTTPS
connection. One active relay owns each router ID and SQLite database.

The image workflow builds on pull requests and publishes
`ghcr.io/ZactoAI/trusted-data-router:sha-<full-commit>` on main/manual runs, plus
version tags on `v*` tags. Select a published digest for deployment. The image
includes all CLI modes and the pinned Chisel process adapter; this Compose runs
only `relay` and enables the helper through `TRUSTED_ROUTER_TUNNEL_BINARY`.
Existing nodes can still use the legacy endpoints. Migration is not yet cleared:
see [the handover blocker](https://github.com/ZactoAI/trusted-data-router/issues/11).

1. Copy `.env.example` to a private file outside the repository. Set the image,
   Fleet HTTPS origin, enrolled router ID, grant issuer and absolute directories.
2. Create the config/state/TLS directories, owned by the configured UID/GID
   (default `10001:10001`), mode `0700`. Place `grant-public.pem` (mode `0644`, never group/world-writable) and a `0600`
   `router-sync.token` in the config directory. The token must have only
   `router_sync`; enroll it as described in the
   [control protocol](../crates/transport/CONTROL.md#fleet-control-synchronization).
   For a private Fleet CA, add `fleet-ca.pem` and set the documented CA path.
3. Put the public relay certificate chain in `fullchain.pem` and its private key
   in `key.pem` under the TLS directory. Both must be readable by the configured
   UID; the key must be `0600`. Grant-signing private keys stay in the application
   gateway. Do not place them on the relay.
4. Validate and start from this repository:

```sh
docker compose --env-file /private/router.env -f deploy/docker-compose.yml config --quiet
docker compose --env-file /private/router.env -f deploy/docker-compose.yml up -d --wait
curl --fail https://router.example/healthz
```

`/healthz` reports process liveness only. Confirm a fresh Fleet control lease and
applied policy revisions with Fleet's router status, then test an authorized
service route before migrating traffic. Managed routes reject access until sync
succeeds, and fail closed when the control lease expires. Application API keys and
ownership checks remain in ClawUp/Film. No proving runs on this host.

TLS proxy buffering is disabled for HTTP/SSE; WebSocket upgrades and tunnel
traffic share the same TLS endpoint. Configure exact browser origins when needed.
The plaintext relay port is neither published nor bound to a non-loopback address.
The two containers run without capabilities or a Docker socket, with read-only
root filesystems. Only the relay can write its state directory.

For upgrades, update the pinned image and pull it, then stop the relay and the
proxy, in that order, before running `up -d --wait` for the **whole project**, so Compose recreates the proxy when
the relay network namespace changes:

```sh
docker compose --env-file /private/router.env -f deploy/docker-compose.yml pull
docker compose --env-file /private/router.env -f deploy/docker-compose.yml stop router
docker compose --env-file /private/router.env -f deploy/docker-compose.yml stop tls
docker compose --env-file /private/router.env -f deploy/docker-compose.yml up -d --wait
```

`stop router` drains it: new requests get 503 without reaching a node, so they are safe
to retry, and requests in progress have 30 seconds to finish. It returns as soon as they
have. Streams still open then disconnect and clients reconnect; requests are never
replayed. `up` alone stops the proxy first, which leaves requests 10 seconds and always
takes them, because node connections stay open.
Stop `tls` as well even when only restarting the relay: a proxy left running keeps the
stopped relay's network, and `up` reports success while nothing answers.
Renew TLS files atomically and run `docker compose ... exec tls nginx -s reload`.
Back up SQLite using its backup API, or stop the project before copying the entire
state directory. Preserve router identity, cursor, revocations and Fleet's database
together; never reset relay state to revive older grants. See the control protocol
for rollback/epoch reconciliation. This deployment does not provide relay HA.

## Two relays

[`pair/`](pair/) runs two relays behind one front proxy, so that one is replaced while
the other serves. Callers keep one address. A node keeps a tunnel to each relay, at
`/relay/a/` and `/relay/b/` of that address. It needs a Fleet that keeps a record for
each relay of a router; under another one the relays refuse to serve.

Set it up like the single relay, with two private state directories
(`TRUSTED_ROUTER_STATE_A`, `TRUSTED_ROUTER_STATE_B`) and a directory that holds a copy of
`pair/relays.conf` (`TRUSTED_ROUTER_FRONT`, readable by the configured UID). To upgrade,
name the new image in the environment file, pull it, and run:

```sh
deploy/pair/upgrade.sh /private/router.env
```

For each relay in turn it checks that the other has every tunnel, sends new requests
there, and stops this one. Open streams have an hour to finish. The new relay takes
requests once it has as many tunnels as the other; otherwise its previous image is
started again and the upgrade ends. An interrupted upgrade goes on when run again.

- A relay without a route's tunnel hands the request to the other, so either may get it.
- When a relay crashes, its open streams end and new requests go to the other.
- The front is a single process on one host: when it crashes or is replaced, every stream
  ends, and callers and nodes connect again once it is back.
- Any other way to stop the project, a restart of the host included, ends open streams
  within seconds.
- `curl http://127.0.0.1:7800/statusz` in a relay's container (127.0.0.2 for `b`) counts
  its tunnels and open streams.
