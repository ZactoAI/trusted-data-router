//! Two relays behind one address: either takes a caller's request, and one is
//! replaced while the other serves.
use axum::{
    body::Body,
    extract::ws::WebSocketUpgrade,
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{get, post},
    Json, Router,
};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{net::SocketAddr, path::Path, process::Command, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};
use tokio_util::sync::CancellationToken;
use trusted_contracts::{ExecutionIdentity, PolicyRef, ServiceId};
use trusted_router_transport::{
    chisel::Broker,
    edge,
    grants::{self, Grant, Purpose, Verifier, AUDIENCE},
    relay::Relay,
    sync::ControlClient,
};

async fn application() -> SocketAddr {
    async fn echo(headers: HeaderMap, body: String) -> String {
        for private in ["x-trusted-access", "x-trusted-handed-over"] {
            assert!(!headers.contains_key(private), "{private}");
        }
        format!("{} {body}", headers["authorization"].to_str().unwrap())
    }
    async fn events() -> Body {
        Body::from_stream(futures::stream::unfold(0, |i| async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Some((Ok::<_, std::io::Error>(format!("data: {i}\n\n")), i + 1))
        }))
    }
    async fn ws(upgrade: WebSocketUpgrade) -> Response {
        upgrade.on_upgrade(|mut socket| async move {
            while let Some(Ok(message)) = socket.recv().await {
                if socket.send(message).await.is_err() {
                    break;
                }
            }
        })
    }
    let app = Router::new()
        .route("/echo", post(echo))
        .route("/events", get(events))
        .route("/ws", get(ws));
    serve(app).await
}
async fn serve(app: Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    address
}

/// One relay of a pair, and the node's tunnel to it.
struct Side {
    address: SocketAddr,
    stop: CancellationToken,
    task: JoinHandle<std::io::Result<()>>,
    tunnel: CancellationToken,
}
struct Pair {
    _dir: tempfile::TempDir,
    key: Vec<u8>,
    grant: Grant,
    route: String,
    a: Side,
    b: Side,
    http: reqwest::Client,
}
impl Pair {
    /// Two relays that are each other's peer; the node has a tunnel to those in `tunnels`.
    async fn start(chisel: bool, tunnels: [bool; 2]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name);
        let openssl = |args: &[&str], out: &Path| {
            let mut command = Command::new("openssl");
            assert!(command.args(args).arg(out).status().unwrap().success());
        };
        openssl(&["genpkey", "-algorithm", "ED25519", "-out"], &path("key"));
        let private = path("key");
        let args = ["pkey", "-in", private.to_str().unwrap(), "-pubout", "-out"];
        openssl(&args, &path("pub"));
        let (key, public) = (
            std::fs::read(private).unwrap(),
            std::fs::read(path("pub")).unwrap(),
        );
        let (app, now) = (application().await, grants::now());
        let id = |service: &str| ServiceId {
            namespace: "test".into(),
            workload: "web".into(),
            service: service.into(),
        };
        let grant = Grant {
            iss: "pair".into(),
            aud: AUDIENCE.into(),
            sub: "node".into(),
            nbf: now,
            exp: now + 100,
            purpose: Purpose::Register,
            http_request: None,
            access: None,
            execution: ExecutionIdentity {
                namespace: "test".into(),
                workload: "web".into(),
                allocation_id: "a".into(),
                lease_id: "l".into(),
                generation: 1,
                node_id: "node".into(),
            },
            service: id("http"),
            policy: PolicyRef {
                issuer: "pair".into(),
                policy_id: "policy".into(),
                version: 1,
                sha256: "ab".repeat(32),
            },
        };
        let route = grant.route_id();
        let listeners = [
            TcpListener::bind("127.0.0.1:0").await.unwrap(),
            TcpListener::bind("127.0.0.2:0").await.unwrap(),
        ];
        let addresses = [0, 1].map(|i: usize| listeners[i].local_addr().unwrap());
        let mut sides = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let verifier = Verifier::new(&public, "pair".into()).unwrap();
            let relay = Relay::new(verifier, &path(&format!("{i}.db"))).unwrap();
            relay.set_peer(addresses[1 - i]).unwrap();
            relay.set_drain(Duration::from_secs(20)).unwrap();
            if chisel {
                let broker = Broker::start(&helper()).await.unwrap();
                relay.enable_chisel(broker).unwrap();
            }
            let (stop, tunnel) = (CancellationToken::new(), CancellationToken::new());
            let stopping = stop.clone();
            let task =
                tokio::spawn(async move { relay.serve_until(listener, &[], stopping).await });
            if tunnels[i] {
                let url = format!("ws://{}/v1/connect/{route}", addresses[i]);
                let token = grants::sign(&key, &grant).unwrap();
                let closing = tunnel.clone();
                tokio::spawn(async move {
                    if chisel {
                        edge::connect_chisel(&helper(), &url, &token, app, closing).await
                    } else {
                        edge::connect(&url, &token, app, closing).await
                    }
                });
            }
            sides.push(Side {
                address: addresses[i],
                stop,
                task,
                tunnel,
            });
        }
        let b = sides.pop().unwrap();
        let a = sides.pop().unwrap();
        let pair = Self {
            _dir: dir,
            key,
            grant,
            route,
            a,
            b,
            http: reqwest::Client::new(),
        };
        for (side, tunnel) in [(&pair.a, tunnels[0]), (&pair.b, tunnels[1])] {
            for _ in 0..500 {
                if pair.status(side).await["tunnels"] == u8::from(tunnel) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(pair.status(side).await["tunnels"], u8::from(tunnel));
        }
        pair
    }
    fn token(&self, purpose: Purpose) -> String {
        let grant = Grant {
            purpose,
            sub: "user".into(),
            ..self.grant.clone()
        };
        grants::sign(&self.key, &grant).unwrap()
    }
    async fn status(&self, side: &Side) -> Value {
        let url = format!("http://{}/statusz", side.address);
        self.http
            .get(url)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }
    async fn echo(&self, side: &Side) -> (StatusCode, String) {
        let url = format!("http://{}/v1/http/{}/echo", side.address, self.route);
        let response = self
            .http
            .post(url)
            .header("x-trusted-access", self.token(Purpose::Access))
            .header("authorization", "Bearer app")
            .body(reqwest::Body::wrap_stream(futures::stream::iter(
                ["once ", "only"].map(Ok::<_, std::io::Error>),
            )))
            .send()
            .await
            .unwrap();
        (response.status(), response.text().await.unwrap())
    }
    async fn ready(&self, side: &Side) -> StatusCode {
        let url = format!("http://{}/v1/ready/{}", side.address, self.route);
        let token = self.token(Purpose::Access);
        let response = self.http.get(url).bearer_auth(token).send().await;
        response.unwrap().status()
    }
    async fn events(
        &self,
        side: &Side,
    ) -> impl futures::Stream<Item = reqwest::Result<bytes::Bytes>> + Unpin {
        let url = format!("http://{}/v1/http/{}/events", side.address, self.route);
        let request = self.http.get(url);
        let token = self.token(Purpose::Access);
        let response = request.header("x-trusted-access", token).send().await;
        let mut stream = Box::pin(response.unwrap().bytes_stream());
        assert!(stream.next().await.unwrap().is_ok());
        stream
    }
}
fn helper() -> std::path::PathBuf {
    std::env::var_os("TRUSTED_ROUTER_TUNNEL_BINARY")
        .expect("build pinned helper")
        .into()
}
const ANSWER: &str = "Bearer app once only";

#[tokio::test]
async fn either_relay_takes_a_request() {
    either(false).await;
}
#[tokio::test]
#[ignore = "requires pinned Chisel helper"]
async fn upstream_chisel_either_relay() {
    either(true).await;
}
async fn either(chisel: bool) {
    let pair = Pair::start(chisel, [false, true]).await;
    for side in [&pair.a, &pair.b] {
        assert_eq!(pair.echo(side).await, (StatusCode::OK, ANSWER.into()));
        assert_eq!(pair.ready(side).await, StatusCode::NO_CONTENT);
        let mut events = pair.events(side).await;
        assert!(events.next().await.unwrap().is_ok());
        let url = format!("ws://{}/v1/http/{}/ws", side.address, pair.route);
        let mut request = url.into_client_request().unwrap();
        let token = pair.token(Purpose::Access).parse().unwrap();
        request.headers_mut().insert("x-trusted-access", token);
        let (mut ws, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        ws.send(Message::Text("over".into())).await.unwrap();
        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("over".into())
        );
        // A client's own tunnel: with Chisel it enrolls, then attaches.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = listener.local_addr().unwrap();
        let (url, token) = (
            format!("ws://{}/v1/tunnel/{}", side.address, pair.route),
            pair.token(Purpose::Access),
        );
        let stop = CancellationToken::new();
        let closing = stop.clone();
        let client = tokio::spawn(async move {
            if chisel {
                edge::forward_chisel(&helper(), listener, url, token, closing).await
            } else {
                edge::forward(listener, url, token, closing).await
            }
        });
        let mut answer = String::new();
        for _ in 0..100 {
            let mut tcp = TcpStream::connect(local).await.unwrap();
            let request = "POST /echo HTTP/1.1\r\nhost: x\r\nauthorization: raw\r\ncontent-length: 3\r\nconnection: close\r\n\r\ntcp";
            tcp.write_all(request.as_bytes()).await.unwrap();
            answer.clear();
            let _ = tcp.read_to_string(&mut answer).await;
            if answer.ends_with("raw tcp") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(answer.ends_with("raw tcp"), "{answer:?}");
        stop.cancel();
        let _ = client.await;
    }
}

#[tokio::test]
async fn a_relay_is_replaced_while_the_other_serves() {
    let mut pair = Pair::start(false, [true, true]).await;
    let mut events = pair.events(&pair.a).await;
    pair.a.stop.cancel();
    while pair.status(&pair.a).await["draining"] != true {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // New requests are served, wherever they arrive; the open stream goes on.
    for _ in 0..20 {
        assert_eq!(pair.echo(&pair.a).await, (StatusCode::OK, ANSWER.into()));
        assert_eq!(pair.echo(&pair.b).await, (StatusCode::OK, ANSWER.into()));
        assert!(events.next().await.unwrap().is_ok());
    }
    // One handed over while it stops is waited for as well.
    let mut handed = pair.events(&pair.a).await;
    drop(events);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!pair.a.task.is_finished());
    assert!(handed.next().await.unwrap().is_ok());
    drop(handed);
    let ended = tokio::time::timeout(Duration::from_secs(5), &mut pair.a.task).await;
    ended
        .expect("an idle relay stops at once")
        .unwrap()
        .unwrap();
    assert_eq!(pair.echo(&pair.b).await, (StatusCode::OK, ANSWER.into()));
}

#[tokio::test]
async fn a_request_is_handed_over_once_and_only_when_it_may_be() {
    let pair = Pair::start(false, [false, false]).await;
    assert_eq!(pair.echo(&pair.a).await.0, StatusCode::SERVICE_UNAVAILABLE);
    let url = format!("http://{}/v1/http/{}/echo", pair.a.address, pair.route);
    let refused = pair.http.post(url).header("x-trusted-access", "forged");
    assert_eq!(
        refused.send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    // Without its peer a relay answers as one alone does.
    pair.b.task.abort();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(pair.echo(&pair.a).await.0, StatusCode::SERVICE_UNAVAILABLE);
}

/// Ports one relay gives up must not come back as the other's.
#[tokio::test]
async fn the_two_need_an_address_each() {
    let pair = Pair::start(false, [false, false]).await;
    let public = std::fs::read(pair._dir.path().join("pub")).unwrap();
    let verifier = Verifier::new(&public, "pair".into()).unwrap();
    let relay = Relay::new(verifier, &pair._dir.path().join("third.db")).unwrap();
    relay.set_peer(pair.a.address).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    assert!(relay.serve(listener).await.is_err());
}

#[tokio::test]
async fn a_route_is_withdrawn_at_both() {
    let pair = Pair::start(false, [true, true]).await;
    let revoke = || {
        let url = format!("http://{}/v1/revoke/{}", pair.a.address, pair.route);
        let token = pair.token(Purpose::Revoke);
        let request = pair.http.delete(url).bearer_auth(token);
        async { request.send().await.unwrap().status() }
    };
    assert_eq!(revoke().await, StatusCode::NO_CONTENT);
    for side in [&pair.a, &pair.b] {
        assert_eq!(pair.status(side).await["tunnels"], 0);
        assert_ne!(pair.echo(side).await.0, StatusCode::OK);
        side.tunnel.cancel();
    }
    // It is not done while one of them did not hear of it.
    pair.b.task.abort();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(revoke().await, StatusCode::SERVICE_UNAVAILABLE);
}

/// A Fleet that ignores the relay's name keeps one record for both, so a revocation that
/// one applied would count for the other.
#[tokio::test]
async fn a_named_relay_serves_only_under_a_fleet_that_knows_it() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let pair = Pair::start(false, [false, false]).await;
    let token = dir.path().join("token");
    std::fs::write(&token, "router-only").unwrap();
    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
    for (knows, member) in [(true, Some("a")), (false, Some("a")), (true, None)] {
        let fleet = Router::new().route(
            "/routers/pair/sync",
            post(move |headers: HeaderMap| async move {
                let name = headers.get("x-fleet-router-member");
                let mut answer = json!({"router_id":"pair","issuer":"pair","epoch":"ab".repeat(16),
                    "from_revision":0,"revision":0,"revoked_routes":[],"lease_seconds":30});
                if let Some(name) = name.filter(|_| knows) {
                    answer["member"] = name.to_str().unwrap().into();
                }
                Json(answer)
            }),
        );
        let url = format!("http://{}/", serve(fleet).await);
        let public = std::fs::read(pair._dir.path().join("pub")).unwrap();
        let verifier = Verifier::new(&public, "pair".into()).unwrap();
        let database = dir.path().join(format!("{knows}-{}.db", member.is_some()));
        let relay: Arc<Relay> = Relay::new(verifier, &database).unwrap();
        let mut client = ControlClient::new(&url, "pair".into(), token.clone()).unwrap();
        if let Some(member) = member {
            client = client.with_member(member.into()).unwrap();
        }
        relay.bind_control(&client).unwrap();
        let known = client.poll_once(&relay).await.is_ok();
        assert_eq!(known, knows || member.is_none(), "{knows} {member:?}");
    }
    let client = ControlClient::new("http://127.0.0.1:1/", "pair".into(), token).unwrap();
    assert!(client.with_member("../b".into()).is_err());
}
