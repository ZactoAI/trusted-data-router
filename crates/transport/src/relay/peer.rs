//! A second relay beside this one, behind the same address. Either gets a caller's
//! request; the one without that route's tunnel hands it over, once and before reading
//! its body. The peer checks the grant, the policies and the revocations itself.
use super::*;

/// On a request the peer handed over: it is answered here, whatever the answer is.
const HANDED: &str = "x-trusted-handed-over";

/// A handed-over exchange. A stopping relay lets it finish like its own streams.
struct Passing(Arc<Relay>);
impl Passing {
    fn new(relay: &Arc<Relay>) -> Arc<Self> {
        relay.passing.fetch_add(1, Ordering::AcqRel);
        Arc::new(Self(relay.clone()))
    }
}
impl Drop for Passing {
    fn drop(&mut self) {
        self.0.passing.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Relay {
    /// The other relay's plaintext listener: a loopback address that is not this one's.
    pub fn set_peer(&self, address: SocketAddr) -> crate::Result<()> {
        self.peer
            .set(loopback(address)?)
            .map_err(|_| crate::Error::InvalidContract)
    }
    /// Whether a caller's request can be served from this relay's own tunnels.
    fn serves(&self, grant: &Grant, path: &str) -> bool {
        if self.draining.load(Ordering::Acquire) {
            return false;
        }
        // An attached client goes on where it enrolled.
        if let Some(lease) = path
            .strip_prefix("/v1/tunnel/")
            .and_then(|p| p.split_once("/chisel/"))
        {
            return self
                .chisel_access
                .lock()
                .is_ok_and(|c| c.contains_key(lease.1));
        }
        self.directory.lock().is_ok_and(|mut d| {
            d.check_control().is_ok()
                && d.sessions
                    .get(&grant.route_id())
                    .is_some_and(|s| s.connected())
        })
    }
}

/// Hands a caller's authenticated request to the peer when this relay has no tunnel for
/// it. Tunnels of nodes, renewals and revocations are each relay's own.
pub(super) async fn hand_over(
    State(relay): State<Arc<Relay>>,
    mut req: Request,
    next: axum::middleware::Next,
) -> Response {
    let path = req.uri().path().to_owned();
    let callers = ["/v1/http/", "/v1/tunnel/", "/v1/ready/"];
    if !callers.iter().any(|p| path.starts_with(p)) {
        return next.run(req).await;
    }
    let handed = req.headers_mut().remove(HANDED).is_some();
    let Some(peer) = relay.peer.get().filter(|_| !handed) else {
        return next.run(req).await;
    };
    let grant = relay
        .authenticate(&req, Purpose::Access)
        .or_else(|_| relay.authenticate(&req, Purpose::Probe));
    match grant {
        Ok(grant) if !relay.serves(&grant, &path) => pass(&relay, *peer, req, grant.exp)
            .await
            .unwrap_or_else(axum::response::IntoResponse::into_response),
        // One that is refused is refused here.
        _ => next.run(req).await,
    }
}

async fn pass(relay: &Arc<Relay>, peer: SocketAddr, mut req: Request, exp: u64) -> HttpResult {
    let passing = Passing::new(relay);
    let websocket = has_token(req.headers(), "upgrade", "websocket");
    let client = websocket.then(|| hyper::upgrade::on(&mut req));
    strip_hop(req.headers_mut(), websocket);
    req.headers_mut().insert(HANDED, "1".parse().unwrap());
    let stream = connect(peer).await?;
    exchange(stream, req, client, CancellationToken::new(), exp, passing).await
}

/// Withdraws a route at the peer too. A caller that gets an error tries again.
pub(super) async fn revoke(relay: &Relay, mut req: Request) -> std::result::Result<(), StatusCode> {
    let Some(peer) = relay.peer.get() else {
        return Ok(());
    };
    if req.headers_mut().remove(HANDED).is_some() {
        return Ok(());
    }
    req.headers_mut().insert(HANDED, "1".parse().unwrap());
    let stream = connect(*peer).await?;
    let response = exchange(
        stream,
        req,
        None,
        CancellationToken::new(),
        grants::now() + 10,
        Arc::new(()),
    )
    .await?;
    match response.status() {
        StatusCode::NO_CONTENT => Ok(()),
        _ => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

async fn connect(peer: SocketAddr) -> std::result::Result<Stream, StatusCode> {
    let stream =
        tokio::time::timeout(Duration::from_secs(2), tokio::net::TcpStream::connect(peer)).await;
    match stream {
        Ok(Ok(stream)) => Ok(Box::new(stream)),
        _ => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}
