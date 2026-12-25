//! Network runtime: listener accept loop, inbound/dial handshakes, dial loop,
//! tailscale discovery loop.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;

use tide_core::error::{Result, TideError};
use tide_core::invite::InvitePayload;
use tide_core::{now_ms, now_secs};
use tide_net::protocol::{Hello, HelloAck, InviteClaim, Wire, PROTOCOL_VERSION};
use tide_net::tls;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use crate::node::{DiscoverySnapshot, Node};
use crate::session::{run_established, EstablishedInfo};

fn hex_pubkey(certs: Option<&[rustls::pki_types::CertificateDer<'static>]>) -> Option<[u8; 32]> {
    let cert = certs?.first()?;
    tls::verify_self_signed_ed25519(cert.as_ref()).ok()
}

pub(crate) fn set_dial_cooldown(node: &Node, addr: &str) {
    let ms = (node.config().dial_interval_ms * 4).max(1000) as i64;
    node.inner
        .dial_cooldown
        .lock()
        .unwrap()
        .insert(addr.to_string(), now_ms() + ms);
}

/// An HTTP caller can disconnect at any await in a direct join. Count
/// overlapping explicit invitations, and never strand an address in the
/// busy set or release a different invitation's reservation.
pub(crate) struct DialGuard {
    node: Node,
    addr: String,
    first: bool,
}

impl DialGuard {
    pub(crate) fn begin(node: &Node, addr: &str) -> Self {
        let mut busy = node.inner.dialing.lock().unwrap();
        let count = busy.entry(addr.to_owned()).or_default();
        *count += 1;
        Self {
            node: node.clone(),
            addr: addr.to_owned(),
            first: *count == 1,
        }
    }
}

impl Drop for DialGuard {
    fn drop(&mut self) {
        let mut busy = self.node.inner.dialing.lock().unwrap();
        if let Some(count) = busy.get_mut(&self.addr) {
            *count -= 1;
            if *count == 0 {
                set_dial_cooldown(&self.node, &self.addr);
                busy.remove(&self.addr);
            }
        }
    }
}

fn in_cooldown(node: &Node, addr: &str) -> bool {
    let mut map = node.inner.dial_cooldown.lock().unwrap();
    match map.get(addr).copied() {
        Some(until) if until > now_ms() => true,
        Some(_) => {
            map.remove(addr);
            false
        }
        None => false,
    }
}

// Discovery is a replaceable snapshot, not a source of permanent manual peers.
fn add_online_peers(set: &mut HashSet<String>, snapshot: &DiscoverySnapshot) {
    for peer in &snapshot.peers {
        if peer.online {
            set.insert(peer.address.clone());
        }
    }
}

fn dial_candidates(node: &Node) -> Vec<String> {
    let mut set: HashSet<String> = HashSet::new();
    for a in &node.config().manual_peers {
        let a = a.trim();
        if !a.is_empty() {
            set.insert(a.to_string());
        }
    }
    {
        let db = node.inner.db.lock().unwrap();
        for p in db.list_peers().unwrap_or_default() {
            if let Some(a) = p.address {
                if !a.is_empty() {
                    set.insert(a);
                }
            }
        }
    }
    for a in node.inner.extra_addresses.lock().unwrap().iter() {
        set.insert(a.clone());
    }
    add_online_peers(&mut set, &node.inner.discovery.lock().unwrap());
    if let Some(me) = node.listen_addr() {
        set.remove(&me.to_string());
    }
    let mut v: Vec<String> = set.into_iter().filter(|a| a.contains(':')).collect();
    v.sort();
    v
}

pub(crate) async fn accept_loop(node: Node, listener: TcpListener) {
    let mut shutdown = node.shutdown_receiver();
    loop {
        if node.is_shutting_down() {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
            res = listener.accept() => match res {
                Ok((stream, addr)) => {
                    let node2 = node.clone();
                    node.spawn_tracked(async move {
                        if let Err(e) = handle_inbound(node2, stream, addr).await {
                            tracing::debug!("inbound {addr}: {e}");
                        }
                    });
                }
                Err(e) => {
                    tracing::warn!("accept: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}

async fn send_reject_and_close(
    mut stream: tokio_rustls::server::TlsStream<TcpStream>,
    reason: &str,
) {
    let _ = timeout(Duration::from_secs(2), async {
        let _ = tide_net::protocol::write_frame(
            &mut stream,
            &Wire::HelloReject {
                reason: reason.to_string(),
            },
        )
        .await;
    })
    .await;
}

async fn handle_inbound(node: Node, tcp: TcpStream, peer_addr: SocketAddr) -> Result<()> {
    let _ = tcp.set_nodelay(true);
    let handshake_timeout = Duration::from_millis(node.config().connect_timeout_ms.max(2000) * 3);
    let mut tls_stream = match timeout(handshake_timeout, node.inner.tls_acceptor.accept(tcp)).await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            tracing::warn!("tls accept from {peer_addr}: {e}");
            return Err(TideError::protocol(format!("tls accept: {e}")));
        }
        Err(_) => return Err(TideError::protocol("tls accept timeout")),
    };

    let cert_pubkey = match hex_pubkey(tls_stream.get_ref().1.peer_certificates()) {
        Some(pk) => pk,
        None => {
            tracing::warn!("inbound {peer_addr}: invalid peer certificate");
            return Err(TideError::protocol("invalid peer certificate"));
        }
    };

    let hello = match timeout(
        handshake_timeout,
        tide_net::protocol::read_frame(&mut tls_stream),
    )
    .await
    {
        Ok(Ok(Some(Wire::Hello(h)))) => h,
        Ok(Ok(_)) => {
            send_reject_and_close(tls_stream, "expected Hello").await;
            return Err(TideError::protocol("expected hello"));
        }
        Ok(Err(e)) => return Err(e),
        Err(_) => return Err(TideError::protocol("hello timeout")),
    };

    if hello.version != PROTOCOL_VERSION {
        send_reject_and_close(tls_stream, "unsupported protocol version").await;
        return Err(TideError::protocol("protocol version mismatch"));
    }
    if !hello.verify_signature() {
        send_reject_and_close(tls_stream, "invalid hello signature").await;
        return Err(TideError::protocol("bad hello signature"));
    }
    if hex::encode(cert_pubkey) != hello.device_id {
        send_reject_and_close(tls_stream, "device id does not match TLS certificate").await;
        return Err(TideError::protocol("device id / certificate mismatch"));
    }

    // Authorize: either an invite claim (first contact) or an existing ACL row.
    let allowed: Vec<(String, bool)> = if let Some(claim) = &hello.invite {
        match node.redeem_invite(claim, &hello.device_id, &hello.device_name) {
            Ok(a) => a,
            Err(e) => {
                tracing::info!(
                    "invite rejected for {}: {e}",
                    &hello.device_id[..hello.device_id.len().min(12)]
                );
                send_reject_and_close(tls_stream, &e.to_string()).await;
                return Err(e);
            }
        }
    } else {
        node.inner
            .db
            .lock()
            .unwrap()
            .folders_for_peer(&hello.device_id)
            .unwrap_or_default()
    };
    let allowed_map: HashMap<String, bool> = allowed.into_iter().collect();
    if allowed_map.is_empty() {
        send_reject_and_close(
            tls_stream,
            "not authorized: no shared folders for this device (join with an invite link first)",
        )
        .await;
        return Err(TideError::PermissionDenied("no shared folders".into()));
    }
    let shared: Vec<String> = hello
        .folders
        .iter()
        .filter(|f| allowed_map.contains_key(*f))
        .cloned()
        .collect();

    let peer_listen = hello
        .listen_addr
        .as_ref()
        .map(|a| a.trim().to_string())
        .filter(|a| a.parse::<SocketAddr>().is_ok());

    // Publishing the address before HelloAck used to race the dial loop:
    // on a first join it could immediately open a second, competing stream.
    if let Some(addr) = &peer_listen {
        set_dial_cooldown(&node, addr);
    }
    {
        let db = node.inner.db.lock().unwrap();
        if !db.still_shares(&hello.device_id, &shared)? {
            return Err(TideError::PermissionDenied(
                "no longer sharing these folders".into(),
            ));
        }
        let peer_addr_str = peer_addr.to_string();
        let addr = peer_listen.as_deref().unwrap_or(&peer_addr_str);
        let _ = db.upsert_peer(&hello.device_id, &hello.device_name, Some(addr));
        if let Some(pl) = &peer_listen {
            let _ = db.update_peer_address(&hello.device_id, pl);
        }
    }

    let ack = HelloAck::new(
        &node.inner.identity,
        &node.device_name(),
        hello.nonce,
        shared.clone(),
    );
    timeout(
        handshake_timeout,
        tide_net::protocol::write_frame(&mut tls_stream, &Wire::HelloAck(ack)),
    )
    .await
    .map_err(|_| TideError::protocol("hello ack timeout"))?
    .map_err(|e| TideError::protocol(format!("send hello ack: {e}")))?;

    let dialer_id = hello.device_id.clone();
    let info = EstablishedInfo {
        peer_id: hello.device_id,
        peer_name: hello.device_name,
        shared_folders: shared,
        dialer_id,
        responder_id: node.device_id(),
        peer_listen_addr: peer_listen.clone(),
    };
    run_established(node, tls_stream, info, None).await;
    Ok(())
}

/// Read the durable queue rather than keeping a second, address-keyed copy.
/// One handshake redeems one invitation. Multiple folders from a peer are
/// picked up on successive passes and removed only after acknowledgement.
fn pending_joins(node: &Node) -> Result<HashMap<String, InvitePayload>> {
    let db = node.inner.db.lock().unwrap();
    let mut query = db.conn().prepare_cached(
        "SELECT key,value FROM meta WHERE key GLOB 'pending_join:*' ORDER BY key",
    )?;
    let queued = query
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut joins = HashMap::new();
    for (key, stored) in queued {
        let folder = key.trim_start_matches("pending_join:");
        match InvitePayload::open_pending(&stored, &node.inner.identity, folder) {
            Ok(p)
                if p.expires_at.is_none_or(|expires| expires >= now_secs())
                    && db.folder_peer_access(folder, &p.inviter_id)?.is_some() =>
            {
                joins.entry(p.address.clone()).or_insert(p);
            }
            _ => {
                db.delete_meta(&key)?;
                db.add_event(
                    Some(folder),
                    "join_failed",
                    "초대가 만료되었거나 대기 정보를 읽을 수 없습니다. 새 초대로 합류하세요.",
                )?;
            }
        }
    }
    Ok(joins)
}

pub(crate) async fn dial_loop(node: Node) {
    let mut shutdown = node.shutdown_receiver();
    let interval = Duration::from_millis(node.config().dial_interval_ms.max(50));
    loop {
        if node.is_shutting_down() {
            break;
        }
        let mut pending = pending_joins(&node).unwrap_or_else(|e| {
            tracing::warn!("could not load pending joins: {e}");
            HashMap::new()
        });
        let mut addresses = dial_candidates(&node);
        addresses.extend(pending.keys().cloned());
        addresses.sort();
        addresses.dedup();
        for addr in addresses {
            let invitation = pending.remove(&addr);
            if (invitation.is_none() && node.is_addr_connected(&addr)) || in_cooldown(&node, &addr)
            {
                continue;
            }
            let dial = DialGuard::begin(&node, &addr);
            if !dial.first {
                continue;
            }
            let node2 = node.clone();
            node.spawn_tracked(async move {
                let res = timeout(
                    Duration::from_millis(node2.config().connect_timeout_ms.max(1000)),
                    dial_and_handshake(&node2, &addr, invitation.as_ref()),
                )
                .await;
                drop(dial);
                if let Some(payload) = &invitation {
                    let id = &payload.folder_id;
                    if matches!(res, Ok(Ok(_)) | Ok(Err(TideError::Invite(_)))) {
                        let db = node2.inner.db.lock().unwrap();
                        if let Err(e) = db.delete_meta(&format!("pending_join:{id}")) {
                            tracing::warn!("cannot remove pending join: {e}");
                        }
                        if matches!(res, Ok(Err(_))) {
                            let _ = db.add_event(
                                Some(id),
                                "join_failed",
                                "상대 기기가 초대를 거절했습니다. 새 초대로 합류하세요.",
                            );
                        } else {
                            let _ = db.add_event(
                                Some(id),
                                "join_resumed",
                                "대기 중인 초대로 합류했습니다",
                            );
                        }
                    }
                }
                match res {
                    Ok(Ok((stream, info))) => {
                        run_established(node2, stream, info, Some(addr)).await
                    }
                    Ok(Err(e)) => tracing::debug!("dial {addr}: {e}"),
                    Err(_) => tracing::debug!("dial {addr}: timeout"),
                }
            });
        }
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

/// Dial a peer: TCP connect, TLS handshake, Hello/HelloAck exchange.
pub(crate) async fn dial_and_handshake(
    node: &Node,
    addr: &str,
    invitation: Option<&InvitePayload>,
) -> Result<(tokio_rustls::client::TlsStream<TcpStream>, EstablishedInfo)> {
    let connect_timeout = Duration::from_millis(node.config().connect_timeout_ms.max(300));
    let tcp = timeout(connect_timeout, TcpStream::connect(addr))
        .await
        .map_err(|_| TideError::protocol(format!("connect to {addr} timed out")))?
        .map_err(|e| TideError::protocol(format!("connect to {addr}: {e}")))?;
    let _ = tcp.set_nodelay(true);

    let connector = tokio_rustls::TlsConnector::from(node.inner.tls_client_config.clone());
    let mut tls_stream = timeout(connect_timeout, connector.connect(tls::server_name(), tcp))
        .await
        .map_err(|_| TideError::protocol("tls handshake timed out"))?
        .map_err(|e| TideError::protocol(format!("tls handshake: {e}")))?;

    let cert_pubkey = hex_pubkey(tls_stream.get_ref().1.peer_certificates())
        .ok_or_else(|| TideError::protocol("invalid peer certificate"))?;

    let identity = hex::encode(cert_pubkey);
    let my_folders: Vec<String> = node
        .inner
        .db
        .lock()
        .unwrap()
        .folders_for_peer(&identity)?
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    if my_folders.is_empty() {
        return Err(TideError::PermissionDenied(
            "no shared folders for this device".into(),
        ));
    }
    let mut hello = Hello::new(
        &node.inner.identity,
        &node.device_name(),
        my_folders.clone(),
    );
    hello.listen_addr = node.listen_addr().map(|a| a.to_string());
    if let Some(p) = invitation {
        // Verify the intended device before putting the claim on the wire.
        if identity != p.inviter_id {
            return Err(TideError::protocol("unexpected inviter identity"));
        }
        p.verify_at(now_secs())?;
        hello.invite = Some(InviteClaim {
            invite_id: p.invite_id.clone(),
            token: p.token.clone(),
        });
    }

    timeout(
        connect_timeout,
        tide_net::protocol::write_frame(&mut tls_stream, &Wire::Hello(hello.clone())),
    )
    .await
    .map_err(|_| TideError::protocol("send hello timed out"))??;

    let resp = timeout(
        Duration::from_millis(node.config().connect_timeout_ms.max(2000) * 2),
        tide_net::protocol::read_frame(&mut tls_stream),
    )
    .await
    .map_err(|_| TideError::protocol("hello response timed out"))??;

    match resp {
        Some(Wire::HelloAck(ack)) => {
            if ack.version != PROTOCOL_VERSION {
                return Err(TideError::protocol("protocol version mismatch"));
            }
            if identity != ack.device_id {
                return Err(TideError::protocol(
                    "device id does not match TLS certificate",
                ));
            }
            if !ack.verify_signature() {
                return Err(TideError::protocol("invalid hello ack signature"));
            }
            if ack.echo_nonce != hello.nonce {
                return Err(TideError::protocol("hello ack nonce mismatch (replay?)"));
            }
            let ours: HashSet<String> = my_folders.iter().cloned().collect();
            let shared: Vec<String> = ack
                .shared_folders
                .into_iter()
                .filter(|f| ours.contains(f))
                .collect();
            if invitation.is_some_and(|p| !shared.contains(&p.folder_id)) {
                return Err(TideError::Invite("invited folder not acknowledged".into()));
            }
            {
                let db = node.inner.db.lock().unwrap();
                if !db.still_shares(&ack.device_id, &shared)? {
                    return Err(TideError::PermissionDenied(
                        "no longer sharing these folders".into(),
                    ));
                }
                let _ = db.upsert_peer(&ack.device_id, &ack.device_name, Some(addr));
                let _ = db.touch_peer(&ack.device_id, now_ms());
            }
            let responder_id = ack.device_id.clone();
            let info = EstablishedInfo {
                peer_id: ack.device_id,
                peer_name: ack.device_name,
                shared_folders: shared,
                dialer_id: node.device_id(),
                responder_id,
                peer_listen_addr: None,
            };
            Ok((tls_stream, info))
        }
        Some(Wire::HelloReject { reason }) => Err(TideError::Invite(reason)),
        Some(other) => Err(TideError::protocol(format!(
            "unexpected hello response: {other:?}"
        ))),
        None => Err(TideError::protocol("peer closed during handshake")),
    }
}

pub(crate) async fn discovery_loop(node: Node) {
    let mut shutdown = node.shutdown_receiver();
    let interval = Duration::from_millis((node.config().dial_interval_ms * 5).max(2000));
    loop {
        if node.is_shutting_down() {
            break;
        }
        let config = node.config().clone();
        if config.tailscale_discovery {
            let res = timeout(
                Duration::from_secs(8),
                tide_net::discovery::tailscale_status_json(),
            )
            .await;
            let mut snap = node.inner.discovery.lock().unwrap();
            match res {
                Ok(Ok(text)) => {
                    let peers =
                        tide_net::discovery::parse_tailscale_status(&text, config.tailscale_port);
                    let self_addr =
                        tide_net::discovery::parse_tailscale_self(&text, config.tailscale_port);
                    let manual = config.manual_peers.clone();
                    *snap = DiscoverySnapshot {
                        tailscale_available: true,
                        tailscale_error: None,
                        self_address: self_addr,
                        peers,
                        manual_peers: manual,
                        updated_ms: now_ms(),
                    };
                }
                Ok(Err(e)) => {
                    let prev_self = snap.self_address.clone();
                    let manual = config.manual_peers.clone();
                    *snap = DiscoverySnapshot {
                        tailscale_available: false,
                        tailscale_error: Some(e.to_string()),
                        self_address: prev_self,
                        peers: Vec::new(),
                        manual_peers: manual,
                        updated_ms: now_ms(),
                    };
                }
                Err(_) => {
                    let prev_self = snap.self_address.clone();
                    let manual = config.manual_peers.clone();
                    *snap = DiscoverySnapshot {
                        tailscale_available: false,
                        tailscale_error: Some("tailscale status timed out".into()),
                        self_address: prev_self,
                        peers: Vec::new(),
                        manual_peers: manual,
                        updated_ms: now_ms(),
                    };
                }
            }
        } else {
            let mut snap = node.inner.discovery.lock().unwrap();
            *snap = DiscoverySnapshot {
                tailscale_available: false,
                tailscale_error: Some("disabled".into()),
                self_address: None,
                peers: Vec::new(),
                manual_peers: config.manual_peers.clone(),
                updated_ms: now_ms(),
            };
        }
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_churn_retains_manual_overlap_only() {
        let manual = HashSet::from(["100.64.0.1:42".to_string()]);
        let candidates = |snapshot: &DiscoverySnapshot| {
            let mut set = manual.clone();
            add_online_peers(&mut set, snapshot);
            set
        };
        let mut snapshot = DiscoverySnapshot {
            peers: tide_net::discovery::parse_tailscale_status(
                r#"{"Peer":{"a":{"Online":true,"TailscaleIPs":["100.64.0.1"]},
                            "b":{"Online":true,"TailscaleIPs":["100.64.0.2"]}}}"#,
                42,
            ),
            ..Default::default()
        };
        assert!(candidates(&snapshot).contains("100.64.0.2:42"));
        for peer in &mut snapshot.peers {
            peer.online = false;
        }
        assert_eq!(candidates(&snapshot), manual);
        snapshot.peers.clear();
        assert_eq!(candidates(&snapshot), manual);
    }
}
