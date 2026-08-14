//! Serves the "tunnel" data channel: pass-code auth, then HTTP forwarding to the local llama-server with streamed responses and client-initiated cancel.
//! Wire protocol: see `protocol.rs` and the webui's `webrtc-tunnel.ts`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use futures_util::StreamExt;
use tokio::sync::Mutex;
use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::data_channel::RTCDataChannel;

use crate::protocol::{TunnelMsg, CHUNK_BYTES};

// hop-by-hop headers, not forwarded
const SKIP_REQ_HEADERS: &[&str] = &["host", "content-length", "connection", "accept-encoding"];
const SKIP_RES_HEADERS: &[&str] = &["transfer-encoding", "connection", "keep-alive"];

// response chunks pause while the send buffer sits above this mark
const BUFFER_HIGH_BYTES: usize = 1 << 20;
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(10);

struct TunnelState {
    authenticated: AtomicBool,
    in_flight: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    http: reqwest::Client,
    upstream: String,
    pass_code: String,
}

/// Yield until the send buffer drains below the high water mark.
async fn wait_for_drain(dc: &Arc<RTCDataChannel>) {
    while dc.buffered_amount().await > BUFFER_HIGH_BYTES {
        tokio::time::sleep(DRAIN_POLL_INTERVAL).await;
    }
}

async fn send_msg(dc: &Arc<RTCDataChannel>, msg: &TunnelMsg) {
    if let Err(e) = dc.send_text(serde_json::to_string(msg).unwrap()).await {
        log::debug!("tunnel: send failed: {e}");
    }
}

/// Attach the tunnel protocol handlers to a newly-opened data channel.
pub fn attach(dc: Arc<RTCDataChannel>, upstream: String, pass_code: String) {
    let state = Arc::new(TunnelState {
        authenticated: AtomicBool::new(false),
        in_flight: Default::default(),
        http: reqwest::Client::new(),
        upstream,
        pass_code,
    });

    let msg_state = Arc::clone(&state);
    let msg_dc = Arc::clone(&dc);
    dc.on_message(Box::new(move |msg: DataChannelMessage| {
        let state = Arc::clone(&msg_state);
        let dc = Arc::clone(&msg_dc);
        Box::pin(async move { handle_message(dc, state, &msg.data).await })
    }));

    let close_state = Arc::clone(&state);
    dc.on_close(Box::new(move || {
        log::info!("tunnel: data channel closed");
        let state = Arc::clone(&close_state);
        Box::pin(async move {
            for (_, task) in state.in_flight.lock().await.drain() {
                task.abort();
            }
        })
    }));
}

async fn handle_message(dc: Arc<RTCDataChannel>, state: Arc<TunnelState>, data: &[u8]) {
    let msg: TunnelMsg = match serde_json::from_slice(data) {
        Ok(m) => m,
        Err(e) => {
            log::debug!("tunnel: malformed message: {e}");
            return;
        }
    };

    if !state.authenticated.load(Ordering::Acquire) {
        if let TunnelMsg::Auth { pass } = msg {
            if pass == state.pass_code {
                state.authenticated.store(true, Ordering::Release);
                log::info!("tunnel: client authenticated");
                send_msg(&dc, &TunnelMsg::AuthOk).await;
            } else {
                log::warn!("tunnel: client sent invalid pass code");
                send_msg(&dc, &TunnelMsg::AuthFail).await;
                let _ = dc.close().await;
            }
        }
        return;
    }

    match msg {
        TunnelMsg::Req { id, method, path, headers, body } => {
            let task = tokio::spawn(forward_request(
                Arc::clone(&dc),
                Arc::clone(&state),
                id.clone(),
                method,
                path,
                headers,
                body,
            ));
            state.in_flight.lock().await.insert(id, task);
        }
        TunnelMsg::Cancel { id } => {
            if let Some(task) = state.in_flight.lock().await.remove(&id) {
                log::info!("tunnel: request {id} cancelled by client");
                task.abort();
            }
        }
        _ => {}
    }
}

async fn forward_request(
    dc: Arc<RTCDataChannel>,
    state: Arc<TunnelState>,
    id: String,
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Option<String>,
) {
    let started = std::time::Instant::now();
    let result = do_forward(&dc, &state, &id, &method, &path, headers, body).await;
    match result {
        Ok(status) => log::info!(
            "{method} {path} -> {status} ({} ms)",
            started.elapsed().as_millis()
        ),
        Err(e) => {
            log::warn!("{method} {path} -> error: {e}");
            send_msg(&dc, &TunnelMsg::ResErr { id: id.clone(), message: e }).await;
        }
    }
    state.in_flight.lock().await.remove(&id);
}

async fn do_forward(
    dc: &Arc<RTCDataChannel>,
    state: &TunnelState,
    id: &str,
    method: &str,
    path: &str,
    headers: HashMap<String, String>,
    body: Option<String>,
) -> Result<u16, String> {
    if !path.starts_with('/') {
        return Err("request path must be absolute".to_string());
    }

    let method = reqwest::Method::from_bytes(method.as_bytes()).map_err(|e| e.to_string())?;
    let url = format!("{}{}", state.upstream, path);

    let mut req = state.http.request(method, &url);
    for (k, v) in &headers {
        if SKIP_REQ_HEADERS.contains(&k.to_ascii_lowercase().as_str()) {
            continue;
        }
        req = req.header(k, v);
    }
    if let Some(b64) = body {
        let bytes = B64.decode(b64).map_err(|e| format!("bad request body: {e}"))?;
        req = req.body(bytes);
    }

    let res = req.send().await.map_err(|e| e.to_string())?;
    let status = res.status().as_u16();

    let mut res_headers = HashMap::new();
    for (k, v) in res.headers() {
        if SKIP_RES_HEADERS.contains(&k.as_str()) {
            continue;
        }
        if let Ok(v) = v.to_str() {
            res_headers.insert(k.to_string(), v.to_string());
        }
    }

    send_msg(
        dc,
        &TunnelMsg::ResStart { id: id.to_string(), status, headers: res_headers },
    )
    .await;

    let mut stream = res.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| e.to_string())?;
        for slice in chunk.chunks(CHUNK_BYTES) {
            wait_for_drain(dc).await;
            send_msg(
                dc,
                &TunnelMsg::ResChunk { id: id.to_string(), data: B64.encode(slice) },
            )
            .await;
        }
    }

    send_msg(dc, &TunnelMsg::ResEnd { id: id.to_string() }).await;
    Ok(status)
}
