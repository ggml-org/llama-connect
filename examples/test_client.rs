//! E2E test client that plays the browser's role (offerer) against a running llama-connect host.
//! Flow: tracker announce with one offer -> receive answer -> data channel "tunnel" -> auth -> GET request -> print streamed response.
//! Usage: cargo run --example test_client -- <40-char share code> [path] [tracker_url]

use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;

use llama_server_connect::protocol::{self, TunnelMsg};

#[tokio::main]
async fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let mut args = std::env::args().skip(1);
    let share_code = protocol::ShareCode::parse(&args.next().expect("share code required")).unwrap();
    let path = args.next().unwrap_or_else(|| "/health".to_string());
    let tracker_url = args
        .next()
        .unwrap_or_else(|| "wss://tracker.openwebtorrent.com".to_string());

    let info_hash = protocol::room_to_info_hash(&share_code.room_code);
    let peer_id = protocol::random_code(20);
    let offer_id = protocol::random_code(20);

    // --- build offer with data channel, wait for ICE gathering (non-trickle)
    let api = llama_server_connect::peer::build_api();
    let pc = Arc::new(
        api.new_peer_connection(RTCConfiguration {
            ice_servers: vec![RTCIceServer {
                urls: vec!["stun:stun.l.google.com:19302".to_string()],
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap(),
    );

    let dc = pc.create_data_channel("tunnel", None).await.unwrap();

    // route all data channel events into one place so the main flow reads top-to-bottom
    let (evt_tx, mut evt_rx) = mpsc::unbounded_channel::<Option<TunnelMsg>>();
    let open_tx = evt_tx.clone();
    dc.on_open(Box::new(move || {
        let _ = open_tx.send(None); // None = channel opened
        Box::pin(async {})
    }));
    let msg_tx = evt_tx.clone();
    dc.on_message(Box::new(move |m: DataChannelMessage| {
        if let Ok(msg) = serde_json::from_slice::<TunnelMsg>(&m.data) {
            let _ = msg_tx.send(Some(msg));
        }
        Box::pin(async {})
    }));

    let offer = pc.create_offer(None).await.unwrap();
    let mut gathered = pc.gathering_complete_promise().await;
    pc.set_local_description(offer).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(10), gathered.recv()).await;
    let offer_sdp = pc.local_description().await.unwrap();
    eprintln!(
        "[client] offer ready ({} candidates)",
        offer_sdp.sdp.lines().filter(|l| l.starts_with("a=candidate")).count()
    );

    // --- announce the offer on the tracker, wait for the host's answer
    let (ws, _) = connect_async(&tracker_url).await.unwrap();
    let (mut sink, mut stream) = ws.split();
    let announce = serde_json::json!({
        "action": "announce",
        "info_hash": info_hash,
        "peer_id": peer_id,
        "numwant": 1,
        "offers": [{ "offer_id": offer_id, "offer": { "type": "offer", "sdp": offer_sdp.sdp } }],
    });
    sink.send(Message::text(announce.to_string())).await.unwrap();
    eprintln!("[client] offer announced on {tracker_url}, waiting for answer...");

    let answer_sdp = loop {
        let msg = tokio::time::timeout(Duration::from_secs(30), stream.next())
            .await
            .expect("timed out waiting for answer")
            .expect("tracker closed")
            .unwrap();
        let Message::Text(txt) = msg else { continue };
        let v: serde_json::Value = serde_json::from_str(&txt).unwrap_or_default();
        if v.get("answer").is_some() && v["offer_id"] == serde_json::json!(offer_id) {
            break v["answer"]["sdp"].as_str().unwrap().to_string();
        }
    };
    eprintln!("[client] got answer, connecting...");
    pc.set_remote_description(RTCSessionDescription::answer(answer_sdp).unwrap())
        .await
        .unwrap();

    // --- drive the tunnel: open -> auth -> req -> stream response
    let mut body = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let evt = tokio::time::timeout_at(deadline, evt_rx.recv())
            .await
            .expect("timed out")
            .expect("event channel closed");
        match evt {
            None => {
                eprintln!("[client] data channel open, authenticating");
                dc.send_text(
                    serde_json::to_string(&TunnelMsg::Auth { pass: share_code.pass_code.clone() })
                        .unwrap(),
                )
                .await
                .unwrap();
            }
            Some(TunnelMsg::AuthOk) => {
                eprintln!("[client] authenticated, requesting GET {path}");
                dc.send_text(
                    serde_json::to_string(&TunnelMsg::Req {
                        id: protocol::random_code(16),
                        method: "GET".into(),
                        path: path.clone(),
                        headers: Default::default(),
                        body: None,
                    })
                    .unwrap(),
                )
                .await
                .unwrap();
            }
            Some(TunnelMsg::AuthFail) => {
                eprintln!("[client] AUTH FAILED");
                std::process::exit(1);
            }
            Some(TunnelMsg::ResStart { status, .. }) => {
                eprintln!("[client] response: {status}");
            }
            Some(TunnelMsg::ResChunk { data, .. }) => {
                body.extend_from_slice(&B64.decode(data).unwrap());
            }
            Some(TunnelMsg::ResEnd { .. }) => {
                println!("{}", String::from_utf8_lossy(&body));
                eprintln!("[client] SUCCESS ({} bytes)", body.len());
                std::process::exit(0);
            }
            Some(TunnelMsg::ResErr { message, .. }) => {
                eprintln!("[client] response error: {message}");
                std::process::exit(1);
            }
            _ => {}
        }
    }
}
