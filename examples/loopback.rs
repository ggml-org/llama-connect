//! Minimal in-process loopback: two PeerConnections exchange SDP directly (no tracker), open a data channel, send one message.
//! Isolates ICE/DTLS/SCTP from all signaling code.

use std::sync::Arc;
use std::time::Duration;


use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;

async fn build_pc() -> Arc<RTCPeerConnection> {
    let api = llama_server_connect::peer::build_api();
    Arc::new(
        api.new_peer_connection(RTCConfiguration {
            ice_servers: vec![RTCIceServer {
                urls: vec!["stun:stun.l.google.com:19302".to_string()],
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap(),
    )
}

#[tokio::main]
async fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let offerer = build_pc().await;
    let answerer = build_pc().await;

    // answerer echoes whatever it receives
    answerer.on_data_channel(Box::new(|dc: Arc<RTCDataChannel>| {
        eprintln!("[answerer] got data channel");
        let dc2 = Arc::clone(&dc);
        dc.on_message(Box::new(move |m: DataChannelMessage| {
            let dc = Arc::clone(&dc2);
            Box::pin(async move {
                eprintln!("[answerer] got: {:?}", String::from_utf8_lossy(&m.data));
                dc.send_text("echo").await.unwrap();
            })
        }));
        Box::pin(async {})
    }));

    // offerer sends on open, exits on reply
    let dc = offerer.create_data_channel("tunnel", None).await.unwrap();
    let dc2 = Arc::clone(&dc);
    dc.on_open(Box::new(move || {
        let dc = Arc::clone(&dc2);
        Box::pin(async move {
            eprintln!("[offerer] channel open, sending");
            dc.send_text("hello over loopback").await.unwrap();
        })
    }));
    dc.on_message(Box::new(|m: DataChannelMessage| {
        eprintln!("[offerer] reply: {:?}", String::from_utf8_lossy(&m.data));
        eprintln!("LOOPBACK SUCCESS");
        std::process::exit(0);
    }));

    let offer = offerer.create_offer(None).await.unwrap();
    let mut gathered = offerer.gathering_complete_promise().await;
    offerer.set_local_description(offer).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(10), gathered.recv()).await;
    let offer_sdp = offerer.local_description().await.unwrap();

    answerer
        .set_remote_description(RTCSessionDescription::offer(offer_sdp.sdp).unwrap())
        .await
        .unwrap();
    let answer = answerer.create_answer(None).await.unwrap();
    let mut gathered = answerer.gathering_complete_promise().await;
    answerer.set_local_description(answer).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(10), gathered.recv()).await;
    let answer_sdp = answerer.local_description().await.unwrap();

    offerer
        .set_remote_description(RTCSessionDescription::answer(answer_sdp.sdp).unwrap())
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_secs(30)).await;
    eprintln!("TIMEOUT - loopback failed");
    std::process::exit(1);
}
