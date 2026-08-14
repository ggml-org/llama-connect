//! WebRTC answerer built on webrtc-rs 0.17 (last release of the classic line; 0.20+ is a sans-IO rewrite that is not yet stable).
//! For each relayed offer: set the remote offer, create a non-trickle answer (all ICE candidates embedded in the SDP), then hand incoming data channels to the tunnel layer.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use webrtc::api::setting_engine::SettingEngine;
use webrtc::api::{APIBuilder, API};
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;

use crate::tunnel;

/// Matches the UI's STUN_CONFIG.
pub const DEFAULT_STUN: &[&str] = &[
    "stun:stun.l.google.com:19302",
    "stun:stun1.l.google.com:19302",
];

/// Matches the UI's ICE_GATHER_TIMEOUT_MS.
const ICE_GATHER_TIMEOUT: Duration = Duration::from_secs(10);

pub struct PeerConfig {
    pub stun_servers: Vec<String>,
    /// Local llama-server base, e.g. "http://127.0.0.1:8080"
    pub upstream: String,
    pub pass_code: String,
}

/// With LSC_LOOPBACK_ICE=1, restrict ICE to loopback candidates.
/// This is a test mode for same-machine runs where a firewall drops inbound UDP on real interfaces (e.g. macOS Application Firewall).
pub fn build_api() -> API {
    let mut se = SettingEngine::default();
    // browsers hide host candidates behind mDNS (.local) names; resolve them
    se.set_ice_multicast_dns_mode(webrtc::ice::mdns::MulticastDnsMode::QueryOnly);
    if std::env::var("LSC_LOOPBACK_ICE").is_ok() {
        se.set_include_loopback_candidate(true);
        se.set_ip_filter(Box::new(|ip: std::net::IpAddr| ip.is_loopback()));
    }
    APIBuilder::new().with_setting_engine(se).build()
}

/// Answer a browser's offer and return the answer SDP with all ICE candidates embedded.
/// A spawned task owns the connection until it dies.
pub async fn answer_offer(cfg: &PeerConfig, offer_sdp: String) -> Result<String, String> {
    let api = build_api();
    let rtc_cfg = RTCConfiguration {
        ice_servers: vec![RTCIceServer {
            urls: cfg.stun_servers.clone(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let pc = Arc::new(
        api.new_peer_connection(rtc_cfg)
            .await
            .map_err(|e| e.to_string())?,
    );

    let upstream = cfg.upstream.clone();
    let pass_code = cfg.pass_code.clone();
    pc.on_data_channel(Box::new(move |dc: Arc<RTCDataChannel>| {
        log::info!("data channel opened: {}", dc.label());
        tunnel::attach(dc, upstream.clone(), pass_code.clone());
        Box::pin(async {})
    }));

    let (dead_tx, mut dead_rx) = watch::channel(false);
    pc.on_peer_connection_state_change(Box::new(move |state: RTCPeerConnectionState| {
        log::info!("peer connection state: {state}");
        if matches!(
            state,
            RTCPeerConnectionState::Failed
                | RTCPeerConnectionState::Closed
                | RTCPeerConnectionState::Disconnected
        ) {
            let _ = dead_tx.send(true);
        }
        Box::pin(async {})
    }));

    let offer = RTCSessionDescription::offer(offer_sdp).map_err(|e| e.to_string())?;
    pc.set_remote_description(offer).await.map_err(|e| e.to_string())?;
    let answer = pc.create_answer(None).await.map_err(|e| e.to_string())?;

    // non-trickle: wait for gathering so the SDP has all candidates
    let mut gathered = pc.gathering_complete_promise().await;
    pc.set_local_description(answer).await.map_err(|e| e.to_string())?;
    let _ = tokio::time::timeout(ICE_GATHER_TIMEOUT, gathered.recv()).await;

    let local = pc
        .local_description()
        .await
        .ok_or_else(|| "no local description after gathering".to_string())?;

    // keep the connection alive until it dies
    tokio::spawn(async move {
        let _ = dead_rx.wait_for(|dead| *dead).await;
        log::info!("peer connection terminated");
        let _ = pc.close().await;
    });

    Ok(local.sdp)
}
