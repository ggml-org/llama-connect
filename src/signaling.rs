//! WebTorrent WebSocket tracker client (host side), wire-compatible with the webui's `Tracker` class in `webrtc-tunnel.ts` (llama.cpp branch `xsn/remote_server`).
//! The host announces with no offers to stay in the swarm; when a browser announces an offer, the tracker relays it to us and we send back a directed answer.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

/// Same list as the webui, plus webtorrent.dev as a known-alive spare (btorrent.xyz was dead as of 2026-08).
pub const DEFAULT_TRACKERS: &[&str] = &[
    "wss://tracker.openwebtorrent.com",
    "wss://tracker.btorrent.xyz",
    "wss://tracker.webtorrent.dev",
];

/// Matches the UI's ANNOUNCE_INTERVAL_MS.
pub const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SessionDesc {
    #[serde(rename = "type")]
    pub sdp_type: String,
    pub sdp: String,
}

/// Host keep-alive announce: `{action, info_hash, peer_id, numwant: 0}`.
#[derive(Serialize)]
struct HostAnnounce<'a> {
    action: &'static str,
    info_hash: &'a str,
    peer_id: &'a str,
    numwant: u32,
}

/// Directed answer to one browser's offer.
#[derive(Serialize)]
struct AnswerAnnounce<'a> {
    action: &'static str,
    info_hash: &'a str,
    peer_id: &'a str,
    to_peer_id: &'a str,
    offer_id: &'a str,
    answer: &'a SessionDesc,
}

/// Any message the tracker sends us.
#[derive(Deserialize, Debug)]
struct TrackerMsg {
    offer: Option<SessionDesc>,
    offer_id: Option<String>,
    peer_id: Option<String>,
    #[serde(rename = "failure reason")]
    failure_reason: Option<String>,
    #[serde(rename = "warning message")]
    warning_message: Option<String>,
}

/// Offer relayed by the tracker, plus a channel to send the answer back.
pub struct IncomingOffer {
    pub tracker_url: String,
    pub offer_sdp: String,
    pub offer_id: String,
    pub from_peer_id: String,
    pub reply: mpsc::UnboundedSender<OutgoingAnswer>,
}

pub struct OutgoingAnswer {
    pub to_peer_id: String,
    pub offer_id: String,
    pub answer_sdp: String,
}

#[derive(Clone)]
pub struct TrackerConfig {
    pub info_hash: String,
    pub peer_id: String,
}

/// Run one tracker connection forever, reconnecting with backoff. Relayed offers are delivered on `offers_tx`.
pub async fn run_tracker(
    url: String,
    cfg: Arc<TrackerConfig>,
    offers_tx: mpsc::UnboundedSender<IncomingOffer>,
) {
    let mut backoff = Duration::from_secs(5);
    loop {
        match tracker_session(&url, &cfg, &offers_tx).await {
            Ok(()) => backoff = Duration::from_secs(5),
            Err(e) => log::debug!("tracker {url}: {e}; reconnecting in {backoff:?}"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(120));
    }
}

async fn tracker_session(
    url: &str,
    cfg: &TrackerConfig,
    offers_tx: &mpsc::UnboundedSender<IncomingOffer>,
) -> Result<(), String> {
    let connect = tokio::time::timeout(Duration::from_secs(10), connect_async(url));
    let (ws, _) = connect
        .await
        .map_err(|_| "connect timeout".to_string())?
        .map_err(|e| e.to_string())?;
    log::info!("tracker {url}: connected");
    let (mut sink, mut stream) = ws.split();

    let (reply_tx, mut reply_rx) = mpsc::unbounded_channel::<OutgoingAnswer>();

    let announce = serde_json::to_string(&HostAnnounce {
        action: "announce",
        info_hash: &cfg.info_hash,
        peer_id: &cfg.peer_id,
        numwant: 0,
    })
    .unwrap();
    sink.send(Message::text(announce.clone()))
        .await
        .map_err(|e| e.to_string())?;

    let mut ticker = tokio::time::interval(ANNOUNCE_INTERVAL);
    ticker.tick().await; // first tick fires immediately; we already announced

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                sink.send(Message::text(announce.clone())).await.map_err(|e| e.to_string())?;
            }
            Some(ans) = reply_rx.recv() => {
                let msg = serde_json::to_string(&AnswerAnnounce {
                    action: "announce",
                    info_hash: &cfg.info_hash,
                    peer_id: &cfg.peer_id,
                    to_peer_id: &ans.to_peer_id,
                    offer_id: &ans.offer_id,
                    answer: &SessionDesc { sdp_type: "answer".into(), sdp: ans.answer_sdp },
                }).unwrap();
                sink.send(Message::text(msg)).await.map_err(|e| e.to_string())?;
                log::info!("tracker {url}: sent answer to peer {}", ans.to_peer_id);
            }
            frame = stream.next() => {
                let frame = match frame {
                    None => return Err("connection closed".into()),
                    Some(Err(e)) => return Err(e.to_string()),
                    Some(Ok(f)) => f,
                };
                let Message::Text(txt) = frame else { continue };
                let msg: TrackerMsg = match serde_json::from_str(&txt) {
                    Ok(m) => m,
                    Err(e) => { log::debug!("tracker {url}: unparseable message ({e}): {txt}"); continue }
                };
                if let Some(reason) = msg.failure_reason {
                    return Err(format!("tracker failure: {reason}"));
                }
                if let Some(w) = msg.warning_message {
                    log::warn!("tracker {url}: warning: {w}");
                }
                if let (Some(offer), Some(offer_id), Some(peer_id)) = (msg.offer, msg.offer_id, msg.peer_id) {
                    log::info!("tracker {url}: offer {offer_id} from peer {peer_id}");
                    let _ = offers_tx.send(IncomingOffer {
                        tracker_url: url.to_string(),
                        offer_sdp: offer.sdp,
                        offer_id,
                        from_peer_id: peer_id,
                        reply: reply_tx.clone(),
                    });
                }
            }
        }
    }
}
