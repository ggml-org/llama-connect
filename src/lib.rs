//! llama-connect: expose a local llama-server over WebRTC data channels, signaling via public WebTorrent trackers.
//! Protocol-compatible with the llama.cpp webui remote-access feature (PR #24577, branch `xsn/remote_server`); this binary replaces the "host browser" role.

pub mod peer;
pub mod protocol;
pub mod signaling;
pub mod tunnel;

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use tokio::sync::mpsc;

/// Offer keys kept for dedup, oldest dropped first.
const MAX_SEEN_OFFERS: usize = 1024;

#[derive(Clone)]
pub struct Config {
    /// Local llama-server base URL, e.g. "http://127.0.0.1:8080".
    pub upstream: String,
    pub room_code: String,
    pub pass_code: String,
    pub trackers: Vec<String>,
    pub stun_servers: Vec<String>,
}

/// The host loop: announce on all trackers, answer every incoming browser offer.
pub async fn run_host(cfg: Config) {
    let tracker_cfg = Arc::new(signaling::TrackerConfig {
        info_hash: protocol::room_to_info_hash(&cfg.room_code),
        peer_id: protocol::random_code(20),
    });

    let (offers_tx, mut offers_rx) = mpsc::unbounded_channel::<signaling::IncomingOffer>();
    for url in &cfg.trackers {
        tokio::spawn(signaling::run_tracker(
            url.clone(),
            Arc::clone(&tracker_cfg),
            offers_tx.clone(),
        ));
    }

    let peer_cfg = Arc::new(peer::PeerConfig {
        stun_servers: cfg.stun_servers.clone(),
        upstream: cfg.upstream.clone(),
        pass_code: cfg.pass_code.clone(),
    });

    // multiple trackers can relay the same offer; answer each (peer, offer) only once
    let mut seen: HashSet<String> = Default::default();
    let mut order: VecDeque<String> = Default::default();
    while let Some(incoming) = offers_rx.recv().await {
        let dedup_key = format!("{}:{}", incoming.from_peer_id, incoming.offer_id);
        if !seen.insert(dedup_key.clone()) {
            continue;
        }
        order.push_back(dedup_key);
        if order.len() > MAX_SEEN_OFFERS
            && let Some(oldest) = order.pop_front()
        {
            seen.remove(&oldest);
        }
        let peer_cfg = Arc::clone(&peer_cfg);
        tokio::spawn(async move {
            match peer::answer_offer(&peer_cfg, incoming.offer_sdp).await {
                Ok(answer_sdp) => {
                    let _ = incoming.reply.send(signaling::OutgoingAnswer {
                        to_peer_id: incoming.from_peer_id,
                        offer_id: incoming.offer_id,
                        answer_sdp,
                    });
                }
                Err(e) => log::warn!("failed to answer offer: {e}"),
            }
        });
    }
}
