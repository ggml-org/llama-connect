//! Tunnel protocol shared with the webui (`tools/ui/src/lib/utils/webrtc-tunnel.ts` on branch `xsn/remote_server`). Keep in lockstep with the UI.
//! Share code (40 chars) = room code (8) + pass code (32).
//! The room code padded to 20 chars is the tracker info_hash; the pass code authenticates the client on the data channel.

use rand::Rng;
use serde::{Deserialize, Serialize};

/// Characters that are unambiguous to read aloud or type (matches the UI).
pub const CODE_CHARS: &[u8] = b"ABCDEFGHJKMNPQRSTUVWXYZabcdefghjkmnpqrstuvwxyz23456789";

pub const ROOM_CODE_LEN: usize = 8;
pub const PASS_CODE_LEN: usize = 32;

/// Max raw bytes per res_chunk message, before base64 (matches UI CHUNK_BYTES).
pub const CHUNK_BYTES: usize = 8192;

pub fn random_code(len: usize) -> String {
    let mut rng = rand::thread_rng();
    (0..len)
        .map(|_| CODE_CHARS[rng.gen_range(0..CODE_CHARS.len())] as char)
        .collect()
}

/// info_hash must be exactly 20 chars for WebTorrent trackers.
pub fn room_to_info_hash(room_code: &str) -> String {
    let mut s: String = room_code.chars().take(20).collect();
    while s.len() < 20 {
        s.push('0');
    }
    s
}

pub struct ShareCode {
    pub room_code: String,
    pub pass_code: String,
}

impl ShareCode {
    pub fn generate() -> Self {
        Self {
            room_code: random_code(ROOM_CODE_LEN),
            pass_code: random_code(PASS_CODE_LEN),
        }
    }

    /// Parse a 40-char share code (whitespace tolerated, as the UI strips it too).
    pub fn parse(code: &str) -> Result<Self, String> {
        let code: String = code.chars().filter(|c| !c.is_whitespace()).collect();
        if code.len() != ROOM_CODE_LEN + PASS_CODE_LEN {
            return Err(format!(
                "share code must be {} characters, got {}",
                ROOM_CODE_LEN + PASS_CODE_LEN,
                code.len()
            ));
        }
        Ok(Self {
            room_code: code[..ROOM_CODE_LEN].to_string(),
            pass_code: code[ROOM_CODE_LEN..].to_string(),
        })
    }

    pub fn as_string(&self) -> String {
        format!("{}{}", self.room_code, self.pass_code)
    }

    /// 8-char blocks for readability, like the UI displays it.
    pub fn display_blocks(&self) -> String {
        self.as_string()
            .as_bytes()
            .chunks(8)
            .map(|c| std::str::from_utf8(c).unwrap())
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// Messages exchanged over the RTCDataChannel (JSON text frames).
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TunnelMsg {
    Auth {
        pass: String,
    },
    AuthOk,
    AuthFail,
    Req {
        id: String,
        method: String,
        path: String,
        headers: std::collections::HashMap<String, String>,
        body: Option<String>, // base64 or null
    },
    ResStart {
        id: String,
        status: u16,
        headers: std::collections::HashMap<String, String>,
    },
    ResChunk {
        id: String,
        data: String, // base64
    },
    ResEnd {
        id: String,
    },
    ResErr {
        id: String,
        message: String,
    },
    Cancel {
        id: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn share_code_roundtrip() {
        let sc = ShareCode::generate();
        let s = sc.as_string();
        assert_eq!(s.len(), 40);
        assert!(s.bytes().all(|b| CODE_CHARS.contains(&b)));
        let parsed = ShareCode::parse(&sc.display_blocks()).unwrap();
        assert_eq!(parsed.room_code, sc.room_code);
        assert_eq!(parsed.pass_code, sc.pass_code);
        assert!(ShareCode::parse("too-short").is_err());
    }

    #[test]
    fn info_hash_padding() {
        assert_eq!(room_to_info_hash("AbCd2345"), "AbCd2345000000000000");
        assert_eq!(room_to_info_hash("AbCd2345").len(), 20);
    }

    #[test]
    fn tunnel_msg_wire_format_matches_ui() {
        // tag names must match the TS literals exactly
        let m: TunnelMsg = serde_json::from_str(r#"{"type":"auth","pass":"x"}"#).unwrap();
        assert!(matches!(m, TunnelMsg::Auth { .. }));
        let m: TunnelMsg =
            serde_json::from_str(r#"{"type":"req","id":"1","method":"GET","path":"/health","headers":{},"body":null}"#)
                .unwrap();
        assert!(matches!(m, TunnelMsg::Req { .. }));
        assert_eq!(
            serde_json::to_string(&TunnelMsg::AuthOk).unwrap(),
            r#"{"type":"auth_ok"}"#
        );
        assert_eq!(
            serde_json::to_string(&TunnelMsg::ResEnd { id: "a".into() }).unwrap(),
            r#"{"type":"res_end","id":"a"}"#
        );
        assert_eq!(
            serde_json::to_string(&TunnelMsg::ResStart {
                id: "a".into(),
                status: 200,
                headers: Default::default()
            })
            .unwrap(),
            r#"{"type":"res_start","id":"a","status":200,"headers":{}}"#
        );
    }
}
