//! SCRAM-SHA-256 server (RFC 5802/7677) using ring primitives (full feature).
use std::collections::HashMap;
#[derive(Default)]
pub struct SaslState {
    pub mechanism: String,
    pub user: String,
    pub client_first_bare: String,
    pub server_first: String,
    pub salted_password: Vec<u8>,
    pub step: u8,
    pub authenticated: String,
}
#[cfg(feature = "full")]
mod imp {
    use ring::{digest, hmac, pbkdf2};
    use std::num::NonZeroU32;
    pub fn sha256(d: &[u8]) -> Vec<u8> {
        digest::digest(&digest::SHA256, d).as_ref().to_vec()
    }
    pub fn hmac256(k: &[u8], d: &[u8]) -> Vec<u8> {
        hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, k), d)
            .as_ref()
            .to_vec()
    }
    pub fn pbkdf2(pw: &[u8], salt: &[u8], iter: u32) -> Vec<u8> {
        let mut out = vec![0u8; 32];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            NonZeroU32::new(iter).unwrap(),
            salt,
            pw,
            &mut out,
        );
        out
    }
}
pub fn b64_encode(data: &[u8]) -> String {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in data.chunks(3) {
        let n = ((c[0] as u32) << 16)
            | ((*c.get(1).unwrap_or(&0) as u32) << 8)
            | *c.get(2).unwrap_or(&0) as u32;
        out.push(T[(n >> 18) as usize & 63] as char);
        out.push(T[(n >> 12) as usize & 63] as char);
        out.push(if c.len() > 1 {
            T[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if c.len() > 2 {
            T[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}
pub fn b64_decode(s: &str) -> Vec<u8> {
    let mut vals = Vec::new();
    for c in s.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => continue,
        };
        vals.push(v);
    }
    let mut out = Vec::new();
    for c in vals.chunks(4) {
        if c.len() < 2 {
            break;
        }
        out.push((c[0] << 2) | (c[1] >> 4));
        if c.len() > 2 {
            out.push((c[1] << 4) | (c[2] >> 2));
        }
        if c.len() > 3 {
            out.push((c[2] << 6) | c[3]);
        }
    }
    out
}
#[cfg(feature = "full")]
fn attr<'a>(msg: &'a str, key: &str) -> Option<&'a str> {
    msg.split(',')
        .find_map(|p| p.strip_prefix(&format!("{key}=")))
}
/// Returns (error_code, server payload). PLAIN also handled here for auth check.
pub fn authenticate(
    state: &mut SaslState,
    payload: &[u8],
    users: &HashMap<String, String>,
) -> (i16, Vec<u8>) {
    if state.mechanism == "PLAIN" {
        let parts: Vec<&[u8]> = payload.split(|&b| b == 0).collect();
        if parts.len() == 3 {
            let user = String::from_utf8_lossy(parts[1]).into_owned();
            let pass = String::from_utf8_lossy(parts[2]).into_owned();
            // Empty [sasl_users] is closed access, never anonymous PLAIN.
            if !users.is_empty() && users.get(&user) == Some(&pass) {
                state.authenticated = user;
                return (0, vec![]);
            }
            return (58, vec![]); // SASL_AUTHENTICATION_FAILED
        }
        return (58, vec![]);
    }
    if state.mechanism != "SCRAM-SHA-256" {
        return (33, vec![]);
    } // UNSUPPORTED_SASL_MECHANISM
    #[cfg(not(feature = "full"))]
    {
        let _ = (payload, users);
        return (33, vec![]);
    }
    #[cfg(feature = "full")]
    {
        let msg = String::from_utf8_lossy(payload).into_owned();
        if state.step == 0 {
            // client-first: n,,n=user,r=nonce
            let bare = msg.strip_prefix("n,,").unwrap_or(&msg).to_string();
            let user = attr(&bare, "n")
                .unwrap_or("")
                .replace("=2C", ",")
                .replace("=3D", "=");
            let client_nonce = attr(&bare, "r").unwrap_or("");
            let Some(password) = users.get(&user) else {
                return (58, vec![]);
            };
            let salt = imp::sha256(format!("lumenmq-scram-salt:{user}").as_bytes())[..16].to_vec();
            let iter = 4096u32;
            state.salted_password = imp::pbkdf2(password.as_bytes(), &salt, iter);
            let server_nonce = format!(
                "{client_nonce}{}",
                crate::util::hex(
                    &imp::sha256(format!("{user}{}", crate::util::now_ms()).as_bytes())[..12]
                )
            );
            state.server_first = format!("r={server_nonce},s={},i={iter}", b64_encode(&salt));
            state.client_first_bare = bare;
            state.user = user;
            state.step = 1;
            return (0, state.server_first.clone().into_bytes());
        }
        // client-final: c=biws,r=nonce,p=proof
        let proof_b64 = attr(&msg, "p").unwrap_or("");
        let without_proof = msg.rsplit_once(",p=").map(|(a, _)| a).unwrap_or(&msg);
        let auth_message = format!(
            "{},{},{}",
            state.client_first_bare, state.server_first, without_proof
        );
        let client_key = imp::hmac256(&state.salted_password, b"Client Key");
        let stored_key = imp::sha256(&client_key);
        let client_sig = imp::hmac256(&stored_key, auth_message.as_bytes());
        let proof = b64_decode(proof_b64);
        if proof.len() != 32 {
            return (58, vec![]);
        }
        let recovered: Vec<u8> = proof.iter().zip(&client_sig).map(|(a, b)| a ^ b).collect();
        if imp::sha256(&recovered) != stored_key {
            return (58, vec![]);
        }
        let server_key = imp::hmac256(&state.salted_password, b"Server Key");
        let server_sig = imp::hmac256(&server_key, auth_message.as_bytes());
        state.authenticated = state.user.clone();
        state.step = 2;
        (0, format!("v={}", b64_encode(&server_sig)).into_bytes())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn plain_empty_users_rejected() {
        let mut state = SaslState {
            mechanism: "PLAIN".into(),
            ..Default::default()
        };
        let (code, _) = authenticate(&mut state, b"\0alice\0pw", &HashMap::new());
        assert_eq!(code, 58);
        assert!(state.authenticated.is_empty());
    }
    #[test]
    fn plain_known_user_accepted() {
        let mut users = HashMap::new();
        users.insert("alice".into(), "pw".into());
        let mut state = SaslState {
            mechanism: "PLAIN".into(),
            ..Default::default()
        };
        let (code, _) = authenticate(&mut state, b"\0alice\0pw", &users);
        assert_eq!(code, 0);
        assert_eq!(state.authenticated, "alice");
        let (code, _) = authenticate(&mut state, b"\0alice\0wrong", &users);
        assert_eq!(code, 58);
    }
}
