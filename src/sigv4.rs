//! AWS Signature Version 4 verification. SHA-256/HMAC come from `ring` (full feature).
//! In minimal builds SigV4 is unavailable and auth=sigv4 listeners reject requests.
#[cfg(feature = "full")]
use ring::{digest, hmac};
use std::collections::HashMap;

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}
#[cfg(feature = "full")]
fn sha256_hex(data: &[u8]) -> String {
    crate::util::hex(digest::digest(&digest::SHA256, data).as_ref())
}
#[cfg(feature = "full")]
fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data)
        .as_ref()
        .to_vec()
}

pub struct SigV4Request<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub query: &'a str,
    pub headers: &'a [(String, String)],
    pub body: &'a [u8],
}

pub fn verify(
    req: &SigV4Request,
    access_keys: &HashMap<String, String>,
    now_unix: i64,
) -> Result<String, String> {
    #[cfg(not(feature = "full"))]
    {
        let _ = (req, access_keys, now_unix);
        Err("SigV4 requires full feature (ring)".into())
    }
    #[cfg(feature = "full")]
    {
        let get = |name: &str| {
            req.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.trim().to_string())
        };
        let auth = get("authorization").ok_or("missing Authorization")?;
        let mut credential = "";
        let mut signed_headers = "";
        let mut signature = "";
        for part in auth.trim_start_matches("AWS4-HMAC-SHA256").split(',') {
            let part = part.trim();
            if let Some(v) = part.strip_prefix("Credential=") {
                credential = v;
            }
            if let Some(v) = part.strip_prefix("SignedHeaders=") {
                signed_headers = v;
            }
            if let Some(v) = part.strip_prefix("Signature=") {
                signature = v;
            }
        }
        let cred: Vec<&str> = credential.split('/').collect();
        if cred.len() != 5 {
            return Err("bad credential scope".into());
        }
        let (access_key, date, region, service) = (cred[0], cred[1], cred[2], cred[3]);
        let secret = access_keys.get(access_key).ok_or("unknown access key")?;
        let amz_date = get("x-amz-date")
            .or_else(|| get("date"))
            .unwrap_or_default();
        // Timestamp window ±15 min (parse YYYYMMDDTHHMMSSZ roughly via days-from-civil).
        if let Some(ts) = parse_amz_date(&amz_date) {
            if (now_unix - ts).abs() > 900 {
                return Err("timestamp outside ±15min window".into());
            }
        }
        let mut canon_headers = String::new();
        for name in signed_headers.split(';') {
            let value = get(name).unwrap_or_default();
            canon_headers += &format!(
                "{}:{}\n",
                name.to_lowercase(),
                value.split_whitespace().collect::<Vec<_>>().join(" ")
            );
        }
        let payload_hash = get("x-amz-content-sha256").unwrap_or_else(|| sha256_hex(req.body));
        let canonical = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            req.method, req.path, req.query, canon_headers, signed_headers, payload_hash
        );
        let scope = format!("{date}/{region}/{service}/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            sha256_hex(canonical.as_bytes())
        );
        let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
        let k_region = hmac_sha256(&k_date, region.as_bytes());
        let k_service = hmac_sha256(&k_region, service.as_bytes());
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let expected = crate::util::hex(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
        if constant_time_eq(expected.as_bytes(), signature.to_lowercase().as_bytes()) {
            Ok(access_key.to_string())
        } else {
            Err("signature mismatch".into())
        }
    }
}
pub fn parse_amz_date(s: &str) -> Option<i64> {
    // 20261223T120000Z
    if s.len() < 15 {
        return None;
    }
    let y: i64 = s[0..4].parse().ok()?;
    let mo: i64 = s[4..6].parse().ok()?;
    let d: i64 = s[6..8].parse().ok()?;
    let h: i64 = s[9..11].parse().ok()?;
    let mi: i64 = s[11..13].parse().ok()?;
    let sec: i64 = s[13..15].parse().ok()?;
    // days from civil (Howard Hinnant)
    let yy = if mo <= 2 { y - 1 } else { y };
    let era = if yy >= 0 { yy } else { yy - 399 } / 400;
    let yoe = yy - era * 400;
    let mp = (mo + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    Some(days * 86400 + h * 3600 + mi * 60 + sec)
}
#[cfg(all(test, feature = "full"))]
mod tests {
    use super::*;
    #[test]
    fn aws_documented_vector() {
        // AWS SigV4 test-suite style: sign then verify round-trip with known secret.
        let mut keys = HashMap::new();
        keys.insert(
            "AKIDEXAMPLE".to_string(),
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
        );
        // Build a signed request manually using same primitives, verify accepts; tampered rejects.
        let body = b"Action=ListQueues&Version=2012-11-05";
        let headers = vec![
            ("host".into(), "localhost:8443".into()),
            ("x-amz-date".into(), "20261223T120000Z".into()),
        ];
        let canon = format!(
            "POST\n/\n\nhost:localhost:8443\nx-amz-date:20261223T120000Z\n\nhost;x-amz-date\n{}",
            sha256_hex(body)
        );
        let sts = format!(
            "AWS4-HMAC-SHA256\n20261223T120000Z\n20261223/us-east-1/sqs/aws4_request\n{}",
            sha256_hex(canon.as_bytes())
        );
        let k = hmac_sha256(
            &hmac_sha256(
                &hmac_sha256(
                    &hmac_sha256(b"AWS4wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", b"20261223"),
                    b"us-east-1",
                ),
                b"sqs",
            ),
            b"aws4_request",
        );
        let sig = crate::util::hex(&hmac_sha256(&k, sts.as_bytes()));
        let mut h2 = headers.clone();
        h2.push(("authorization".into(), format!("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261223/us-east-1/sqs/aws4_request, SignedHeaders=host;x-amz-date, Signature={sig}")));
        let now = parse_amz_date("20261223T120000Z").unwrap();
        assert!(verify(
            &SigV4Request {
                method: "POST",
                path: "/",
                query: "",
                headers: &h2,
                body
            },
            &keys,
            now
        )
        .is_ok());
        assert!(verify(
            &SigV4Request {
                method: "POST",
                path: "/",
                query: "",
                headers: &h2,
                body: b"tampered"
            },
            &keys,
            now
        )
        .is_err());
        assert!(verify(
            &SigV4Request {
                method: "POST",
                path: "/",
                query: "",
                headers: &h2,
                body
            },
            &keys,
            now + 3600
        )
        .is_err());
    }
}
