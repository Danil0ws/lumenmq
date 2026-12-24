use std::time::{SystemTime, UNIX_EPOCH};
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
pub fn crc32(data: &[u8]) -> u32 {
    crc_table(data, 0xEDB88320)
}
pub fn crc32c(data: &[u8]) -> u32 {
    crc_table(data, 0x82F63B78)
}
fn crc_table(data: &[u8], poly: u32) -> u32 {
    let mut table = [0u32; 256];
    for (i, slot) in table.iter_mut().enumerate() {
        let mut c = i as u32;
        for _ in 0..8 {
            c = if c & 1 != 0 { poly ^ (c >> 1) } else { c >> 1 };
        }
        *slot = c;
    }
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc = table[((crc ^ b as u32) & 0xff) as usize] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}
/// RFC 1321 MD5. Used only as the SQS protocol checksum (MD5OfMessageBody),
/// never as a security primitive.
pub fn md5(data: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    let mut a0: u32 = 0x67452301;
    let mut b0: u32 = 0xefcdab89;
    let mut c0: u32 = 0x98badcfe;
    let mut d0: u32 = 0x10325476;
    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for i in 0..16 {
            m[i] = u32::from_le_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = if i < 16 {
                ((b & c) | ((!b) & d), i)
            } else if i < 32 {
                ((d & b) | ((!d) & c), (5 * i + 1) % 16)
            } else if i < 48 {
                (b ^ c ^ d, (3 * i + 5) % 16)
            } else {
                (c ^ (b | (!d)), (7 * i) % 16)
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(K[i])
                    .wrapping_add(m[g])
                    .rotate_left(S[i]),
            );
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}
pub fn md5_hex(data: &[u8]) -> String {
    hex(&md5(data))
}
/// Split `host:port`, `[ipv6]:port`, or a bare host. Missing port uses `default_port`.
pub fn split_host_port(addr: &str, default_port: i32) -> (String, i32) {
    let addr = addr.trim();
    if let Some(rest) = addr.strip_prefix('[') {
        if let Some((host, port)) = rest.split_once("]:") {
            return (host.to_string(), port.parse().unwrap_or(default_port));
        }
        return (rest.trim_end_matches(']').to_string(), default_port);
    }
    if addr.matches(':').count() == 1 {
        let (h, p) = addr.split_once(':').unwrap();
        return (h.to_string(), p.parse().unwrap_or(default_port));
    }
    (addr.to_string(), default_port)
}
pub fn is_unspecified_host(host: &str) -> bool {
    matches!(host, "0.0.0.0" | "::" | "[::]" | "")
}
pub fn is_loopback_host(host: &str) -> bool {
    matches!(host, "127.0.0.1" | "::1" | "[::1]" | "localhost")
}
pub fn is_placeholder_secret(value: &str) -> bool {
    value.to_ascii_uppercase().contains("CHANGE_ME")
}
pub fn tls_enabled(mode: &str) -> bool {
    matches!(mode, "tls" | "mtls" | "on")
}
pub fn mtls_required(tls: &str, auth: &str) -> bool {
    tls == "mtls" || auth == "mtls"
}
/// Host advertised to clients: listener `advertise`, else bind host when it is
/// not unspecified, else global `advertised_host`, else the machine hostname.
pub fn advertised_host(
    bind: &str,
    listener_advertise: &str,
    global_advertised: &str,
) -> (String, i32) {
    let (bind_host, bind_port) = split_host_port(bind, 9092);
    if !listener_advertise.is_empty() {
        return split_host_port(listener_advertise, bind_port);
    }
    if !is_unspecified_host(&bind_host) {
        return (bind_host, bind_port);
    }
    if !global_advertised.is_empty() {
        return split_host_port(global_advertised, bind_port);
    }
    let host = std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "127.0.0.1".into());
    (host, bind_port)
}
pub fn fnv1a(data: &[u8]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}
pub fn hex(data: &[u8]) -> String {
    data.iter().map(|b| format!("{b:02x}")).collect()
}
pub fn json_escape(s: &str) -> String {
    s.chars()
        .flat_map(|c| match c {
            '"' => "\\\"".chars().collect::<Vec<_>>(),
            '\\' => "\\\\".chars().collect(),
            '\n' => "\\n".chars().collect(),
            '\r' => "\\r".chars().collect(),
            '\t' => "\\t".chars().collect(),
            c if (c as u32) < 0x20 => format!("\\u{:04x}", c as u32).chars().collect(),
            c => vec![c],
        })
        .collect()
}
pub fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
pub fn url_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < b.len() => {
                let h = std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("");
                out.push(u8::from_str_radix(h, 16).unwrap_or(b'%'));
                i += 3;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
pub fn parse_form(body: &[u8]) -> Vec<(String, String)> {
    String::from_utf8_lossy(body)
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let mut it = p.splitn(2, '=');
            (
                url_decode(it.next().unwrap_or("")),
                url_decode(it.next().unwrap_or("")),
            )
        })
        .collect()
}
pub fn get<'a>(pairs: &'a [(String, String)], key: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}
/// Minimal JSON field extraction for flat AWS JSON protocol payloads (string/number/bool values and nested objects kept raw).
pub fn json_str(body: &str, key: &str) -> Option<String> {
    let pat = format!("\"{key}\"");
    let mut idx = body.find(&pat)? + pat.len();
    let bytes = body.as_bytes();
    while idx < bytes.len() && (bytes[idx] as char).is_whitespace() {
        idx += 1;
    }
    if bytes.get(idx) != Some(&b':') {
        return None;
    }
    idx += 1;
    while idx < bytes.len() && (bytes[idx] as char).is_whitespace() {
        idx += 1;
    }
    if bytes.get(idx) != Some(&b'"') {
        return None;
    }
    idx += 1;
    let mut out = String::new();
    while idx < bytes.len() {
        match bytes[idx] {
            b'"' => return Some(out),
            b'\\' => {
                idx += 1;
                match bytes.get(idx) {
                    Some(b'n') => out.push('\n'),
                    Some(b't') => out.push('\t'),
                    Some(b'r') => out.push('\r'),
                    Some(b'u') => {
                        let h = body.get(idx + 1..idx + 5).unwrap_or("0");
                        if let Some(c) = u32::from_str_radix(h, 16).ok().and_then(char::from_u32) {
                            out.push(c);
                        }
                        idx += 4;
                    }
                    Some(&c) => out.push(c as char),
                    None => {}
                }
                idx += 1;
            }
            c => {
                // copy full UTF-8 char
                let s = &body[idx..];
                let ch = s.chars().next().unwrap_or(c as char);
                out.push(ch);
                idx += ch.len_utf8();
            }
        }
    }
    None
}
pub fn json_num(body: &str, key: &str) -> Option<i64> {
    let pat = format!("\"{key}\"");
    let idx = body.find(&pat)? + pat.len();
    let rest = body[idx..].trim_start().strip_prefix(':')?.trim_start();
    let end = rest
        .find(|c: char| !(c.is_ascii_digit() || c == '-'))
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}
pub fn trace_id_from(header: Option<&str>) -> String {
    if let Some(h) = header {
        let parts: Vec<&str> = h.split('-').collect();
        if parts.len() >= 3 && parts[1].len() == 32 {
            return parts[1].to_string();
        }
    }
    hex(
        &fnv1a(format!("{}{:?}", now_ms(), std::thread::current().id()).as_bytes())
            .to_be_bytes()
            .repeat(2),
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn crc_known() {
        assert_eq!(crc32(b"123456789"), 0xCBF43926);
        assert_eq!(crc32c(b"123456789"), 0xE3069283);
    }
    #[test]
    fn json_extract() {
        assert_eq!(json_str(r#"{"a":"x\ny","n":42}"#, "a").unwrap(), "x\ny");
        assert_eq!(json_num(r#"{"n":42}"#, "n"), Some(42));
    }
    #[test]
    fn md5_known() {
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5_hex(b"hello-sqs"), "ed617544a510d7a83f2d551dce6dd03c");
        assert_eq!(
            md5_hex(b"The quick brown fox jumps over the lazy dog"),
            "9e107d9d372bb6826bd81d3542a419d6"
        );
    }
    #[test]
    fn advertise_unspecified_uses_configured_host() {
        let (h, p) = advertised_host("0.0.0.0:9093", "", "mq.staging.example");
        assert_eq!(h, "mq.staging.example");
        assert_eq!(p, 9093);
        let (h, p) = advertised_host("127.0.0.1:9093", "", "ignored.example");
        assert_eq!(h, "127.0.0.1");
        assert_eq!(p, 9093);
        let (h, p) = advertised_host("0.0.0.0:9093", "kafka.internal:19093", "");
        assert_eq!(h, "kafka.internal");
        assert_eq!(p, 19093);
    }
}
