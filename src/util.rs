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
}
