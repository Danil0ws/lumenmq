//! Minimal OpenTelemetry tracer: W3C traceparent in, OTLP/HTTP JSON out.
use crate::util::{hex, json_escape, now_ms};
use std::fs::File;
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};

static SEQ: AtomicU64 = AtomicU64::new(1);

pub struct Context {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub traceparent: String,
}

pub fn parse_traceparent(header: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = header.trim().split('-').collect();
    if parts.len() >= 4 && parts[1].len() == 32 && parts[2].len() == 16 {
        Some((parts[1].to_string(), parts[2].to_string()))
    } else if header.len() == 32 && header.chars().all(|c| c.is_ascii_hexdigit()) {
        Some((header.to_string(), String::new()))
    } else {
        None
    }
}

pub fn start(name: &str, parent: &str, attrs: &[(&str, &str)]) -> String {
    let ctx = context(parent);
    let start = now_ms() * 1_000_000;
    let end = start + 1_000_000;
    let mut attr_json = String::new();
    for (i, (k, v)) in attrs.iter().enumerate() {
        if i > 0 {
            attr_json.push(',');
        }
        attr_json.push_str(&format!(
            "{{\"key\":\"{}\",\"value\":{{\"stringValue\":\"{}\"}}}}",
            json_escape(k),
            json_escape(v)
        ));
    }
    let parent_field = if ctx.parent_span_id.is_empty() {
        String::new()
    } else {
        format!("\"parentSpanId\":\"{}\",", ctx.parent_span_id)
    };
    format!(
        "{{\"traceId\":\"{}\",\"spanId\":\"{}\",{parent_field}\"name\":\"{}\",\"kind\":3,\"startTimeUnixNano\":\"{start}\",\"endTimeUnixNano\":\"{end}\",\"attributes\":[{attr_json}]}}",
        ctx.trace_id,
        ctx.span_id,
        json_escape(name)
    )
}

pub fn context(parent: &str) -> Context {
    let (trace_id, parent_span_id) =
        parse_traceparent(parent).unwrap_or_else(|| (rand_hex(16), String::new()));
    let span_id = rand_hex(8);
    let traceparent = format!("00-{trace_id}-{span_id}-01");
    Context {
        trace_id,
        span_id,
        parent_span_id,
        traceparent,
    }
}

pub fn export_body(spans: &[String]) -> String {
    format!(
        "{{\"resourceSpans\":[{{\"resource\":{{\"attributes\":[{{\"key\":\"service.name\",\"value\":{{\"stringValue\":\"lumenmq\"}}}}]}},\"scopeSpans\":[{{\"scope\":{{\"name\":\"lumenmq.tracer\"}},\"spans\":[{}]}}]}}]}}",
        spans.join(",")
    )
}

fn rand_hex(n: usize) -> String {
    let mut buf = vec![0u8; n];
    if File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut buf))
        .is_err()
    {
        let seed = now_ms() as u64 ^ SEQ.fetch_add(1, Ordering::Relaxed);
        for (i, b) in buf.iter_mut().enumerate() {
            *b = seed.wrapping_shr((i % 8) as u32 * 8) as u8 ^ (i as u8).wrapping_mul(31);
        }
    }
    hex(&buf)
}
