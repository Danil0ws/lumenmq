use crate::util::{json_escape, now_ms};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

#[derive(Default)]
pub struct Metrics {
    pub started_ms: AtomicU64,
    pub connections_active: AtomicU64,
    pub connections_accepted: AtomicU64,
    pub produce_messages: AtomicU64,
    pub produce_bytes: AtomicU64,
    pub produce_errors: AtomicU64,
    pub fetch_messages: AtomicU64,
    pub fetch_bytes: AtomicU64,
    pub fetch_errors: AtomicU64,
    pub tls_handshake_errors: AtomicU64,
    pub sigv4_errors: AtomicU64,
    pub dlq_messages: AtomicU64,
    pub produce_lat_buckets: [AtomicU64; 12],
    pub fetch_lat_buckets: [AtomicU64; 12],
}
pub const BUCKETS_MS: [u64; 12] = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, u64::MAX];
impl Metrics {
    pub fn new() -> Self {
        let m = Self::default();
        m.started_ms.store(now_ms() as u64, Ordering::Relaxed);
        m
    }
    pub fn observe(buckets: &[AtomicU64; 12], ms: u64) {
        for (i, &b) in BUCKETS_MS.iter().enumerate() {
            if ms <= b {
                buckets[i].fetch_add(1, Ordering::Relaxed);
                break;
            }
        }
    }
    fn quantile(buckets: &[AtomicU64; 12], q: f64) -> f64 {
        let total: u64 = buckets.iter().map(|b| b.load(Ordering::Relaxed)).sum();
        if total == 0 {
            return 0.0;
        }
        let target = (total as f64 * q).ceil() as u64;
        let mut acc = 0u64;
        for (i, b) in buckets.iter().enumerate() {
            acc += b.load(Ordering::Relaxed);
            if acc >= target {
                return BUCKETS_MS[i].min(5000) as f64 / 1000.0;
            }
        }
        5.0
    }
    pub fn render(
        &self,
        topics: usize,
        partitions: usize,
        groups: usize,
        disk_used: u64,
        lag: &[(String, String, i64)],
    ) -> String {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut s = String::new();
        s += &format!("# TYPE lumenmq_build_info gauge\nlumenmq_build_info{{version=\"{}\",rustc=\"stable\"}} 1\n", env!("CARGO_PKG_VERSION"));
        s += &format!(
            "lumenmq_uptime_seconds {}\n",
            (now_ms() as u64).saturating_sub(g(&self.started_ms)) / 1000
        );
        s += &format!("lumenmq_topics_total {topics}\nlumenmq_partitions_total {partitions}\nlumenmq_consumer_groups_total {groups}\n");
        s += &format!(
            "lumenmq_connections_active {}\nlumenmq_connections_accepted_total {}\n",
            g(&self.connections_active),
            g(&self.connections_accepted)
        );
        s += &format!("lumenmq_produce_messages_total {}\nlumenmq_produce_bytes_total {}\nlumenmq_produce_errors_total {}\n", g(&self.produce_messages), g(&self.produce_bytes), g(&self.produce_errors));
        s += &format!("lumenmq_fetch_messages_total {}\nlumenmq_fetch_bytes_total {}\nlumenmq_fetch_errors_total {}\n", g(&self.fetch_messages), g(&self.fetch_bytes), g(&self.fetch_errors));
        s += &format!("lumenmq_produce_latency_seconds{{quantile=\"0.5\"}} {}\nlumenmq_produce_latency_seconds{{quantile=\"0.99\"}} {}\n", Self::quantile(&self.produce_lat_buckets, 0.5), Self::quantile(&self.produce_lat_buckets, 0.99));
        s += &format!("lumenmq_fetch_latency_seconds{{quantile=\"0.5\"}} {}\nlumenmq_fetch_latency_seconds{{quantile=\"0.99\"}} {}\n", Self::quantile(&self.fetch_lat_buckets, 0.5), Self::quantile(&self.fetch_lat_buckets, 0.99));
        s += &format!(
            "lumenmq_disk_used_bytes {disk_used}\nlumenmq_dlq_messages_total {}\n",
            g(&self.dlq_messages)
        );
        s += &format!(
            "lumenmq_tls_handshake_errors_total {}\nlumenmq_sigv4_errors_total {}\n",
            g(&self.tls_handshake_errors),
            g(&self.sigv4_errors)
        );
        for (grp, topic, l) in lag {
            s += &format!(
                "lumenmq_group_lag_messages{{group=\"{}\",topic=\"{}\"}} {l}\n",
                json_escape(grp),
                json_escape(topic)
            );
        }
        s
    }
}

static LOG_LEVEL: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(2);
static LOG_INIT: OnceLock<()> = OnceLock::new();
fn parse_level(v: &str) -> u8 {
    if v.contains("trace") {
        4
    } else if v.contains("debug") {
        3
    } else if v.contains("warn") {
        1
    } else if v.contains("error") && !v.contains("info") {
        0
    } else {
        2
    }
}
pub fn set_log_level(v: &str) {
    if v.is_empty() {
        return;
    }
    LOG_LEVEL.store(parse_level(v), std::sync::atomic::Ordering::Relaxed);
}
pub fn init_log() {
    let _ = LOG_INIT.set(());
    let v = std::env::var("LUMENMQ_LOG").unwrap_or_else(|_| "info".into());
    LOG_LEVEL.store(parse_level(&v), std::sync::atomic::Ordering::Relaxed);
}
pub fn log(level: &str, component: &str, msg: &str, trace_id: &str) {
    let want = match level {
        "error" => 0,
        "warn" => 1,
        "info" => 2,
        "debug" => 3,
        _ => 4,
    };
    let _ = LOG_INIT.get();
    if want > LOG_LEVEL.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    eprintln!("{{\"ts\":{},\"level\":\"{level}\",\"component\":\"{component}\",\"msg\":\"{}\",\"trace_id\":\"{trace_id}\"}}", now_ms(), json_escape(msg));
}
