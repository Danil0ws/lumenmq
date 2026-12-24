use std::collections::HashMap;
#[derive(Clone, Debug)]
pub struct Listener {
    pub name: String,
    pub bind: String,
    pub protocol: String,
    pub tls: String,
    pub auth: String,
    pub cert: String,
    pub key: String,
    pub client_ca: String,
    pub certs_dir: String,
    pub crl: String,
    pub ocsp: String,
}
impl Default for Listener {
    fn default() -> Self {
        Self {
            name: "native".into(),
            bind: "127.0.0.1:9092".into(),
            protocol: "lumen".into(),
            tls: "off".into(),
            auth: "none".into(),
            cert: String::new(),
            key: String::new(),
            client_ca: String::new(),
            certs_dir: String::new(),
            crl: String::new(),
            ocsp: String::new(),
        }
    }
}
#[derive(Clone, Debug)]
pub struct Config {
    pub data_dir: String,
    pub workers: usize,
    pub segment_bytes: u64,
    pub flush_interval_ms: u64,
    pub flush_bytes: u64,
    pub retention_ms: i64,
    pub retention_bytes: u64,
    pub max_pending_bytes: u64,
    pub fsync_on_produce: bool,
    pub admin_token: String,
    pub listeners: Vec<Listener>,
    pub access_keys: HashMap<String, String>,
    pub sasl_users: HashMap<String, String>,
    pub region: String,
    pub smtp_host: String,
    pub smtp_port: u16,
    pub smtp_from: String,
    pub otlp_endpoint: String,
    pub raft_id: u64,
    pub raft_peers: String,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "./data".into(),
            workers: 4,
            segment_bytes: 64 * 1024 * 1024,
            flush_interval_ms: 100,
            flush_bytes: 1024 * 1024,
            retention_ms: 7 * 24 * 3600 * 1000,
            retention_bytes: 0,
            max_pending_bytes: 64 * 1024 * 1024,
            fsync_on_produce: false,
            admin_token: String::new(),
            region: "us-east-1".into(),
            listeners: vec![
                Listener {
                    name: "native".into(),
                    bind: "127.0.0.1:9092".into(),
                    protocol: "lumen".into(),
                    ..Default::default()
                },
                Listener {
                    name: "kafka".into(),
                    bind: "127.0.0.1:9093".into(),
                    protocol: "kafka".into(),
                    ..Default::default()
                },
                Listener {
                    name: "aws".into(),
                    bind: "127.0.0.1:8443".into(),
                    protocol: "aws-http".into(),
                    ..Default::default()
                },
                Listener {
                    name: "admin".into(),
                    bind: "127.0.0.1:9090".into(),
                    protocol: "http".into(),
                    ..Default::default()
                },
            ],
            access_keys: HashMap::new(),
            sasl_users: HashMap::new(),
            smtp_host: String::new(),
            smtp_port: 25,
            smtp_from: "lumenmq@localhost".into(),
            otlp_endpoint: String::new(),
            raft_id: 0,
            raft_peers: String::new(),
        }
    }
}
/// Minimal TOML subset: key = "str"|int|bool, [section], [[listeners]], [access_keys].
pub fn parse(text: &str) -> Config {
    let mut cfg = Config::default();
    cfg.listeners.clear();
    let mut section = String::new();
    let mut cur: Option<Listener> = None;
    for raw in text.lines() {
        let line = raw.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        if line == "[[listeners]]" {
            if let Some(l) = cur.take() {
                cfg.listeners.push(l);
            }
            cur = Some(Listener::default());
            section = "listeners".into();
            continue;
        }
        if line.starts_with('[') {
            if let Some(l) = cur.take() {
                cfg.listeners.push(l);
            }
            section = line.trim_matches(|c| c == '[' || c == ']').to_string();
            continue;
        }
        let Some(eq) = line.find('=') else { continue };
        let key = line[..eq].trim().trim_matches('"');
        let val = line[eq + 1..].trim().trim_matches('"').to_string();
        if section == "access_keys" {
            cfg.access_keys.insert(key.to_string(), val);
            continue;
        }
        if section == "sasl_users" {
            cfg.sasl_users.insert(key.to_string(), val);
            continue;
        }
        if let Some(l) = cur.as_mut() {
            match key {
                "name" => l.name = val,
                "bind" => l.bind = val,
                "protocol" => l.protocol = val,
                "tls" => l.tls = val,
                "auth" => l.auth = val,
                "cert" => l.cert = val,
                "key" => l.key = val,
                "client_ca" => l.client_ca = val,
                "certs_dir" => l.certs_dir = val,
                "crl" => l.crl = val,
                "ocsp" => l.ocsp = val,
                _ => {}
            }
            continue;
        }
        match key {
            "data_dir" => cfg.data_dir = val,
            "workers" => cfg.workers = val.parse().unwrap_or(4),
            "segment_bytes" => cfg.segment_bytes = val.parse().unwrap_or(cfg.segment_bytes),
            "flush_interval_ms" => cfg.flush_interval_ms = val.parse().unwrap_or(100),
            "retention_ms" => cfg.retention_ms = val.parse().unwrap_or(cfg.retention_ms),
            "retention_bytes" => cfg.retention_bytes = val.parse().unwrap_or(0),
            "max_pending_bytes" => {
                cfg.max_pending_bytes = val.parse().unwrap_or(cfg.max_pending_bytes)
            }
            "fsync_on_produce" => cfg.fsync_on_produce = val == "true",
            "admin_token" | "token" => cfg.admin_token = val,
            "region" => cfg.region = val,
            "smtp_host" => cfg.smtp_host = val,
            "smtp_port" => cfg.smtp_port = val.parse().unwrap_or(25),
            "smtp_from" => cfg.smtp_from = val,
            "otlp_endpoint" => cfg.otlp_endpoint = val,
            "raft_id" => cfg.raft_id = val.parse().unwrap_or(0),
            "raft_peers" => cfg.raft_peers = val,
            _ => {}
        }
    }
    if let Some(l) = cur.take() {
        cfg.listeners.push(l);
    }
    if cfg.listeners.is_empty() {
        cfg.listeners = Config::default().listeners;
    }
    cfg
}
pub fn load(path: &str) -> Config {
    std::fs::read_to_string(path)
        .map(|t| parse(&t))
        .unwrap_or_default()
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parse_listeners() {
        let c = parse("data_dir=\"/tmp/x\"\n[[listeners]]\nname=\"k\"\nbind=\"0.0.0.0:9093\"\nprotocol=\"kafka\"\ntls=\"mtls\"\n[access_keys]\nAKID=\"secret\"\n");
        assert_eq!(c.data_dir, "/tmp/x");
        assert_eq!(c.listeners[0].tls, "mtls");
        assert_eq!(c.access_keys["AKID"], "secret");
    }
}
