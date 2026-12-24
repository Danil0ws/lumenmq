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
    pub advertise: String,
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
            advertise: String::new(),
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
    pub max_connections: usize,
    pub fsync_on_produce: bool,
    pub admin_token: String,
    pub listeners: Vec<Listener>,
    pub access_keys: HashMap<String, String>,
    pub sasl_users: HashMap<String, String>,
    pub acl_enforce: bool,
    pub super_users: Vec<String>,
    pub region: String,
    pub smtp_host: String,
    pub smtp_port: u16,
    pub smtp_from: String,
    pub smtp_user: String,
    pub smtp_password: String,
    pub smtp_tls: String,
    pub smtp_tls_insecure: bool,
    pub otlp_endpoint: String,
    pub raft_id: u64,
    pub raft_peers: String,
    pub raft_token: String,
    pub advertised_host: String,
    pub log_level: String,
    pub config_path: String,
    pub cloudevents: String,
    pub schema_enforce: bool,
    pub schema_compat: String,
    pub fifo: bool,
    pub sqs_auto_dlq: bool,
    pub sqs_max_receive: u32,
    pub sqs_retry_backoff_ms: u64,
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
            max_connections: 1024,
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
            acl_enforce: false,
            super_users: Vec::new(),
            smtp_host: String::new(),
            smtp_port: 25,
            smtp_from: "lumenmq@localhost".into(),
            smtp_user: String::new(),
            smtp_password: String::new(),
            smtp_tls: "off".into(),
            smtp_tls_insecure: false,
            otlp_endpoint: String::new(),
            raft_id: 0,
            raft_peers: String::new(),
            raft_token: String::new(),
            advertised_host: String::new(),
            log_level: String::new(),
            config_path: String::new(),
            cloudevents: "normalize".into(),
            schema_enforce: false,
            schema_compat: "backward".into(),
            fifo: false,
            sqs_auto_dlq: true,
            sqs_max_receive: 5,
            sqs_retry_backoff_ms: 1000,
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
                "advertise" => l.advertise = val,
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
            "max_connections" => cfg.max_connections = val.parse().unwrap_or(cfg.max_connections),
            "flush_bytes" => cfg.flush_bytes = val.parse().unwrap_or(cfg.flush_bytes),
            "fsync_on_produce" => cfg.fsync_on_produce = val == "true",
            "acl_enforce" => cfg.acl_enforce = val == "true",
            "super_users" => {
                cfg.super_users = val
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            }
            "admin_token" | "token" => cfg.admin_token = val,
            "region" => cfg.region = val,
            "smtp_host" => cfg.smtp_host = val,
            "smtp_port" => cfg.smtp_port = val.parse().unwrap_or(25),
            "smtp_from" => cfg.smtp_from = val,
            "smtp_user" => cfg.smtp_user = val,
            "smtp_password" => cfg.smtp_password = val,
            "smtp_tls" => cfg.smtp_tls = val,
            "smtp_tls_insecure" => cfg.smtp_tls_insecure = val == "true",
            "otlp_endpoint" => cfg.otlp_endpoint = val,
            "raft_id" => cfg.raft_id = val.parse().unwrap_or(0),
            "raft_peers" => cfg.raft_peers = val,
            "raft_token" => cfg.raft_token = val,
            "advertised_host" | "advertised" => cfg.advertised_host = val,
            "log_level" => cfg.log_level = val,
            "cloudevents" => cfg.cloudevents = val,
            "schema_enforce" => cfg.schema_enforce = val == "true",
            "schema_compat" => cfg.schema_compat = val,
            "fifo" => cfg.fifo = val == "true",
            "sqs_auto_dlq" => cfg.sqs_auto_dlq = val == "true",
            "sqs_max_receive" => cfg.sqs_max_receive = val.parse().unwrap_or(5),
            "sqs_retry_backoff_ms" => cfg.sqs_retry_backoff_ms = val.parse().unwrap_or(1000),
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
pub fn load(path: &str) -> Result<Config, String> {
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("cannot read config {path}: {e}"))?;
    let mut cfg = parse(&text);
    cfg.config_path = path.to_string();
    Ok(cfg)
}
fn secret_placeholder(label: &str, value: &str) -> Option<String> {
    if crate::util::is_placeholder_secret(value) {
        Some(format!("{label} still has a CHANGE_ME placeholder"))
    } else {
        None
    }
}
/// Startup checks: placeholders, native exposure, mTLS prerequisites, TLS material.
pub fn validate(cfg: &Config) -> Result<(), String> {
    if let Some(e) = secret_placeholder("admin_token", &cfg.admin_token) {
        return Err(e);
    }
    if let Some(e) = secret_placeholder("smtp_password", &cfg.smtp_password) {
        return Err(e);
    }
    if let Some(e) = secret_placeholder("raft_token", &cfg.raft_token) {
        return Err(e);
    }
    for (k, v) in &cfg.sasl_users {
        if let Some(e) = secret_placeholder(&format!("sasl_users.{k}"), v) {
            return Err(e);
        }
    }
    for (k, v) in &cfg.access_keys {
        if let Some(e) = secret_placeholder(&format!("access_keys.{k}"), v) {
            return Err(e);
        }
    }
    for listener in &cfg.listeners {
        if listener.auth == "sasl" && cfg.sasl_users.is_empty() {
            return Err(format!(
                "listener {} has auth=sasl but [sasl_users] is empty",
                listener.name
            ));
        }
        if listener.auth == "sigv4" && cfg.access_keys.is_empty() {
            return Err(format!(
                "listener {} has auth=sigv4 but [access_keys] is empty",
                listener.name
            ));
        }
        let (host, _) = crate::util::split_host_port(&listener.bind, 0);
        if listener.protocol == "lumen"
            && !crate::util::is_loopback_host(&host)
            && (listener.auth.is_empty() || listener.auth == "none")
        {
            return Err(format!(
                "listener {} native protocol cannot bind {host} without authentication; keep it on loopback",
                listener.name
            ));
        }
        if !matches!(cfg.cloudevents.as_str(), "off" | "normalize" | "require") {
            return Err(format!(
                "cloudevents must be off, normalize or require, got {}",
                cfg.cloudevents
            ));
        }
        let tls_on = crate::util::tls_enabled(&listener.tls);
        if crate::util::mtls_required(&listener.tls, &listener.auth) {
            if !tls_on {
                return Err(format!(
                    "listener {} auth=mtls requires tls=tls, tls=on or tls=mtls",
                    listener.name
                ));
            }
            if listener.client_ca.is_empty() {
                return Err(format!(
                    "listener {} mTLS requires client_ca",
                    listener.name
                ));
            }
        }
        if tls_on && (listener.cert.is_empty() || listener.key.is_empty()) {
            return Err(format!(
                "listener {} tls={} requires cert and key",
                listener.name, listener.tls
            ));
        }
    }
    Ok(())
}
/// Empty admin_token cannot protect a public admin bind: force loopback.
pub fn restrict_admin_bind(cfg: &mut Config) -> Vec<String> {
    let mut notes = Vec::new();
    if !cfg.admin_token.is_empty() {
        return notes;
    }
    for listener in &mut cfg.listeners {
        if listener.protocol != "http" {
            continue;
        }
        let (host, port) = crate::util::split_host_port(&listener.bind, 9090);
        if !crate::util::is_loopback_host(&host) {
            listener.bind = format!("127.0.0.1:{port}");
            notes.push(format!(
                "listener {} admin_token empty; bind forced to {}",
                listener.name, listener.bind
            ));
        }
    }
    notes
}
/// Settings that SIGHUP may replace without rebinding sockets or reopening storage.
pub fn apply_reload(current: &mut Config, incoming: &Config) -> Vec<String> {
    let mut notes = Vec::new();
    current.sasl_users = incoming.sasl_users.clone();
    current.access_keys = incoming.access_keys.clone();
    current.admin_token = incoming.admin_token.clone();
    current.advertised_host = incoming.advertised_host.clone();
    current.flush_bytes = incoming.flush_bytes;
    current.max_connections = incoming.max_connections;
    current.acl_enforce = incoming.acl_enforce;
    current.super_users = incoming.super_users.clone();
    current.cloudevents = incoming.cloudevents.clone();
    current.schema_enforce = incoming.schema_enforce;
    current.schema_compat = incoming.schema_compat.clone();
    current.fifo = incoming.fifo;
    current.sqs_auto_dlq = incoming.sqs_auto_dlq;
    current.sqs_max_receive = incoming.sqs_max_receive;
    current.sqs_retry_backoff_ms = incoming.sqs_retry_backoff_ms;
    current.otlp_endpoint = incoming.otlp_endpoint.clone();
    if !incoming.log_level.is_empty() {
        current.log_level = incoming.log_level.clone();
    }
    if incoming.listeners.len() != current.listeners.len() {
        notes.push("listener count changed; restart required to add/remove listeners".into());
    }
    for new_l in &incoming.listeners {
        if let Some(cur) = current.listeners.iter_mut().find(|l| l.name == new_l.name) {
            if cur.bind != new_l.bind || cur.protocol != new_l.protocol {
                notes.push(format!(
                    "listener {} bind/protocol unchanged until restart ({} {} -> {} {})",
                    cur.name, cur.bind, cur.protocol, new_l.bind, new_l.protocol
                ));
            }
            if cur.tls != new_l.tls {
                notes.push(format!(
                    "listener {} tls mode unchanged until restart ({} -> {})",
                    cur.name, cur.tls, new_l.tls
                ));
            }
            cur.auth = new_l.auth.clone();
            cur.cert = new_l.cert.clone();
            cur.key = new_l.key.clone();
            cur.client_ca = new_l.client_ca.clone();
            cur.certs_dir = new_l.certs_dir.clone();
            cur.crl = new_l.crl.clone();
            cur.ocsp = new_l.ocsp.clone();
            cur.advertise = new_l.advertise.clone();
        } else {
            notes.push(format!(
                "listener {} is new; restart required to bind it",
                new_l.name
            ));
        }
    }
    if incoming.data_dir != current.data_dir {
        notes.push("data_dir unchanged until restart".into());
    }
    notes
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
    #[test]
    fn parse_advertised_and_reload_keeps_bind() {
        let mut c = parse(
            "advertised_host=\"mq.example\"\nlog_level=\"debug\"\n[[listeners]]\nname=\"k\"\nbind=\"0.0.0.0:9093\"\nprotocol=\"kafka\"\nauth=\"sasl\"\nadvertise=\"kafka.example:9093\"\n[sasl_users]\nalice=\"pw\"\n",
        );
        assert_eq!(c.advertised_host, "mq.example");
        assert_eq!(c.listeners[0].advertise, "kafka.example:9093");
        assert_eq!(c.sasl_users["alice"], "pw");
        let incoming = parse(
            "advertised_host=\"other.example\"\n[[listeners]]\nname=\"k\"\nbind=\"0.0.0.0:9999\"\nprotocol=\"kafka\"\nauth=\"none\"\n[sasl_users]\nbob=\"x\"\n",
        );
        let notes = apply_reload(&mut c, &incoming);
        assert_eq!(c.listeners[0].bind, "0.0.0.0:9093");
        assert_eq!(c.listeners[0].auth, "none");
        assert_eq!(c.advertised_host, "other.example");
        assert!(c.sasl_users.contains_key("bob"));
        assert!(notes.iter().any(|n| n.contains("restart")));
    }
    #[test]
    fn staging_config_binds_beyond_localhost_with_auth() {
        let text =
            std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/config.staging.toml"))
                .expect("config.staging.toml");
        let c = parse(&text);
        assert!(!c.advertised_host.is_empty());
        assert!(!c.sasl_users.is_empty());
        assert!(!c.access_keys.is_empty());
        let kafka = c.listeners.iter().find(|l| l.protocol == "kafka").unwrap();
        assert!(kafka.bind.starts_with("0.0.0.0:"), "{}", kafka.bind);
        assert_eq!(kafka.auth, "sasl");
        let aws = c
            .listeners
            .iter()
            .find(|l| l.protocol == "aws-http")
            .unwrap();
        assert!(aws.bind.starts_with("0.0.0.0:"), "{}", aws.bind);
        assert_eq!(aws.auth, "sigv4");
        let local = parse(
            &std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/config.toml")).unwrap(),
        );
        assert!(local
            .listeners
            .iter()
            .all(|l| l.bind.starts_with("127.0.0.1:")));
        assert!(local.listeners.iter().all(|l| l.auth == "none"));
        let kafka = c.listeners.iter().find(|l| l.protocol == "kafka").unwrap();
        assert!(crate::util::tls_enabled(&kafka.tls), "{}", kafka.tls);
        assert!(!kafka.cert.is_empty() && !kafka.key.is_empty());
        let aws = c
            .listeners
            .iter()
            .find(|l| l.protocol == "aws-http")
            .unwrap();
        assert!(crate::util::tls_enabled(&aws.tls), "{}", aws.tls);
        let native = c.listeners.iter().find(|l| l.protocol == "lumen").unwrap();
        assert!(native.bind.starts_with("127.0.0.1:"), "{}", native.bind);
    }
    #[test]
    fn parse_flush_bytes_and_max_connections() {
        let c = parse("flush_bytes=4096\nmax_connections=8\n");
        assert_eq!(c.flush_bytes, 4096);
        assert_eq!(c.max_connections, 8);
    }
    #[test]
    fn validate_rejects_change_me_and_public_native() {
        let mut c = parse(
            "admin_token=\"CHANGE_ME_ADMIN\"\n[[listeners]]\nname=\"k\"\nbind=\"127.0.0.1:9093\"\nprotocol=\"kafka\"\nauth=\"sasl\"\n[sasl_users]\nalice=\"pw\"\n",
        );
        assert!(validate(&c).unwrap_err().contains("CHANGE_ME"));
        c = parse(
            "[[listeners]]\nname=\"native\"\nbind=\"0.0.0.0:9092\"\nprotocol=\"lumen\"\nauth=\"none\"\n",
        );
        assert!(validate(&c).unwrap_err().contains("loopback"));
        c.listeners[0].bind = "127.0.0.1:9092".into();
        assert!(validate(&c).is_ok());
        let staging = parse(
            &std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/config.staging.toml"))
                .unwrap(),
        );
        assert!(validate(&staging).unwrap_err().contains("CHANGE_ME"));
    }
    #[test]
    fn auth_mtls_requires_tls_and_client_ca() {
        let mut c = parse(
            "[[listeners]]\nname=\"k\"\nbind=\"127.0.0.1:9093\"\nprotocol=\"kafka\"\ntls=\"off\"\nauth=\"mtls\"\n",
        );
        assert!(validate(&c).unwrap_err().contains("auth=mtls"));
        c.listeners[0].tls = "tls".into();
        assert!(validate(&c).unwrap_err().contains("client_ca"));
        c.listeners[0].client_ca = "ca.crt".into();
        c.listeners[0].cert = "server.crt".into();
        c.listeners[0].key = "server.key".into();
        assert!(validate(&c).is_ok());
        c.listeners[0].tls = "on".into();
        assert!(validate(&c).is_ok());
    }
    #[test]
    fn empty_admin_token_forces_loopback() {
        let mut c =
            parse("[[listeners]]\nname=\"admin\"\nbind=\"0.0.0.0:9090\"\nprotocol=\"http\"\n");
        let notes = restrict_admin_bind(&mut c);
        assert_eq!(c.listeners[0].bind, "127.0.0.1:9090");
        assert!(!notes.is_empty());
    }
}
