#![allow(
    clippy::type_complexity,
    clippy::field_reassign_with_default,
    deprecated
)]
pub mod broker;
pub mod codec;
pub mod config;
pub mod http_aws;
pub mod kafka;
pub mod native;
pub mod obs;
pub mod raft;
pub mod scram;
pub mod sigv4;
pub mod storage;
pub mod tls;
pub mod util;

use broker::Broker;
use config::{Config, Listener};
use obs::log;
use std::io::Write;
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub static RELOAD: AtomicBool = AtomicBool::new(false);
pub static SHUTDOWN: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
extern "C" fn on_sighup(_sig: i32) {
    RELOAD.store(true, Ordering::SeqCst);
}
#[cfg(unix)]
extern "C" fn on_sigterm(_sig: i32) {
    SHUTDOWN.store(true, Ordering::SeqCst);
}
pub fn install_signals() {
    #[cfg(unix)]
    // SAFETY: handlers only set AtomicBool flags (async-signal-safe).
    unsafe {
        libc_signal(1, on_sighup as *const () as usize);
        libc_signal(15, on_sigterm as *const () as usize);
        libc_signal(2, on_sigterm as *const () as usize);
    }
}
#[cfg(unix)]
unsafe fn libc_signal(sig: i32, handler: usize) {
    extern "C" {
        fn signal(signum: i32, handler: usize) -> usize;
    }
    // SAFETY: registering a plain fn pointer as a signal handler.
    unsafe {
        signal(sig, handler);
    }
}

fn advertised_endpoint(broker: &Broker, listener: &Listener) -> (String, i32) {
    let live = broker.live_cfg();
    let current = live
        .listeners
        .iter()
        .find(|l| l.name == listener.name)
        .cloned()
        .unwrap_or_else(|| listener.clone());
    util::advertised_host(&current.bind, &current.advertise, &live.advertised_host)
}

fn handle_listener_conn(broker: Arc<Broker>, listener: Listener, stream: std::net::TcpStream) {
    broker
        .metrics
        .connections_accepted
        .fetch_add(1, Ordering::Relaxed);
    let _ = stream.set_nodelay(true);
    let (advertise_host, port) = advertised_endpoint(&broker, &listener);
    // TLS wrap
    let mut conn: tls::Conn =
        if util::tls_enabled(&listener.tls) || util::mtls_required(&listener.tls, &listener.auth) {
            #[cfg(feature = "full")]
            {
                let alpn: &[&[u8]] = match listener.protocol.as_str() {
                    "kafka" => &[b"kafka"],
                    "aws-http" | "http" => &[b"http/1.1"],
                    _ => &[b"lumenmq/1"],
                };
                let ca = if util::mtls_required(&listener.tls, &listener.auth) {
                    listener.client_ca.as_str()
                } else {
                    ""
                };
                match tls::server_config_ex(
                    &listener.cert,
                    &listener.key,
                    ca,
                    alpn,
                    &listener.certs_dir,
                    &listener.crl,
                    &listener.ocsp,
                )
                .and_then(|cfg| tls::accept_tls(stream, cfg))
                {
                    Ok(c) => c,
                    Err(e) => {
                        broker
                            .metrics
                            .tls_handshake_errors
                            .fetch_add(1, Ordering::Relaxed);
                        log(
                            "warn",
                            "tls",
                            &format!("handshake failed on {}: {e}", listener.name),
                            "",
                        );
                        broker
                            .metrics
                            .connections_active
                            .fetch_sub(1, Ordering::Relaxed);
                        return;
                    }
                }
            }
            #[cfg(not(feature = "full"))]
            {
                log("error", "tls", "tls listener requires full feature", "");
                broker
                    .metrics
                    .connections_active
                    .fetch_sub(1, Ordering::Relaxed);
                return;
            }
        } else {
            tls::Conn::Plain(stream)
        };
    let https =
        util::tls_enabled(&listener.tls) || util::mtls_required(&listener.tls, &listener.auth);
    match listener.protocol.as_str() {
        "kafka" => {
            let require_sasl = listener.auth == "sasl";
            let mtls_principal = conn.peer_principal().unwrap_or_default();
            let _ = kafka::handle_conn(
                &broker,
                &mut conn,
                &advertise_host,
                port,
                require_sasl,
                &mtls_principal,
            );
        }
        "aws-http" | "http" => {
            if let Ok(Some(req)) = http_aws::read_http(&mut conn) {
                let (status, ct, body) = if listener.protocol == "http" {
                    http_aws::handle_admin(&broker, &req)
                } else {
                    let hostport = format!("{advertise_host}:{port}");
                    http_aws::handle_aws(&broker, &req, &listener.auth, &hostport, https)
                };
                let _ = http_aws::write_http(&mut conn, status, ct, &body, https);
            }
        }
        _ => {
            let fd = conn.raw_fd();
            let _ = native::handle_conn_fd(&broker, &mut conn, fd);
        }
    }
    let _ = conn.flush();
    broker
        .metrics
        .connections_active
        .fetch_sub(1, Ordering::Relaxed);
}

pub fn serve(mut cfg: Config) -> std::io::Result<Arc<Broker>> {
    obs::init_log();
    if !cfg.log_level.is_empty() {
        obs::set_log_level(&cfg.log_level);
    }
    install_signals();
    config::validate(&cfg).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    for note in config::restrict_admin_bind(&mut cfg) {
        log("warn", "config", &note, "");
    }
    let broker = Broker::open(cfg.clone())?;
    let mut bound = Vec::new();
    for listener in cfg.listeners.clone() {
        let tcp = TcpListener::bind(&listener.bind)?;
        log(
            "info",
            "net",
            &format!(
                "listener {} {} {} tls={} auth={}",
                listener.name, listener.bind, listener.protocol, listener.tls, listener.auth
            ),
            "",
        );
        bound.push((listener, tcp));
    }
    broker.mark_ready();
    for (listener, tcp) in bound {
        let b = broker.clone();
        let name = listener.name.clone();
        std::thread::spawn(move || {
            for stream in tcp.incoming() {
                match stream {
                    Ok(s) => {
                        let max = b.live_cfg().max_connections.max(1) as u64;
                        let prev = b.metrics.connections_active.fetch_add(1, Ordering::Relaxed);
                        if prev >= max {
                            b.metrics.connections_active.fetch_sub(1, Ordering::Relaxed);
                            log(
                                "warn",
                                "net",
                                &format!(
                                    "listener {name} refused connection: max_connections={max}"
                                ),
                                "",
                            );
                            drop(s);
                            continue;
                        }
                        let current = b.listener_named(&name).unwrap_or_else(|| listener.clone());
                        let (bb, ll) = (b.clone(), current);
                        std::thread::spawn(move || handle_listener_conn(bb, ll, s));
                    }
                    Err(e) => log("warn", "net", &format!("accept error: {e}"), ""),
                }
            }
        });
    }
    // Flush thread (group commit) + SIGHUP reload + SIGTERM drain.
    {
        let b = broker.clone();
        let interval = cfg.flush_interval_ms.max(10);
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_millis(interval));
            b.flush_all();
            if RELOAD.swap(false, Ordering::SeqCst) {
                match b.reload_from_disk() {
                    Ok(notes) => {
                        log(
                            "info",
                            "config",
                            "SIGHUP: reloaded sasl_users, access_keys, admin_token, advertised_host, log_level, flush_bytes, max_connections, listener auth/certs/advertise",
                            "",
                        );
                        for n in notes {
                            log("warn", "config", &n, "");
                        }
                    }
                    Err(e) => log("warn", "config", &format!("SIGHUP reload failed: {e}"), ""),
                }
            }
            if SHUTDOWN.load(Ordering::SeqCst) {
                b.begin_shutdown();
            }
        });
    }
    {
        let b = broker.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(60));
            b.gc_all();
        });
    }
    // Group coordinator: expire members silent > 30s.
    {
        let b = broker.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(5));
            let now = util::now_ms();
            for g in b.groups.lock().unwrap().values_mut() {
                let before = g.members.len();
                g.members.retain(|_, m| now - m.last_seen < 30_000);
                if g.members.len() != before {
                    g.generation += 1;
                }
            }
        });
    }
    // OTLP/HTTP exporter (if configured): drain span queue every 5s.
    if !cfg.otlp_endpoint.is_empty() {
        let b = broker.clone();
        let ep = cfg.otlp_endpoint.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(5));
            let spans: Vec<String> = {
                let mut q = b.spans.lock().unwrap();
                std::mem::take(&mut *q)
            };
            if spans.is_empty() {
                continue;
            }
            let body = format!("{{\"resourceSpans\":[{{\"resource\":{{\"attributes\":[{{\"key\":\"service.name\",\"value\":{{\"stringValue\":\"lumenmq\"}}}}]}},\"scopeSpans\":[{{\"scope\":{{\"name\":\"lumenmq\"}},\"spans\":[{}]}}]}}]}}", spans.join(","));
            let _ = tls::http_post(&ep, "application/json", body.as_bytes());
        });
    }
    // Raft subset: election + heartbeat among raft_peers (native protocol).
    if !cfg.raft_peers.is_empty() {
        let b = broker.clone();
        std::thread::spawn(move || crate::raft::run(b));
    }
    Ok(broker)
}

pub fn wait_for_shutdown(broker: &Broker) {
    while !SHUTDOWN.load(Ordering::SeqCst) {
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    if !broker.shutting_down.load(Ordering::SeqCst) {
        broker.begin_shutdown();
    }
}
