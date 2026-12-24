#![allow(
    clippy::type_complexity,
    clippy::field_reassign_with_default,
    deprecated
)]
pub mod broker;
pub mod config;
pub mod http_aws;
pub mod kafka;
pub mod native;
pub mod obs;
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
#[cfg(unix)]
extern "C" fn on_sighup(_sig: i32) {
    RELOAD.store(true, Ordering::SeqCst);
}
pub fn install_sighup() {
    #[cfg(unix)]
    // SAFETY: handler only sets an AtomicBool (async-signal-safe).
    unsafe {
        libc_signal(1, on_sighup as *const () as usize);
    }
}
#[cfg(unix)]
unsafe fn libc_signal(sig: i32, handler: usize) {
    extern "C" {
        fn signal(signum: i32, handler: usize) -> usize;
    }
    // SAFETY: registering a plain fn pointer as SIGHUP handler.
    unsafe {
        signal(sig, handler);
    }
}

fn handle_listener_conn(broker: Arc<Broker>, listener: Listener, stream: std::net::TcpStream) {
    broker
        .metrics
        .connections_active
        .fetch_add(1, Ordering::Relaxed);
    broker
        .metrics
        .connections_accepted
        .fetch_add(1, Ordering::Relaxed);
    let _ = stream.set_nodelay(true);
    let host = listener
        .bind
        .split(':')
        .next()
        .unwrap_or("127.0.0.1")
        .to_string();
    let port: i32 = listener
        .bind
        .rsplit(':')
        .next()
        .and_then(|p| p.parse().ok())
        .unwrap_or(9092);
    let advertise_host = if host == "0.0.0.0" {
        "127.0.0.1".to_string()
    } else {
        host
    };
    // TLS wrap
    let mut conn: tls::Conn = if listener.tls == "tls" || listener.tls == "mtls" {
        #[cfg(feature = "full")]
        {
            let alpn: &[&[u8]] = match listener.protocol.as_str() {
                "kafka" => &[b"kafka"],
                "aws-http" | "http" => &[b"http/1.1"],
                _ => &[b"lumenmq/1"],
            };
            let ca = if listener.tls == "mtls" {
                listener.client_ca.as_str()
            } else {
                ""
            };
            match tls::server_config(&listener.cert, &listener.key, ca, alpn)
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
    let https = listener.tls != "off";
    match listener.protocol.as_str() {
        "kafka" => {
            let _ = kafka::handle_conn(&broker, &mut conn, &advertise_host, port);
        }
        "aws-http" | "http" => {
            if let Ok(Some(req)) = http_aws::read_http(&mut conn) {
                let (status, ct, body) = if listener.protocol == "http" {
                    http_aws::handle_admin(&broker, &req)
                } else {
                    http_aws::handle_aws(&broker, &req, &listener.auth, &listener.bind)
                };
                let _ = http_aws::write_http(&mut conn, status, ct, &body, https);
            }
        }
        _ => {
            let _ = native::handle_conn(&broker, &mut conn);
        }
    }
    let _ = conn.flush();
    broker
        .metrics
        .connections_active
        .fetch_sub(1, Ordering::Relaxed);
}

pub fn serve(cfg: Config) -> std::io::Result<Arc<Broker>> {
    obs::init_log();
    install_sighup();
    let broker = Broker::open(cfg.clone())?;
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
        let b = broker.clone();
        std::thread::spawn(move || {
            for stream in tcp.incoming() {
                match stream {
                    Ok(s) => {
                        let (bb, ll) = (b.clone(), listener.clone());
                        std::thread::spawn(move || handle_listener_conn(bb, ll, s));
                    }
                    Err(e) => log("warn", "net", &format!("accept error: {e}"), ""),
                }
            }
        });
    }
    // Flush thread (group commit) + GC thread.
    {
        let b = broker.clone();
        let interval = cfg.flush_interval_ms.max(10);
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_millis(interval));
            b.flush_all();
            if RELOAD.swap(false, Ordering::SeqCst) {
                log(
                    "info",
                    "tls",
                    "SIGHUP: certs/config reload on next connection (Arc swap per accept)",
                    "",
                );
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
    Ok(broker)
}
