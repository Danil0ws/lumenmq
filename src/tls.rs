//! TLS/mTLS via rustls (full feature). Minimal builds reject tls/mtls listeners.
use std::io::{self, Read, Write};
use std::net::TcpStream;
#[cfg(feature = "full")]
use std::sync::Arc;

pub enum Conn {
    Plain(TcpStream),
    #[cfg(feature = "full")]
    Tls(Box<rustls::StreamOwned<rustls::ServerConnection, TcpStream>>),
}
impl Read for Conn {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Conn::Plain(s) => s.read(buf),
            #[cfg(feature = "full")]
            Conn::Tls(s) => s.read(buf),
        }
    }
}
impl Write for Conn {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Conn::Plain(s) => s.write(buf),
            #[cfg(feature = "full")]
            Conn::Tls(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Conn::Plain(s) => s.flush(),
            #[cfg(feature = "full")]
            Conn::Tls(s) => s.flush(),
        }
    }
}
impl Conn {
    pub fn raw_fd(&self) -> Option<i32> {
        match self {
            Conn::Plain(s) => {
                use std::os::unix::io::AsRawFd;
                Some(s.as_raw_fd())
            }
            #[cfg(feature = "full")]
            Conn::Tls(_) => None,
        }
    }
}

#[cfg(feature = "full")]
pub fn server_config(
    cert_path: &str,
    key_path: &str,
    client_ca: &str,
    alpn: &[&[u8]],
) -> io::Result<Arc<rustls::ServerConfig>> {
    server_config_ex(cert_path, key_path, client_ca, alpn, "", "", "")
}
#[cfg(feature = "full")]
pub fn server_config_ex(
    cert_path: &str,
    key_path: &str,
    client_ca: &str,
    alpn: &[&[u8]],
    certs_dir: &str,
    crl_path: &str,
    ocsp_path: &str,
) -> io::Result<Arc<rustls::ServerConfig>> {
    let certs: Vec<_> =
        rustls_pemfile::certs(&mut io::BufReader::new(std::fs::File::open(cert_path)?))
            .collect::<Result<_, _>>()
            .map_err(io::Error::other)?;
    let key = rustls_pemfile::private_key(&mut io::BufReader::new(std::fs::File::open(key_path)?))
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no private key"))?;
    let ocsp = if ocsp_path.is_empty() {
        None
    } else {
        Some(std::fs::read(ocsp_path)?)
    };
    let signing = rustls::crypto::ring::sign::any_supported_type(&key).map_err(io::Error::other)?;
    let mut certified = rustls::sign::CertifiedKey::new(certs, signing);
    certified.ocsp = ocsp;
    let certified = Arc::new(certified);
    // SNI multi-cert: certs_dir/<hostname>/{server.cert,server.key} (+ optional ocsp.der)
    let resolver: Arc<dyn rustls::server::ResolvesServerCert> = if certs_dir.is_empty() {
        Arc::new(SniResolver {
            fallback: certified.clone(),
            by_name: Default::default(),
        })
    } else {
        let mut r = SniResolver {
            fallback: certified.clone(),
            by_name: Default::default(),
        };
        if let Ok(rd) = std::fs::read_dir(certs_dir) {
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let cp = e.path().join("server.cert");
                let kp = e.path().join("server.key");
                if let (Ok(cf), Ok(kf)) = (std::fs::File::open(&cp), std::fs::File::open(&kp)) {
                    let cs: Vec<_> = rustls_pemfile::certs(&mut io::BufReader::new(cf))
                        .filter_map(|c| c.ok())
                        .collect();
                    if let Ok(Some(k)) = rustls_pemfile::private_key(&mut io::BufReader::new(kf)) {
                        if let Ok(sk) = rustls::crypto::ring::sign::any_supported_type(&k) {
                            let mut ck = rustls::sign::CertifiedKey::new(cs, sk);
                            ck.ocsp = std::fs::read(e.path().join("ocsp.der")).ok();
                            r.by_name.insert(name.to_lowercase(), Arc::new(ck));
                        }
                    }
                }
            }
        }
        Arc::new(r)
    };
    let builder = rustls::ServerConfig::builder();
    let mut cfg = if client_ca.is_empty() {
        builder.with_no_client_auth().with_cert_resolver(resolver)
    } else {
        let mut roots = rustls::RootCertStore::empty();
        for c in rustls_pemfile::certs(&mut io::BufReader::new(std::fs::File::open(client_ca)?)) {
            roots
                .add(c.map_err(io::Error::other)?)
                .map_err(io::Error::other)?;
        }
        let mut vb = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots));
        if !crl_path.is_empty() {
            let crls: Vec<_> =
                rustls_pemfile::crls(&mut io::BufReader::new(std::fs::File::open(crl_path)?))
                    .collect::<Result<_, _>>()
                    .map_err(io::Error::other)?;
            vb = vb.with_crls(crls);
        }
        let verifier = vb.build().map_err(io::Error::other)?;
        builder
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(resolver)
    };
    cfg.alpn_protocols = alpn.iter().map(|a| a.to_vec()).collect();
    Ok(Arc::new(cfg))
}
#[cfg(feature = "full")]
#[derive(Debug)]
struct SniResolver {
    fallback: Arc<rustls::sign::CertifiedKey>,
    by_name: std::collections::HashMap<String, Arc<rustls::sign::CertifiedKey>>,
}
#[cfg(feature = "full")]
impl rustls::server::ResolvesServerCert for SniResolver {
    fn resolve(
        &self,
        hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        hello
            .server_name()
            .and_then(|n| self.by_name.get(&n.to_lowercase()).cloned())
            .or_else(|| Some(self.fallback.clone()))
    }
}
#[cfg(feature = "full")]
pub fn accept_tls(stream: TcpStream, cfg: Arc<rustls::ServerConfig>) -> io::Result<Conn> {
    let conn = rustls::ServerConnection::new(cfg).map_err(io::Error::other)?;
    let mut tls = rustls::StreamOwned::new(conn, stream);
    // Force handshake now so mTLS rejection happens before protocol parse (R10).
    tls.flush()?;
    let mut probe = [0u8; 0];
    let _ = tls.read(&mut probe);
    Ok(Conn::Tls(Box::new(tls)))
}
#[cfg(not(feature = "full"))]
pub fn accept_tls(_s: TcpStream, _c: ()) -> io::Result<Conn> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "TLS requires full feature",
    ))
}

/// Outbound HTTPS POST (SNS delivery / OTLP) using rustls + webpki-roots. http:// uses plain TCP.
pub fn http_post(url: &str, content_type: &str, body: &[u8]) -> io::Result<u16> {
    let (https, rest) = if let Some(r) = url.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "bad url"));
    };
    let (hostport, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let host = hostport.split(':').next().unwrap_or(hostport);
    let port: u16 = hostport
        .split(':')
        .nth(1)
        .and_then(|p| p.parse().ok())
        .unwrap_or(if https { 443 } else { 80 });
    let req = format!("POST {path} HTTP/1.1\r\nHost: {hostport}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
    let stream = TcpStream::connect((host, port))?;
    let mut resp = String::new();
    if https {
        #[cfg(feature = "full")]
        {
            let roots = rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            let cfg = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let name = rustls::pki_types::ServerName::try_from(host.to_string())
                .map_err(io::Error::other)?;
            let conn =
                rustls::ClientConnection::new(Arc::new(cfg), name).map_err(io::Error::other)?;
            let mut tls = rustls::StreamOwned::new(conn, stream);
            tls.write_all(req.as_bytes())?;
            tls.write_all(body)?;
            tls.flush()?;
            let _ = tls.read_to_string(&mut resp);
        }
        #[cfg(not(feature = "full"))]
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "https requires full feature",
        ));
    } else {
        let mut s = stream;
        s.write_all(req.as_bytes())?;
        s.write_all(body)?;
        s.flush()?;
        let _ = s.read_to_string(&mut resp);
    }
    Ok(resp
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0))
}
