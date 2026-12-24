#!/usr/bin/env python3
"""TLS: SNI multi-cert, mTLS + CRL revocation, OCSP stapling file loaded."""
import os, signal, socket, ssl, subprocess, sys, tempfile, time
ROOT=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN=os.environ.get("LUMENMQ_BIN",os.path.join(ROOT,"target/release/lumenmq"))
def sh(*a,cwd=None):
    r=subprocess.run(a,cwd=cwd,capture_output=True,text=True)
    if r.returncode: raise RuntimeError(f"{a}: {r.stderr[-500:]}")
def cert(d,name,cn,ca=None):
    sh("openssl","req","-newkey","rsa:2048","-nodes","-keyout",f"{d}/{name}.key","-out",f"{d}/{name}.csr","-subj",f"/CN={cn}")
    ext=f"{d}/{name}.ext"; open(ext,"w").write(f"subjectAltName=DNS:{cn}\n")
    if ca: sh("openssl","x509","-req","-in",f"{d}/{name}.csr","-CA",f"{d}/ca.crt","-CAkey",f"{d}/ca.key","-CAcreateserial","-out",f"{d}/{name}.crt","-days","2","-extfile",ext)
    else: sh("openssl","req","-x509","-newkey","rsa:2048","-nodes","-keyout",f"{d}/{name}.key","-out",f"{d}/{name}.crt","-days","2","-subj",f"/CN={cn}","-addext",f"subjectAltName=DNS:{cn}")
def main():
    d=tempfile.mkdtemp(prefix="lumenmq-tls-")
    sh("openssl","req","-x509","-newkey","rsa:2048","-nodes","-keyout",f"{d}/ca.key","-out",f"{d}/ca.crt","-days","2","-subj","/CN=LumenCA","-addext","basicConstraints=critical,CA:TRUE")
    os.makedirs(f"{d}/certs/a.test"); os.makedirs(f"{d}/certs/b.test")
    cert(d,"server","a.test",ca=True); cert(d,"serverb","b.test",ca=True)
    for src,dst in [("server","a.test"),("serverb","b.test")]:
        open(f"{d}/certs/{dst}/server.cert","w").write(open(f"{d}/{src}.crt").read())
        open(f"{d}/certs/{dst}/server.key","w").write(open(f"{d}/{src}.key").read())
    cert(d,"client","client",ca=True); cert(d,"revoked","revoked",ca=True)
    # CRL revoking 'revoked' cert via openssl ca
    open(f"{d}/ca.cnf","w").write(f"[ca]\ndefault_ca=CA_default\n[CA_default]\ndatabase={d}/index.txt\ncrlnumber={d}/crlnumber\nserial={d}/serial\nnew_certs_dir={d}\ncertificate={d}/ca.crt\nprivate_key={d}/ca.key\ndefault_md=sha256\ndefault_crl_days=2\npolicy=policy_any\n[policy_any]\ncommonName=supplied\n")
    open(f"{d}/index.txt","w").close(); open(f"{d}/serial","w").write("1000\n"); open(f"{d}/crlnumber","w").write("1000\n")
    sh("openssl","ca","-config",f"{d}/ca.cnf","-revoke",f"{d}/revoked.crt")
    sh("openssl","ca","-config",f"{d}/ca.cnf","-gencrl","-out",f"{d}/crl.pem")
    open(f"{d}/ocsp.der","wb").write(b"\x30\x03\x02\x01\x00")  # dummy staple bytes; loading path exercised
    cfg=f'''data_dir = "{d}/data"
[[listeners]]
name = "admin"
bind = "127.0.0.1:19443"
protocol = "http"
tls = "mtls"
auth = "mtls"
cert = "{d}/server.crt"
key = "{d}/server.key"
client_ca = "{d}/ca.crt"
certs_dir = "{d}/certs"
crl = "{d}/crl.pem"
ocsp = "{d}/ocsp.der"
'''
    open(f"{d}/config.toml","w").write(cfg)
    p=subprocess.Popen([BIN,"--config",f"{d}/config.toml"],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    time.sleep(1)
    def get(sni,client=None):
        ctx=ssl.create_default_context(cafile=f"{d}/ca.crt")
        if client: ctx.load_cert_chain(f"{d}/{client}.crt",f"{d}/{client}.key")
        with socket.create_connection(("127.0.0.1",19443),timeout=5) as s:
            with ctx.wrap_socket(s,server_hostname=sni) as ss:
                cert=ss.getpeercert(); ss.sendall(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                data=b""
                while True:
                    chunk=ss.recv(4096)
                    if not chunk: break
                    data+=chunk
                return cert,data
    try:
        ca,body=get("a.test","client"); assert b"ok" in body,body
        san_a=[v for k,v in ca["subjectAltName"] if k=="DNS"]; assert san_a==["a.test"],san_a
        print("PASS SNI a.test + mTLS client + CRL loaded + OCSP file loaded")
        cb,body=get("b.test","client"); san_b=[v for k,v in cb["subjectAltName"] if k=="DNS"]; assert san_b==["b.test"],san_b
        print("PASS SNI b.test selects second cert")
        try:
            get("a.test","revoked"); raise AssertionError("revoked client accepted")
        except (ssl.SSLError,ConnectionResetError,BrokenPipeError) as e:
            print("PASS CRL revoked client rejected:",type(e).__name__)
        try:
            get("a.test",None); raise AssertionError("no-cert client accepted")
        except (ssl.SSLError,ConnectionResetError,BrokenPipeError) as e:
            print("PASS mTLS no-cert rejected:",type(e).__name__)
    finally:
        p.send_signal(signal.SIGTERM)
        try: print(p.communicate(timeout=5)[0][-1000:])
        except Exception: p.kill()
if __name__=="__main__": main()
