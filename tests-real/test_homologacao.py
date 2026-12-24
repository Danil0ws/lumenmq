#!/usr/bin/env python3
"""Homologation checks: staging bind/auth, SASL gate, advertise, MD5, SIGHUP, SIGTERM."""
import hashlib, os, signal, socket, struct, subprocess, sys, tempfile, time, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.environ.get("LUMENMQ_BIN", os.path.join(ROOT, "target/release/lumenmq"))
results = []

def check(name, fn):
    try:
        fn(); results.append((name, "PASS", "")); print(f"PASS {name}")
    except Exception as e:
        results.append((name, "FAIL", repr(e))); print(f"FAIL {name}: {e!r}")

def write_cfg(path, body):
    with open(path, "w") as f:
        f.write(body)

def start(cfg, admin):
    p = subprocess.Popen([BIN, "--config", cfg], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(80):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{admin}/readyz", timeout=1)
            return p
        except Exception:
            if p.poll() is not None:
                raise RuntimeError("broker died: " + p.stdout.read())
            time.sleep(0.1)
    raise RuntimeError("broker did not become ready")

def stop(p):
    p.send_signal(signal.SIGTERM)
    try:
        out, _ = p.communicate(timeout=5)
    except Exception:
        p.kill(); out, _ = p.communicate()
    return p.returncode, out

def kafka_rpc(sock, api, version, corr, body):
    hdr = struct.pack(">hhi", api, version, corr) + struct.pack(">h", 5) + b"homol"
    frame = hdr + body
    sock.sendall(struct.pack(">i", len(frame)) + frame)
    n = struct.unpack(">i", sock.recv(4))[0]
    buf = b""
    while len(buf) < n:
        buf += sock.recv(n - len(buf))
    return buf

def kafka_plain(port, user, password):
    s = socket.create_connection(("127.0.0.1", port), timeout=3)
    try:
        mech = b"PLAIN"
        kafka_rpc(s, 17, 0, 1, struct.pack(">h", len(mech)) + mech)
        payload = b"\0" + user.encode() + b"\0" + password.encode()
        resp = kafka_rpc(s, 36, 0, 2, struct.pack(">i", len(payload)) + payload)
        return struct.unpack(">h", resp[4:6])[0]
    finally:
        s.close()

def main():
    d = tempfile.mkdtemp(prefix="lumenmq-homolog-")
    kafka, aws, admin = 19993, 19943, 19990

    def staging_files():
        staging = open(os.path.join(ROOT, "config.staging.toml")).read()
        assert "0.0.0.0" in staging and 'auth = "sasl"' in staging and 'auth = "sigv4"' in staging
        assert 'tls = "on"' in staging or 'tls = "tls"' in staging or 'tls = "mtls"' in staging
        assert 'bind = "127.0.0.1:9092"' in staging
        local = open(os.path.join(ROOT, "config.toml")).read()
        assert "127.0.0.1" in local
        for rel in ("Dockerfile", "packaging/lumenmq.service"):
            assert os.path.isfile(os.path.join(ROOT, rel)), rel
    check("staging config and packaging files", staging_files)

    def empty_sasl_refuses_start():
        cfg = os.path.join(d, "empty.toml")
        write_cfg(cfg, f'''data_dir = "{d}/empty-data"
[[listeners]]
name = "kafka"
bind = "127.0.0.1:{kafka}"
protocol = "kafka"
auth = "sasl"
''')
        p = subprocess.Popen([BIN, "--config", cfg], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        out, _ = p.communicate(timeout=5)
        assert p.returncode != 0, out
        assert "sasl_users" in out, out
    check("empty sasl_users refuses start", empty_sasl_refuses_start)

    cfg = os.path.join(d, "config.toml")
    write_cfg(cfg, f'''data_dir = "{d}/data"
advertised_host = "127.0.0.1"
region = "us-east-1"
[[listeners]]
name = "kafka"
bind = "0.0.0.0:{kafka}"
protocol = "kafka"
auth = "sasl"
[[listeners]]
name = "aws"
bind = "0.0.0.0:{aws}"
protocol = "aws-http"
auth = "sigv4"
[[listeners]]
name = "admin"
bind = "127.0.0.1:{admin}"
protocol = "http"
[sasl_users]
alice = "one"
[access_keys]
AKIDTEST = "testsecret123"
''')
    proc = start(cfg, admin)
    try:
        def probes():
            health = urllib.request.urlopen(f"http://127.0.0.1:{admin}/healthz", timeout=2).read()
            ready = urllib.request.urlopen(f"http://127.0.0.1:{admin}/readyz", timeout=2).read()
            assert b"ok" in health and b"ready" in ready
        check("healthz and readyz after bind", probes)

        def sasl_required():
            from kafka import KafkaProducer
            s = socket.create_connection(("127.0.0.1", kafka), timeout=3)
            try:
                meta = kafka_rpc(s, 3, 0, 1, struct.pack(">i", 0))
                assert struct.pack(">h", 58) in meta, meta
            finally:
                s.close()
            try:
                pr = KafkaProducer(
                    bootstrap_servers=f"127.0.0.1:{kafka}",
                    retries=0,
                    request_timeout_ms=4000,
                    max_block_ms=4000,
                )
                pr.send("blocked", value=b"no").get(timeout=4)
                pr.close()
                raise AssertionError("unauthenticated produce accepted")
            except Exception as e:
                assert "AssertionError" not in repr(e)
            pr = KafkaProducer(
                bootstrap_servers=f"127.0.0.1:{kafka}",
                security_protocol="SASL_PLAINTEXT",
                sasl_mechanism="PLAIN",
                sasl_plain_username="alice",
                sasl_plain_password="one",
            )
            md = pr.send("open", value=b"ok").get(timeout=10)
            pr.close()
            assert md.topic == "open"
        check("kafka SASL required then PLAIN accepted", sasl_required)

        def advertise_and_md5():
            import boto3
            sqs = boto3.client(
                "sqs",
                endpoint_url=f"http://127.0.0.1:{aws}",
                region_name="us-east-1",
                aws_access_key_id="AKIDTEST",
                aws_secret_access_key="testsecret123",
            )
            url = sqs.create_queue(QueueName="homolog-q")["QueueUrl"]
            assert "127.0.0.1" in url, url
            assert "0.0.0.0" not in url, url
            body = "hello-sqs"
            sent = sqs.send_message(QueueUrl=url, MessageBody=body)
            expect = hashlib.md5(body.encode()).hexdigest()
            assert sent["MD5OfMessageBody"] == expect, sent
            msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1, WaitTimeSeconds=2).get("Messages", [])
            assert msgs and msgs[0]["MD5OfBody"] == expect, msgs
        check("SQS advertised QueueUrl and real MD5", advertise_and_md5)

        def sighup_reloads_sasl():
            write_cfg(cfg, f'''data_dir = "{d}/data"
advertised_host = "127.0.0.1"
region = "us-east-1"
[[listeners]]
name = "kafka"
bind = "0.0.0.0:{kafka}"
protocol = "kafka"
auth = "sasl"
[[listeners]]
name = "aws"
bind = "0.0.0.0:{aws}"
protocol = "aws-http"
auth = "sigv4"
[[listeners]]
name = "admin"
bind = "127.0.0.1:{admin}"
protocol = "http"
[sasl_users]
alice = "two"
[access_keys]
AKIDTEST = "testsecret123"
''')
            proc.send_signal(signal.SIGHUP)
            time.sleep(0.5)
            assert kafka_plain(kafka, "alice", "one") == 58
            assert kafka_plain(kafka, "alice", "two") == 0
        check("SIGHUP reloads SASL users", sighup_reloads_sasl)
    finally:
        code, out = stop(proc)
        if os.environ.get("VERBOSE"):
            print(out[-2000:])

    def sigterm_flushes_and_exits():
        assert code == 0, (code, out)
        assert "flushing durable state" in out, out
        proc2 = start(cfg, admin)
        try:
            import boto3
            sqs = boto3.client(
                "sqs",
                endpoint_url=f"http://127.0.0.1:{aws}",
                region_name="us-east-1",
                aws_access_key_id="AKIDTEST",
                aws_secret_access_key="testsecret123",
            )
            url = sqs.get_queue_url(QueueName="homolog-q")["QueueUrl"]
            # message may already have been received; queue must still exist after clean stop
            assert "homolog-q" in url
        finally:
            stop(proc2)
    check("SIGTERM flush and clean exit", sigterm_flushes_and_exits)

    failed = [r for r in results if r[1] == "FAIL"]
    print(f"\n{len(results)-len(failed)}/{len(results)} homologation checks passed")
    sys.exit(1 if failed else 0)

if __name__ == "__main__":
    main()
