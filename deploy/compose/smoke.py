#!/usr/bin/env python3
"""Smoke the Compose stack: admin health, Kafka SASL, SQS CreateQueue."""
import hashlib
import hmac
import json
import os
import socket
import struct
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

ADMIN = os.environ.get("LUMENMQ_ADMIN", "http://127.0.0.1:19090")
TOKEN = os.environ.get("LUMENMQ_ADMIN_TOKEN", "compose-admin-token")
KAFKA = os.environ.get("LUMENMQ_KAFKA", "127.0.0.1:19093")
AWS = os.environ.get("LUMENMQ_AWS", "http://127.0.0.1:18443")
AKID = os.environ.get("LUMENMQ_AKID", "AKIDCOMPOSE")
SECRET = os.environ.get("LUMENMQ_SECRET", "compose-aws-secret")
SASL_USER = os.environ.get("LUMENMQ_SASL_USER", "lumen")
SASL_PASS = os.environ.get("LUMENMQ_SASL_PASS", "compose-sasl-secret")


def wait_health():
    deadline = time.time() + 40
    last = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(ADMIN + "/healthz", timeout=2) as r:
                body = r.read().decode()
                if r.status == 200 and "ok" in body:
                    return
                last = f"status={r.status} body={body}"
        except Exception as e:
            last = str(e)
        time.sleep(0.25)
    raise SystemExit(f"healthz did not become ready: {last}")


def check_metrics():
    req = urllib.request.Request(ADMIN + "/metrics")
    try:
        urllib.request.urlopen(req, timeout=2)
        raise SystemExit("metrics accepted a request without X-Admin-Token")
    except urllib.error.HTTPError as e:
        if e.code != 401:
            raise SystemExit(f"metrics without token returned {e.code}")
    req = urllib.request.Request(ADMIN + "/metrics", headers={"X-Admin-Token": TOKEN})
    with urllib.request.urlopen(req, timeout=2) as r:
        if r.status != 200:
            raise SystemExit(f"metrics with token returned {r.status}")


def recvn(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise SystemExit("kafka connection closed")
        buf += chunk
    return buf


def kafka_rpc(sock, api, version, corr, body):
    hdr = struct.pack(">hhi", api, version, corr) + struct.pack(">h", 7) + b"compose"
    frame = hdr + body
    sock.sendall(struct.pack(">i", len(frame)) + frame)
    n = struct.unpack(">i", recvn(sock, 4))[0]
    return recvn(sock, n)


def kafka_smoke():
    host, port = KAFKA.split(":")
    sock = socket.create_connection((host, int(port)), timeout=5)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    try:
        kafka_rpc(sock, 18, 0, 1, b"")
        mech = b"PLAIN"
        hs = kafka_rpc(sock, 17, 0, 2, struct.pack(">h", len(mech)) + mech)
        err = struct.unpack(">h", hs[4:6])[0]
        if err != 0:
            raise SystemExit(f"sasl handshake error {err}")
        payload = b"\0" + SASL_USER.encode() + b"\0" + SASL_PASS.encode()
        resp = kafka_rpc(sock, 36, 0, 3, struct.pack(">i", len(payload)) + payload)
        err = struct.unpack(">h", resp[4:6])[0]
        if err != 0:
            raise SystemExit(f"sasl authenticate error {err}")
    finally:
        sock.close()


def sigv4_headers(method, url, body: bytes):
    from urllib.parse import urlparse

    parsed = urlparse(url)
    host = parsed.netloc
    now = datetime.now(timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()
    signed = "content-type;host;x-amz-date"
    canonical_headers = (
        f"content-type:application/x-www-form-urlencoded\n"
        f"host:{host}\n"
        f"x-amz-date:{amz_date}\n"
    )
    canonical = f"{method}\n/\n\n{canonical_headers}\n{signed}\n{payload_hash}"
    scope = f"{date}/us-east-1/sqs/aws4_request"
    sts = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
        f"{hashlib.sha256(canonical.encode()).hexdigest()}"
    )

    def sign(key, msg):
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k_date = sign(("AWS4" + SECRET).encode(), date)
    k_region = hmac.new(k_date, b"us-east-1", hashlib.sha256).digest()
    k_service = hmac.new(k_region, b"sqs", hashlib.sha256).digest()
    k_signing = hmac.new(k_service, b"aws4_request", hashlib.sha256).digest()
    sig = hmac.new(k_signing, sts.encode(), hashlib.sha256).hexdigest()
    return {
        "Content-Type": "application/x-www-form-urlencoded",
        "Host": host,
        "X-Amz-Date": amz_date,
        "Authorization": (
            f"AWS4-HMAC-SHA256 Credential={AKID}/{scope}, "
            f"SignedHeaders={signed}, Signature={sig}"
        ),
    }


def sqs_smoke():
    body = b"Action=CreateQueue&QueueName=compose-smoke"
    req = urllib.request.Request(
        AWS + "/",
        data=body,
        headers=sigv4_headers("POST", AWS + "/", body),
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as r:
        text = r.read().decode()
        if r.status != 200 or "compose-smoke" not in text:
            raise SystemExit(f"CreateQueue failed: {r.status} {text}")


def main():
    wait_health()
    check_metrics()
    kafka_smoke()
    sqs_smoke()
    dash = os.environ.get("LUMENMQ_DASHBOARD", "http://127.0.0.1:18080")
    last = None
    for _ in range(40):
        try:
            with urllib.request.urlopen(dash + "/", timeout=2) as r:
                page = r.read().decode()
                if r.status == 200 and "LumenMQ 0.3.0" in page and "Playground" in page:
                    break
                last = f"status={r.status}"
        except Exception as e:
            last = str(e)
        time.sleep(0.25)
    else:
        raise SystemExit(f"dashboard did not become ready: {last}")
    with urllib.request.urlopen(dash + "/api/healthz", timeout=5) as r:
        body = r.read().decode()
        if r.status != 200 or "ok" not in body:
            raise SystemExit(f"dashboard health proxy failed: {r.status} {body}")
    playground_smoke(dash)
    print("compose smoke ok")


def play(dash, area, action, params=None):
    payload = json.dumps({"area": area, "action": action, "params": params or {}}).encode()
    req = urllib.request.Request(
        dash + "/api/play",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        data = json.loads(r.read().decode())
    if not data.get("ok"):
        raise SystemExit(f"playground {area}.{action} failed: {data}")
    return data["result"]


def playground_smoke(dash):
    play(dash, "admin", "healthz")
    play(dash, "admin", "metrics")
    play(dash, "native", "ping")
    play(dash, "native", "create", {"topic": "play-native", "partitions": 1})
    play(dash, "native", "produce", {"topic": "play-native", "partition": 0, "key": "k", "value": "native-ok"})
    fetched = play(dash, "native", "fetch", {"topic": "play-native", "partition": 0, "offset": 0, "max": 10})
    if not any(rec.get("value") == "native-ok" for rec in fetched.get("records", [])):
        raise SystemExit(f"native fetch missed record: {fetched}")
    play(dash, "kafka", "sasl")
    play(dash, "kafka", "create_topic", {"topic": "play-kafka", "partitions": 1})
    produced = play(dash, "kafka", "produce", {"topic": "play-kafka", "partition": 0, "key": "k", "value": "kafka-ok"})
    if produced.get("error") not in (0, None):
        raise SystemExit(f"kafka produce failed: {produced}")
    fetched = play(dash, "kafka", "fetch", {"topic": "play-kafka", "partition": 0, "offset": 0})
    if not any(rec.get("value") == "kafka-ok" for rec in fetched.get("records", [])):
        raise SystemExit(f"kafka fetch missed record: {fetched}")
    play(dash, "sqs", "CreateQueue", {"QueueName": "play-sqs"})
    play(dash, "sqs", "SendMessage", {"QueueName": "play-sqs", "QueueUrl": AWS + "/play-sqs", "MessageBody": "sqs-ok"})
    received = play(dash, "sqs", "ReceiveMessage", {"QueueName": "play-sqs", "QueueUrl": AWS + "/play-sqs", "MaxNumberOfMessages": 1, "WaitTimeSeconds": 1})
    if "sqs-ok" not in received.get("body", ""):
        raise SystemExit(f"sqs receive missed body: {received}")
    created = play(dash, "sns", "CreateTopic", {"Name": "play-sns"})
    arn = "arn:aws:sns:us-east-1:000000000000:play-sns"
    if "play-sns" not in created.get("body", ""):
        raise SystemExit(f"sns create failed: {created}")
    play(dash, "sns", "Subscribe", {"TopicArn": arn, "Protocol": "sqs", "Endpoint": "play-sqs"})
    play(dash, "sns", "Publish", {"TopicArn": arn, "Message": "sns-ok", "Subject": "play"})
    listed = play(dash, "sns", "ListTopics")
    if "play-sns" not in listed.get("body", ""):
        raise SystemExit(f"sns list missed topic: {listed}")


if __name__ == "__main__":
    sys.exit(main())
