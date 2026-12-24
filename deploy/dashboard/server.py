#!/usr/bin/env python3
"""Playground HTTP: dashboard, health proxy, and broker protocol actions."""
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime, timezone
from urllib.parse import urlencode, urlparse
import hashlib
import hmac
import json
import os
import socket
import struct
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.abspath(__file__))
ADMIN = os.environ.get("LUMENMQ_ADMIN", "http://127.0.0.1:9090")
TOKEN = os.environ.get("LUMENMQ_ADMIN_TOKEN", "compose-admin-token")
KAFKA = os.environ.get("LUMENMQ_KAFKA", "127.0.0.1:9093")
AWS = os.environ.get("LUMENMQ_AWS", "http://127.0.0.1:8443")
NATIVE = os.environ.get("LUMENMQ_NATIVE", "127.0.0.1:9092")
AKID = os.environ.get("LUMENMQ_AKID", "AKIDCOMPOSE")
SECRET = os.environ.get("LUMENMQ_SECRET", "compose-aws-secret")
SASL_USER = os.environ.get("LUMENMQ_SASL_USER", "lumen")
SASL_PASS = os.environ.get("LUMENMQ_SASL_PASS", "compose-sasl-secret")
REGION = os.environ.get("LUMENMQ_REGION", "us-east-1")


def json_bytes(payload, status=200):
    body = json.dumps(payload, ensure_ascii=False).encode()
    return status, "application/json; charset=utf-8", body


def admin_get(path, token=False):
    headers = {"X-Admin-Token": TOKEN} if token else {}
    req = urllib.request.Request(ADMIN + path, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=4) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode("utf-8", "replace")


def recvn(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise RuntimeError("conexão fechada")
        buf += chunk
    return buf


def native_call(header, payload=b"", read_extra=0):
    host, port = NATIVE.split(":")
    sock = socket.create_connection((host, int(port)), timeout=5)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    try:
        frame = header.encode() + b"\n" + payload
        sock.sendall(struct.pack(">I", len(frame)) + frame)
        n = struct.unpack(">I", recvn(sock, 4))[0]
        raw = recvn(sock, n)
        nl = raw.find(b"\n")
        resp_header = raw[:nl].decode("utf-8", "replace") if nl >= 0 else raw.decode("utf-8", "replace")
        resp_payload = raw[nl + 1 :] if nl >= 0 else b""
        extra = recvn(sock, read_extra) if read_extra else b""
        return resp_header, resp_payload, extra
    finally:
        sock.close()


def parse_native_fetch(payload):
    recs = []
    i = 0
    while i + 16 <= len(payload):
        offset = struct.unpack(">q", payload[i : i + 8])[0]
        i += 8
        klen = struct.unpack(">I", payload[i : i + 4])[0]
        i += 4
        key = payload[i : i + klen]
        i += klen
        vlen = struct.unpack(">I", payload[i : i + 4])[0]
        i += 4
        value = payload[i : i + vlen]
        i += vlen
        text = value.decode("utf-8", "replace")
        envelope = None
        shown = text
        if text.startswith("{") and "\"specversion\"" in text:
            try:
                envelope = json.loads(text)
                data = envelope.get("data")
                shown = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)
            except json.JSONDecodeError:
                envelope = None
        recs.append(
            {
                "offset": offset,
                "key": key.decode("utf-8", "replace"),
                "value": shown,
                "cloudevent": envelope,
            }
        )
    return recs


def kafka_connect():
    host, port = KAFKA.split(":")
    sock = socket.create_connection((host, int(port)), timeout=8)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    kafka_rpc(sock, 18, 0, 1, b"")
    mech = b"PLAIN"
    hs = kafka_rpc(sock, 17, 0, 2, struct.pack(">h", len(mech)) + mech)
    err = struct.unpack(">h", hs[4:6])[0]
    if err != 0:
        raise RuntimeError(f"SASL handshake error {err}")
    payload = b"\0" + SASL_USER.encode() + b"\0" + SASL_PASS.encode()
    resp = kafka_rpc(sock, 36, 0, 3, struct.pack(">i", len(payload)) + payload)
    err = struct.unpack(">h", resp[4:6])[0]
    if err != 0:
        raise RuntimeError(f"SASL authenticate error {err}")
    return sock


def kafka_rpc(sock, api, version, corr, body):
    hdr = struct.pack(">hhi", api, version, corr) + struct.pack(">h", 7) + b"playgnd"
    frame = hdr + body
    sock.sendall(struct.pack(">i", len(frame)) + frame)
    n = struct.unpack(">i", recvn(sock, 4))[0]
    return recvn(sock, n)


def k_string(value):
    data = value.encode()
    return struct.pack(">h", len(data)) + data


def k_read_string(buf, i):
    n = struct.unpack(">h", buf[i : i + 2])[0]
    i += 2
    if n < 0:
        return None, i
    return buf[i : i + n].decode("utf-8", "replace"), i + n


def zigzag(n):
    n = int(n)
    return (n << 1) ^ (n >> 63)


def uvarint(n):
    n = int(n)
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def record_batch_v2(key, value):
    key_b = key.encode()
    value_b = value.encode()
    rec = bytearray()
    rec.append(0)
    rec += uvarint(zigzag(0))
    rec += uvarint(zigzag(0))
    rec += uvarint(zigzag(len(key_b)))
    rec += key_b
    rec += uvarint(zigzag(len(value_b)))
    rec += value_b
    rec += uvarint(zigzag(0))
    records = uvarint(zigzag(len(rec))) + rec
    body = struct.pack(">h", 0)
    body += struct.pack(">i", 0)
    body += struct.pack(">q", 0)
    body += struct.pack(">q", 0)
    body += struct.pack(">q", -1)
    body += struct.pack(">h", -1)
    body += struct.pack(">i", -1)
    body += struct.pack(">i", 1)
    body += records
    batch_len = 4 + 1 + 4 + len(body)
    return struct.pack(">q", 0) + struct.pack(">i", batch_len) + struct.pack(">i", -1) + struct.pack(">b", 2) + struct.pack(">i", 0) + body


def parse_varint(buf, i):
    shift = 0
    result = 0
    while True:
        b = buf[i]
        i += 1
        result |= (b & 0x7F) << shift
        if b & 0x80 == 0:
            break
        shift += 7
    return result, i


def parse_zigzag(buf, i):
    n, i = parse_varint(buf, i)
    return (n >> 1) ^ -(n & 1), i


def parse_record_batch(data):
    recs = []
    i = 0
    while i + 12 <= len(data):
        base = struct.unpack(">q", data[i : i + 8])[0]
        batch_len = struct.unpack(">i", data[i + 8 : i + 12])[0]
        start = i + 12
        end = start + batch_len
        if end > len(data) or batch_len < 5:
            break
        magic = data[start + 4]
        if magic == 2:
            count = struct.unpack(">i", data[start + 45 : start + 49])[0]
            p = start + 49
            for idx in range(max(count, 0)):
                length, p = parse_zigzag(data, p)
                rec_end = p + length
                p += 1  # attributes
                _, p = parse_zigzag(data, p)
                _, p = parse_zigzag(data, p)
                klen, p = parse_zigzag(data, p)
                key = b"" if klen < 0 else data[p : p + klen]
                p += max(klen, 0)
                vlen, p = parse_zigzag(data, p)
                value = b"" if vlen < 0 else data[p : p + vlen]
                recs.append(
                    {
                        "offset": base + idx,
                        "key": key.decode("utf-8", "replace"),
                        "value": value.decode("utf-8", "replace"),
                    }
                )
                p = rec_end
        i = end
    return recs


def kafka_action(action, params):
    sock = kafka_connect()
    try:
        if action == "sasl":
            return {"ok": True, "mechanism": "PLAIN", "user": SASL_USER}
        if action == "api_versions":
            body = kafka_rpc(sock, 18, 0, 10, b"")[4:]
            err = struct.unpack(">h", body[0:2])[0]
            n = struct.unpack(">i", body[2:6])[0]
            apis = []
            i = 6
            for _ in range(max(n, 0)):
                apis.append(
                    {
                        "api": struct.unpack(">h", body[i : i + 2])[0],
                        "min": struct.unpack(">h", body[i + 2 : i + 4])[0],
                        "max": struct.unpack(">h", body[i + 4 : i + 6])[0],
                    }
                )
                i += 6
            return {"error": err, "apis": apis}
        if action == "metadata":
            topic = params.get("topic", "")
            req = struct.pack(">i", 1) + k_string(topic) if topic else struct.pack(">i", 0)
            body = kafka_rpc(sock, 3, 0, 11, req)[4:]
            brokers = struct.unpack(">i", body[0:4])[0]
            i = 4
            nodes = []
            for _ in range(max(brokers, 0)):
                node = struct.unpack(">i", body[i : i + 4])[0]
                host, i = k_read_string(body, i + 4)
                port = struct.unpack(">i", body[i : i + 4])[0]
                i += 4
                nodes.append({"id": node, "host": host, "port": port})
            tcount = struct.unpack(">i", body[i : i + 4])[0]
            i += 4
            topics = []
            for _ in range(max(tcount, 0)):
                err = struct.unpack(">h", body[i : i + 2])[0]
                name, i = k_read_string(body, i + 2)
                pcount = struct.unpack(">i", body[i : i + 4])[0]
                i += 4
                parts = []
                for _ in range(max(pcount, 0)):
                    parts.append(struct.unpack(">i", body[i + 2 : i + 6])[0])
                    replicas = struct.unpack(">i", body[i + 10 : i + 14])[0]
                    isr = struct.unpack(">i", body[i + 14 + replicas * 4 : i + 18 + replicas * 4])[0]
                    i += 18 + (replicas + isr) * 4
                topics.append({"topic": name, "error": err, "partitions": parts})
            return {"brokers": nodes, "topics": topics}
        if action == "create_topic":
            topic = params["topic"]
            parts = int(params.get("partitions", 1))
            req = (
                struct.pack(">i", 1)
                + k_string(topic)
                + struct.pack(">ih", parts, 1)
                + struct.pack(">i", 0)
                + struct.pack(">i", 0)
                + struct.pack(">i", 5000)
            )
            body = kafka_rpc(sock, 19, 0, 12, req)[4:]
            name, i = k_read_string(body, 8)
            err = struct.unpack(">h", body[i : i + 2])[0]
            return {"topic": name, "error": err}
        if action == "delete_topic":
            topic = params["topic"]
            req = struct.pack(">i", 1) + k_string(topic) + struct.pack(">i", 5000)
            body = kafka_rpc(sock, 20, 0, 13, req)[4:]
            name, i = k_read_string(body, 8)
            err = struct.unpack(">h", body[i : i + 2])[0]
            return {"topic": name, "error": err}
        if action == "produce":
            topic = params["topic"]
            partition = int(params.get("partition", 0))
            records = record_batch_v2(params.get("key", ""), params.get("value", ""))
            req = (
                struct.pack(">hi", 1, 5000)
                + struct.pack(">i", 1)
                + k_string(topic)
                + struct.pack(">i", 1)
                + struct.pack(">i", partition)
                + struct.pack(">i", len(records))
                + records
            )
            body = kafka_rpc(sock, 0, 0, 14, req)[4:]
            name, i = k_read_string(body, 4)
            part = struct.unpack(">i", body[i + 4 : i + 8])[0]
            err = struct.unpack(">h", body[i + 8 : i + 10])[0]
            offset = struct.unpack(">q", body[i + 10 : i + 18])[0]
            return {"topic": name, "partition": part, "error": err, "offset": offset}
        if action == "list_offsets":
            topic = params["topic"]
            partition = int(params.get("partition", 0))
            when = int(params.get("time", -1))
            req = (
                struct.pack(">i", -1)
                + struct.pack(">i", 1)
                + k_string(topic)
                + struct.pack(">i", 1)
                + struct.pack(">i", partition)
                + struct.pack(">qi", when, 1)
            )
            body = kafka_rpc(sock, 2, 0, 15, req)[4:]
            name, i = k_read_string(body, 4)
            part = struct.unpack(">i", body[i + 4 : i + 8])[0]
            err = struct.unpack(">h", body[i + 8 : i + 10])[0]
            offset = struct.unpack(">q", body[i + 10 : i + 18])[0]
            return {"topic": name, "partition": part, "error": err, "offset": offset}
        if action == "fetch":
            topic = params["topic"]
            partition = int(params.get("partition", 0))
            offset = int(params.get("offset", 0))
            req = (
                struct.pack(">iii", -1, 500, 1)
                + struct.pack(">i", 1)
                + k_string(topic)
                + struct.pack(">i", 1)
                + struct.pack(">i", partition)
                + struct.pack(">qi", offset, 1048576)
            )
            body = kafka_rpc(sock, 1, 0, 16, req)[4:]
            name, i = k_read_string(body, 4)
            part = struct.unpack(">i", body[i + 4 : i + 8])[0]
            err = struct.unpack(">h", body[i + 8 : i + 10])[0]
            hw = struct.unpack(">q", body[i + 10 : i + 18])[0]
            size = struct.unpack(">i", body[i + 18 : i + 22])[0]
            records = parse_record_batch(body[i + 22 : i + 22 + max(size, 0)])
            return {
                "topic": name,
                "partition": part,
                "error": err,
                "high_watermark": hw,
                "records": records,
            }
        if action == "commit":
            group = params.get("group", "playground")
            topic = params["topic"]
            partition = int(params.get("partition", 0))
            offset = int(params.get("offset", 0))
            req = (
                k_string(group)
                + struct.pack(">i", 1)
                + k_string(topic)
                + struct.pack(">i", 1)
                + struct.pack(">iq", partition, offset)
                + k_string("")
            )
            body = kafka_rpc(sock, 8, 0, 17, req)[4:]
            name, i = k_read_string(body, 4)
            part = struct.unpack(">i", body[i + 4 : i + 8])[0]
            err = struct.unpack(">h", body[i + 8 : i + 10])[0]
            return {"topic": name, "partition": part, "error": err, "group": group}
        if action == "offset_fetch":
            group = params.get("group", "playground")
            topic = params["topic"]
            partition = int(params.get("partition", 0))
            req = (
                k_string(group)
                + struct.pack(">i", 1)
                + k_string(topic)
                + struct.pack(">i", 1)
                + struct.pack(">i", partition)
            )
            body = kafka_rpc(sock, 9, 0, 18, req)[4:]
            name, i = k_read_string(body, 4)
            part = struct.unpack(">i", body[i + 4 : i + 8])[0]
            offset = struct.unpack(">q", body[i + 8 : i + 16])[0]
            _, i = k_read_string(body, i + 16)
            err = struct.unpack(">h", body[i : i + 2])[0]
            return {"topic": name, "partition": part, "offset": offset, "error": err, "group": group}
        raise RuntimeError(f"ação Kafka desconhecida: {action}")
    finally:
        sock.close()


def sigv4_headers(method, url, body, service):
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
    scope = f"{date}/{REGION}/{service}/aws4_request"
    sts = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
        f"{hashlib.sha256(canonical.encode()).hexdigest()}"
    )

    def sign(key, msg):
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k_date = sign(("AWS4" + SECRET).encode(), date)
    k_region = hmac.new(k_date, REGION.encode(), hashlib.sha256).digest()
    k_service = hmac.new(k_region, service.encode(), hashlib.sha256).digest()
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


SNS_ACTIONS = {
    "CreateTopic",
    "DeleteTopic",
    "ListTopics",
    "Publish",
    "Subscribe",
    "Unsubscribe",
    "ListSubscriptions",
    "ListSubscriptionsByTopic",
    "ConfirmSubscription",
    "SetSubscriptionAttributes",
    "GetSubscriptionAttributes",
}


def aws_action(action, params):
    fields = [("Action", action), ("Version", "2012-11-05")]
    for key, value in params.items():
        if value is None or value == "":
            continue
        fields.append((key, str(value)))
    body = urlencode(fields).encode()
    service = "sns" if action in SNS_ACTIONS else "sqs"
    req = urllib.request.Request(
        AWS + "/",
        data=body,
        headers=sigv4_headers("POST", AWS + "/", body, service),
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            text = resp.read().decode("utf-8", "replace")
            return {"status": resp.status, "body": text}
    except urllib.error.HTTPError as err:
        return {"status": err.code, "body": err.read().decode("utf-8", "replace")}


def native_action(action, params):
    if action == "ping":
        header, _, _ = native_call("PING")
        return {"header": header}
    if action == "topics":
        header, _, _ = native_call("TOPICS")
        names = header[3:].strip() if header.startswith("OK ") else ""
        return {"header": header, "topics": [n for n in names.split(",") if n]}
    if action == "create":
        header, _, _ = native_call(f"CREATE {params['topic']} {int(params.get('partitions', 1))}")
        return {"header": header}
    if action == "produce":
        key = params.get("key", "").encode()
        value = params.get("value", "").encode()
        header, _, _ = native_call(
            f"PRODUCE {params['topic']} {int(params.get('partition', 0))} {len(key)}",
            key + value,
        )
        return {"header": header}
    if action == "fetch":
        header, payload, _ = native_call(
            f"FETCH {params['topic']} {int(params.get('partition', 0))} {int(params.get('offset', 0))} {int(params.get('max', 20))}"
        )
        return {"header": header, "records": parse_native_fetch(payload)}
    if action == "commit":
        header, _, _ = native_call(
            f"COMMIT {params.get('group', 'playground')} {params['topic']} {int(params.get('partition', 0))} {int(params.get('offset', 0))}"
        )
        return {"header": header}
    if action == "offset":
        header, _, _ = native_call(
            f"OFFSET {params.get('group', 'playground')} {params['topic']} {int(params.get('partition', 0))}"
        )
        return {"header": header}
    if action == "fetch_sendfile":
        header, _, extra = native_call(
            f"FETCH_SENDFILE {params['topic']} {int(params.get('partition', 0))} {int(params.get('offset', 0))}",
            read_extra=0,
        )
        nbytes = 0
        parts = header.split()
        if len(parts) >= 3 and parts[1] == "sendfile":
            nbytes = int(parts[2])
            host, port = NATIVE.split(":")
            sock = socket.create_connection((host, int(port)), timeout=5)
            try:
                frame = f"FETCH_SENDFILE {params['topic']} {int(params.get('partition', 0))} {int(params.get('offset', 0))}".encode() + b"\n"
                sock.sendall(struct.pack(">I", len(frame)) + frame)
                n = struct.unpack(">I", recvn(sock, 4))[0]
                recvn(sock, n)
                extra = recvn(sock, nbytes) if nbytes else b""
            finally:
                sock.close()
        return {"header": header, "bytes": nbytes, "preview": extra[:120].decode("utf-8", "replace")}
    raise RuntimeError(f"ação nativa desconhecida: {action}")


def dispatch(payload):
    area = payload.get("area")
    action = payload.get("action")
    params = payload.get("params") or {}
    if area == "admin":
        path = {
            "healthz": "/healthz",
            "readyz": "/readyz",
            "metrics": "/metrics",
            "vars": "/debug/vars",
            "threads": "/debug/threads",
            "schemas": "/schemas",
        }.get(action)
        if not path:
            raise RuntimeError("ação admin desconhecida")
        status, body = admin_get(path, token=action in ("metrics", "vars", "threads", "schemas"))
        return {"status": status, "body": body}
    if area == "native":
        return native_action(action, params)
    if area == "kafka":
        return kafka_action(action, params)
    if area in ("sqs", "sns"):
        return aws_action(action, params)
    raise RuntimeError("área desconhecida")


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=ROOT, **kwargs)

    def _send(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path in ("/api/healthz", "/api/readyz"):
            target = ADMIN + self.path.replace("/api", "", 1)
            try:
                with urllib.request.urlopen(target, timeout=2) as resp:
                    self._send(resp.status, "text/plain; charset=utf-8", resp.read())
            except urllib.error.HTTPError as err:
                self._send(err.code, "text/plain; charset=utf-8", err.read() or str(err).encode())
            except Exception as err:
                self._send(503, "text/plain; charset=utf-8", str(err).encode())
            return
        if self.path == "/api/catalog":
            status, ctype, body = json_bytes(
                {
                    "admin": ["healthz", "readyz", "metrics", "vars", "threads", "schemas"],
                    "native": [
                        "ping",
                        "topics",
                        "create",
                        "produce",
                        "fetch",
                        "commit",
                        "offset",
                        "fetch_sendfile",
                    ],
                    "kafka": [
                        "sasl",
                        "api_versions",
                        "metadata",
                        "create_topic",
                        "delete_topic",
                        "produce",
                        "fetch",
                        "list_offsets",
                        "commit",
                        "offset_fetch",
                    ],
                    "sqs": [
                        "CreateQueue",
                        "DeleteQueue",
                        "GetQueueUrl",
                        "ListQueues",
                        "SendMessage",
                        "SendMessageBatch",
                        "ReceiveMessage",
                        "DeleteMessage",
                        "DeleteMessageBatch",
                        "ChangeMessageVisibility",
                        "ChangeMessageVisibilityBatch",
                        "GetQueueAttributes",
                        "SetQueueAttributes",
                        "PurgeQueue",
                    ],
                    "sns": [
                        "CreateTopic",
                        "DeleteTopic",
                        "ListTopics",
                        "Publish",
                        "Subscribe",
                        "Unsubscribe",
                        "ListSubscriptions",
                        "ListSubscriptionsByTopic",
                        "ConfirmSubscription",
                    ],
                }
            )
            self._send(status, ctype, body)
            return
        if self.path == "/":
            self.path = "/index.html"
        return super().do_GET()

    def do_POST(self):
        if self.path != "/api/play":
            self._send(404, "text/plain; charset=utf-8", b"not found\n")
            return
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        try:
            payload = json.loads(raw.decode() or "{}")
            result = dispatch(payload)
            status, ctype, body = json_bytes({"ok": True, "result": result})
        except Exception as err:
            status, ctype, body = json_bytes({"ok": False, "error": str(err)}, 400)
        self._send(status, ctype, body)

    def log_message(self, fmt, *args):
        return


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
