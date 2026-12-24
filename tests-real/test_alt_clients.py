#!/usr/bin/env python3
"""librdkafka (confluent-kafka), Java kafka-clients, SQS MessageAttributes."""
import os, signal, subprocess, sys, tempfile, time, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.environ.get("LUMENMQ_BIN", os.path.join(ROOT, "target/release/lumenmq"))
KAFKA_PORT, AWS_PORT, ADMIN_PORT = 18993, 18343, 18990
AK, SK = "AKIDTEST", "testsecret123"
results = []

def check(name, fn):
    try:
        fn(); results.append((name, "PASS")); print(f"PASS {name}")
    except Exception as e:
        results.append((name, "FAIL")); print(f"FAIL {name}: {e!r}")

def start():
    d = tempfile.mkdtemp(prefix="lumenmq-alt-")
    cfg = os.path.join(d, "config.toml")
    with open(cfg, "w") as f:
        f.write(f'''data_dir = "{d}/data"
region = "us-east-1"
[[listeners]]
name = "kafka"
bind = "127.0.0.1:{KAFKA_PORT}"
protocol = "kafka"
tls = "off"
auth = "none"
[[listeners]]
name = "aws"
bind = "127.0.0.1:{AWS_PORT}"
protocol = "aws-http"
tls = "off"
auth = "sigv4"
[[listeners]]
name = "admin"
bind = "127.0.0.1:{ADMIN_PORT}"
protocol = "http"
tls = "off"
auth = "none"
[access_keys]
{AK} = "{SK}"
''')
    p = subprocess.Popen([BIN, "--config", cfg], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(100):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{ADMIN_PORT}/healthz", timeout=1); return p
        except Exception:
            if p.poll() is not None:
                raise RuntimeError("broker died: " + p.stdout.read())
            time.sleep(0.1)
    raise RuntimeError("broker did not start")

def librdkafka():
    from confluent_kafka import Producer, Consumer, KafkaException
    p = Producer({"bootstrap.servers": f"127.0.0.1:{KAFKA_PORT}", "acks": "all"})
    p.produce("rd-topic", key=b"k", value=b"from-librdkafka")
    p.flush(10)
    c = Consumer({
        "bootstrap.servers": f"127.0.0.1:{KAFKA_PORT}",
        "group.id": "rd-g",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe(["rd-topic"])
    msg = None
    deadline = time.time() + 10
    while time.time() < deadline:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        break
    c.close()
    assert msg is not None and msg.value() == b"from-librdkafka", msg

def java_client():
    jars = os.environ.get("KAFKA_JAVA_CP", "")
    if not jars:
        base = "/tmp/kafka-java"
        jars = ":".join(os.path.join(base, n) for n in (
            "kafka-clients.jar", "slf4j-api.jar", "slf4j-nop.jar", "lz4.jar", "snappy.jar", "zstd.jar"))
    src = os.path.join(ROOT, "tests-real", "JavaKafkaSmoke.java")
    out = tempfile.mkdtemp(prefix="lumenmq-java-")
    subprocess.check_call(["javac", "-cp", jars, "-d", out, src])
    subprocess.check_call([
        "java", "-cp", out + ":" + jars, "JavaKafkaSmoke", f"127.0.0.1:{KAFKA_PORT}"
    ])

def sqs_attrs():
    import boto3
    sqs = boto3.client("sqs", endpoint_url=f"http://127.0.0.1:{AWS_PORT}", region_name="us-east-1",
                       aws_access_key_id=AK, aws_secret_access_key=SK)
    url = sqs.create_queue(QueueName="attr-real")["QueueUrl"]
    sent = sqs.send_message(
        QueueUrl=url,
        MessageBody="attr-body",
        MessageAttributes={"Color": {"DataType": "String", "StringValue": "green"}},
    )
    assert "MD5OfMessageAttributes" in sent, sent
    msgs = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=2, MessageAttributeNames=["All"]).get("Messages", [])
    assert msgs and msgs[0]["Body"] == "attr-body", msgs
    assert msgs[0]["MessageAttributes"]["Color"]["StringValue"] == "green", msgs

if __name__ == "__main__":
    proc = start()
    try:
        check("librdkafka produce/consume", librdkafka)
        check("Java kafka-clients produce/consume", java_client)
        check("boto3 SQS MessageAttributes + MD5", sqs_attrs)
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.communicate(timeout=5)
        except Exception:
            proc.kill(); proc.communicate()
    failed = [r for r in results if r[1] == "FAIL"]
    print(f"\n{len(results)-len(failed)}/{len(results)} alt-client checks passed")
    sys.exit(1 if failed else 0)
