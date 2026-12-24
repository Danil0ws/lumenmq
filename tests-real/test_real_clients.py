#!/usr/bin/env python3
"""Real-client tests: kafka-python + boto3 (SQS/SNS SigV4) vs lumenmq binary."""
import os, signal, subprocess, sys, tempfile, time, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.environ.get("LUMENMQ_BIN", os.path.join(ROOT, "target/release/lumenmq"))
KAFKA_PORT, AWS_PORT, ADMIN_PORT = 19093, 18443, 19090
AK, SK = "AKIDTEST", "testsecret123"
results = []
def check(name, fn):
    try:
        fn(); results.append((name, "PASS", "")); print(f"PASS {name}")
    except Exception as e:
        results.append((name, "FAIL", repr(e))); print(f"FAIL {name}: {e!r}")

def start():
    d = tempfile.mkdtemp(prefix="lumenmq-real-")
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
            if p.poll() is not None: raise RuntimeError("broker died: " + p.stdout.read())
            time.sleep(0.1)
    raise RuntimeError("broker did not start")

def kafka_tests():
    from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
    from kafka.admin import NewTopic
    bs = f"127.0.0.1:{KAFKA_PORT}"
    def admin_create():
        a = KafkaAdminClient(bootstrap_servers=bs, request_timeout_ms=10000)
        a.create_topics([NewTopic("real-topic", num_partitions=2, replication_factor=1)])
        assert "real-topic" in a.list_topics(); a.close()
    check("kafka admin create+list topics", admin_create)
    def produce_consume():
        pr = KafkaProducer(bootstrap_servers=bs, acks="all", retries=2)
        for i in range(20):
            md = pr.send("real-topic", key=f"k{i}".encode(), value=f"msg-{i}".encode()).get(timeout=10)
            assert md.topic == "real-topic"
        pr.flush(); pr.close()
        c = KafkaConsumer("real-topic", bootstrap_servers=bs, group_id="real-group",
                          auto_offset_reset="earliest", consumer_timeout_ms=8000,
                          enable_auto_commit=False)
        got = []
        for m in c:
            got.append(m.value.decode())
            if len(got) >= 20: break
        c.commit(); c.close()
        assert sorted(got) == sorted(f"msg-{i}" for i in range(20)), got
    check("kafka produce 20 + consume group + commit", produce_consume)
    def resume():
        c = KafkaConsumer("real-topic", bootstrap_servers=bs, group_id="real-group",
                          auto_offset_reset="earliest", consumer_timeout_ms=3000)
        got = [m.value for m in c]; c.close()
        assert got == [], f"expected no redelivery after commit, got {got}"
    check("kafka committed offsets resume (no redelivery)", resume)

def boto_tests():
    import boto3
    from botocore.exceptions import ClientError
    ep = f"http://127.0.0.1:{AWS_PORT}"
    kw = dict(endpoint_url=ep, region_name="us-east-1", aws_access_key_id=AK, aws_secret_access_key=SK)
    sqs = boto3.client("sqs", **kw); sns = boto3.client("sns", **kw)
    q = {}
    def sqs_flow():
        q["url"] = sqs.create_queue(QueueName="real-queue")["QueueUrl"]
        assert q["url"] in sqs.list_queues().get("QueueUrls", [])
        sqs.send_message(QueueUrl=q["url"], MessageBody="hello-sqs")
        sqs.send_message_batch(QueueUrl=q["url"], Entries=[
            {"Id": "1", "MessageBody": "batch-1"}, {"Id": "2", "MessageBody": "batch-2"}])
        msgs = sqs.receive_message(QueueUrl=q["url"], MaxNumberOfMessages=10, WaitTimeSeconds=2).get("Messages", [])
        bodies = sorted(m["Body"] for m in msgs)
        assert bodies == ["batch-1", "batch-2", "hello-sqs"], bodies
        for m in msgs: sqs.delete_message(QueueUrl=q["url"], ReceiptHandle=m["ReceiptHandle"])
        assert sqs.receive_message(QueueUrl=q["url"], WaitTimeSeconds=1).get("Messages", []) == []
    check("boto3 SQS create/send/batch/receive/delete (SigV4)", sqs_flow)
    def sns_flow():
        arn = sns.create_topic(Name="real-topic")["TopicArn"]
        assert arn in [t["TopicArn"] for t in sns.list_topics().get("Topics", [])]
        sub = sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint=q["url"])["SubscriptionArn"]
        sns.publish(TopicArn=arn, Message="hello-sns", Subject="oi")
        msgs = sqs.receive_message(QueueUrl=q["url"], MaxNumberOfMessages=10, WaitTimeSeconds=3).get("Messages", [])
        assert any("hello-sns" in m["Body"] for m in msgs), msgs
        sns.unsubscribe(SubscriptionArn=sub); sns.delete_topic(TopicArn=arn)
    check("boto3 SNS create/subscribe-sqs/publish fanout (SigV4)", sns_flow)
    def bad_sig():
        bad = boto3.client("sqs", endpoint_url=ep, region_name="us-east-1",
                           aws_access_key_id=AK, aws_secret_access_key="wrong-secret")
        try:
            bad.list_queues(); raise AssertionError("bad signature accepted")
        except ClientError as e:
            assert e.response["ResponseMetadata"]["HTTPStatusCode"] in (401, 403), e.response
    check("boto3 SigV4 wrong secret rejected 403", bad_sig)

if __name__ == "__main__":
    proc = start()
    try:
        kafka_tests(); boto_tests()
    finally:
        proc.send_signal(signal.SIGTERM)
        try: out, _ = proc.communicate(timeout=5)
        except Exception: proc.kill(); out, _ = proc.communicate()
        if os.environ.get("VERBOSE"): print("--- broker log ---\n", out[-4000:])
    failed = [r for r in results if r[1] == "FAIL"]
    print(f"\n{len(results)-len(failed)}/{len(results)} real-client checks passed")
    sys.exit(1 if failed else 0)
