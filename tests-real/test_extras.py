#!/usr/bin/env python3
"""Extra real-client checks: compression, SCRAM, txn, ACL, sticky assignor, restart, SMTP/OTLP, Raft, sendfile."""
import os, signal, socket, struct, subprocess, sys, tempfile, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
ROOT=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN=os.environ.get("LUMENMQ_BIN",os.path.join(ROOT,"target/release/lumenmq"))
results=[]
def check(name,fn):
    try: fn(); results.append((name,1)); print("PASS",name)
    except Exception as e: results.append((name,0)); print("FAIL",name,repr(e))
def cfg_text(d,kafka=19093,aws=18443,admin=19090,native=19092,extra=""):
    return f'''data_dir = "{d}/data"
region = "us-east-1"
{extra}
[[listeners]]
name = "kafka"
bind = "127.0.0.1:{kafka}"
protocol = "kafka"
tls = "off"
auth = "sasl"
[[listeners]]
name = "aws"
bind = "127.0.0.1:{aws}"
protocol = "aws-http"
tls = "off"
auth = "sigv4"
[[listeners]]
name = "native"
bind = "127.0.0.1:{native}"
protocol = "lumen"
tls = "off"
auth = "none"
[[listeners]]
name = "admin"
bind = "127.0.0.1:{admin}"
protocol = "http"
tls = "off"
auth = "none"
[access_keys]
AKIDTEST = "testsecret123"
[sasl_users]
alice = "wonderland"
'''
def start(d,admin=19090,**kw):
    cfg=os.path.join(d,"config.toml"); open(cfg,"w").write(cfg_text(d,admin=admin,**kw))
    p=subprocess.Popen([BIN,"--config",cfg],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    for _ in range(100):
        try: urllib.request.urlopen(f"http://127.0.0.1:{admin}/healthz",timeout=1); return p
        except Exception:
            if p.poll() is not None: raise RuntimeError(p.stdout.read())
            time.sleep(.1)
    raise RuntimeError("no start")
def stop(p):
    p.send_signal(signal.SIGTERM)
    try: return p.communicate(timeout=5)[0]
    except Exception: p.kill(); return p.communicate()[0]

def main():
    # fake SMTP + OTLP receivers
    mail=[]; spans=[]
    def smtp_server():
        srv=socket.socket(); srv.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1); srv.bind(("127.0.0.1",12525)); srv.listen(5); srv.settimeout(600)
        try:
            while True:
                c,_=srv.accept(); f=c.makefile("rb"); c.sendall(b"220 fake\r\n"); data=b""
                while True:
                    line=f.readline()
                    if not line: break
                    if line.startswith(b"EHLO"): c.sendall(b"250 fake\r\n")
                    elif line.startswith(b"DATA"): c.sendall(b"354 go\r\n")
                    elif line.strip()==b".": c.sendall(b"250 ok\r\n"); mail.append(data)
                    elif line.startswith(b"QUIT"): c.sendall(b"221 bye\r\n"); break
                    else: data+=line; c.sendall(b"250 ok\r\n")
                c.close()
        except Exception: pass
    threading.Thread(target=smtp_server,daemon=True).start()
    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            spans.append(self.rfile.read(int(self.headers.get("Content-Length",0))))
            self.send_response(200); self.end_headers()
        def log_message(self,*a): pass
    threading.Thread(target=lambda:HTTPServer(("127.0.0.1",14318),H).serve_forever(),daemon=True).start()

    d=tempfile.mkdtemp(prefix="lumenmq-extras-")
    extra='smtp_host = "127.0.0.1"\nsmtp_port = 12525\nsmtp_from = "lumenmq@test"\notlp_endpoint = "http://127.0.0.1:14318/v1/traces"\n'
    proc=start(d,extra=extra)
    bs="127.0.0.1:19093"
    sasl=dict(security_protocol="SASL_PLAINTEXT",sasl_mechanism="PLAIN",sasl_plain_username="alice",sasl_plain_password="wonderland")
    try:
        def compression():
            from kafka import KafkaProducer,KafkaConsumer
            for codec in ("gzip","snappy","lz4","zstd"):
                pr=KafkaProducer(bootstrap_servers=bs,compression_type=codec,acks="all",**sasl)
                pr.send(f"comp-{codec}",value=(codec+"-payload-"*20).encode()).get(timeout=10); pr.close()
                c=KafkaConsumer(f"comp-{codec}",bootstrap_servers=bs,group_id=f"g-{codec}",auto_offset_reset="earliest",consumer_timeout_ms=5000,**sasl)
                got=[m.value.decode() for m in c]; c.close()
                assert got and got[0].startswith(codec+"-payload"), (codec,got)
        check("kafka compression gzip/snappy/lz4/zstd",compression)
        def scram():
            from kafka import KafkaProducer
            pr=KafkaProducer(bootstrap_servers=bs,security_protocol="SASL_PLAINTEXT",sasl_mechanism="SCRAM-SHA-256",sasl_plain_username="alice",sasl_plain_password="wonderland")
            pr.send("scram-topic",value=b"secret-ok").get(timeout=10); pr.close()
            try:
                bad=KafkaProducer(bootstrap_servers=bs,security_protocol="SASL_PLAINTEXT",sasl_mechanism="SCRAM-SHA-256",sasl_plain_username="alice",sasl_plain_password="wrong",retries=0,request_timeout_ms=8000)
                bad.send("scram-topic",value=b"no").get(timeout=8); bad.close(); raise AssertionError("bad scram accepted")
            except Exception as e:
                assert "Assertion" not in repr(e)
        check("kafka SCRAM-SHA-256 ok+reject",scram)
        def txn():
            from kafka import KafkaProducer,KafkaConsumer
            pr=KafkaProducer(bootstrap_servers=bs,transactional_id="txn-1",acks="all",**sasl)
            pr.init_transactions(); pr.begin_transaction()
            pr.send("txn-topic",value=b"committed-1").get(timeout=10); pr.commit_transaction(); pr.close()
            pr=KafkaProducer(bootstrap_servers=bs,transactional_id="txn-1",acks="all",**sasl)
            pr.init_transactions(); pr.begin_transaction()
            pr.send("txn-topic",value=b"aborted-1").get(timeout=10); pr.abort_transaction(); pr.close()
            c=KafkaConsumer("txn-topic",bootstrap_servers=bs,group_id="g-txn",auto_offset_reset="earliest",consumer_timeout_ms=5000,isolation_level="read_committed",**sasl)
            got=[m.value.decode() for m in c]; c.close()
            assert got==["committed-1"],got
        check("kafka transactions commit/abort read_committed",txn)
        def acl_coop():
            from kafka import KafkaAdminClient,KafkaConsumer,KafkaProducer
            from kafka.admin import ACL,ResourcePattern,ResourceType,ACLOperation,ACLPermissionType
            a=KafkaAdminClient(bootstrap_servers=bs,**sasl)
            acl=ACL(principal="User:alice",host="*",operation=ACLOperation.READ,permission_type=ACLPermissionType.ALLOW,resource_pattern=ResourcePattern(ResourceType.TOPIC,"acl-topic"))
            a.create_acls([acl])
            found=a.describe_acls(acl)
            assert len(found)>=1,found
            a.delete_acls([acl]); a.close()
            pr=KafkaProducer(bootstrap_servers=bs,**sasl); pr.send("coop-topic",value=b"x").get(timeout=10); pr.close()
            c=KafkaConsumer("coop-topic",bootstrap_servers=bs,group_id="g-coop",auto_offset_reset="earliest",consumer_timeout_ms=5000,partition_assignment_strategy=[__import__("kafka.coordinator.assignors.sticky.sticky_assignor",fromlist=["StickyPartitionAssignor"]).StickyPartitionAssignor],**sasl)
            got=[m.value for m in c]; c.close(); assert got==[b"x"],got
        check("kafka ACL create/describe/delete + sticky assignor",acl_coop)
        def sqs_sns_smtp():
            import boto3
            kw=dict(endpoint_url="http://127.0.0.1:18443",region_name="us-east-1",aws_access_key_id="AKIDTEST",aws_secret_access_key="testsecret123")
            sqs=boto3.client("sqs",**kw); sns=boto3.client("sns",**kw)
            q=sqs.create_queue(QueueName="persist-q")["QueueUrl"]
            sqs.send_message(QueueUrl=q,MessageBody="survive-restart")
            arn=sns.create_topic(Name="mail-topic")["TopicArn"]
            sns.subscribe(TopicArn=arn,Protocol="email",Endpoint="bob@test.local")
            sns.publish(TopicArn=arn,Message="hello-email",Subject="Oi")
            for _ in range(50):
                if any(b"hello-email" in m for m in mail): break
                time.sleep(.2)
            assert any(b"hello-email" in m for m in mail),mail
        check("boto3 SNS email via SMTP",sqs_sns_smtp)
        def sendfile_fetch():
            s=socket.create_connection(("127.0.0.1",19092))
            def frame(h,payload=b""):
                data=h.encode()+b"\n"+payload; s.sendall(struct.pack(">I",len(data))+data)
                n=struct.unpack(">I",s.recv(4))[0]; buf=b""
                while len(buf)<n: buf+=s.recv(n-len(buf))
                return buf
            frame("CREATE sf-topic 1"); frame("PRODUCE sf-topic 0 0",b"sendfile-payload")
            head=frame("FETCH_SENDFILE sf-topic 0 0").decode()
            assert "sendfile" in head,head
            length=int(head.split()[-1]); raw=b""
            while len(raw)<length: raw+=s.recv(length-len(raw))
            assert b"sendfile-payload" in raw,raw
            s.close()
        check("native FETCH_SENDFILE raw range",sendfile_fetch)
        def otlp():
            for _ in range(60):
                if spans: break
                time.sleep(.5)
            assert spans and b"resourceSpans" in spans[0],spans
        check("OTLP/HTTP span export",otlp)
    finally:
        out=stop(proc)
        if os.environ.get("VERBOSE"): print(out[-3000:])
    # restart: SQS state persists
    proc=start(d,extra=extra)
    try:
        def restart():
            import boto3
            sqs=boto3.client("sqs",endpoint_url="http://127.0.0.1:18443",region_name="us-east-1",aws_access_key_id="AKIDTEST",aws_secret_access_key="testsecret123")
            q=sqs.get_queue_url(QueueName="persist-q")["QueueUrl"]
            msgs=sqs.receive_message(QueueUrl=q,WaitTimeSeconds=2).get("Messages",[])
            assert [m["Body"] for m in msgs]==["survive-restart"],msgs
        check("SQS state survives restart",restart)
    finally: stop(proc)
    # Raft two nodes
    def raft():
        d1=tempfile.mkdtemp(); d2=tempfile.mkdtemp()
        p1=start(d1,kafka=19193,aws=18453,admin=19190,native=19192,extra='raft_id = 1\nraft_peers = "127.0.0.1:19292"\n')
        try:
            p2=start(d2,kafka=19293,aws=18463,admin=19290,native=19292,extra='raft_id = 2\nraft_peers = "127.0.0.1:19192"\n')
            try:
                time.sleep(3)
                # produce only on the leader; follower must reject client writes
                accepted=0; rejected=0
                for port in (19192,19292):
                    s=socket.create_connection(("127.0.0.1",port))
                    data=b"PRODUCE raft-topic 0 0\nraft-msg"; s.sendall(struct.pack(">I",len(data))+data)
                    n=struct.unpack(">I",s.recv(4))[0]; buf=b""
                    while len(buf)<n: buf+=s.recv(n-len(buf))
                    if buf.startswith(b"OK"): accepted+=1
                    else:
                        assert b"not leader" in buf, buf
                        rejected+=1
                    s.close()
                assert accepted==1 and rejected==1, (accepted,rejected)
                time.sleep(1)
                counts=[]
                for port in (19192,19292):
                    s=socket.create_connection(("127.0.0.1",port))
                    data=b"FETCH raft-topic 0 0 100\n"; s.sendall(struct.pack(">I",len(data))+data)
                    n=struct.unpack(">I",s.recv(4))[0]; buf=b""
                    while len(buf)<n: buf+=s.recv(n-len(buf))
                    counts.append(buf.count(b"raft-msg")); s.close()
                assert max(counts)>=1 and sum(counts)>=2,counts
            finally: stop(p2)
        finally: stop(p1)
    check("raft subset election+replication 2 nodes",raft)
    def raft_failover():
        dirs=[tempfile.mkdtemp() for _ in range(3)]
        peers=["127.0.0.1:19392","127.0.0.1:19492","127.0.0.1:19592"]
        procs=[]
        try:
            for i,d in enumerate(dirs):
                others=",".join(p for j,p in enumerate(peers) if j!=i)
                procs.append(start(d,kafka=19393+i*100,aws=18553+i*10,admin=19390+i*100,native=19392+i*100,
                                   extra=f'raft_id = {i+1}\nraft_peers = "{others}"\nraft_token = "peer-secret"\n'))
            time.sleep(4)
            def produce(port):
                s=socket.create_connection(("127.0.0.1",port))
                data=b"PRODUCE raft-fo 0 0\nbefore"; s.sendall(struct.pack(">I",len(data))+data)
                n=struct.unpack(">I",s.recv(4))[0]; buf=b""
                while len(buf)<n: buf+=s.recv(n-len(buf))
                s.close(); return buf
            leader=None
            for port in (19392,19492,19592):
                if produce(port).startswith(b"OK"):
                    leader=port; break
            assert leader, "no leader"
            stop(procs[[19392,19492,19592].index(leader)])
            time.sleep(4)
            survivors=[p for p in (19392,19492,19592) if p!=leader]
            wrote=False
            for port in survivors:
                data=b"PRODUCE raft-fo 0 0\nafter"
                s=socket.create_connection(("127.0.0.1",port))
                s.sendall(struct.pack(">I",len(data))+data)
                n=struct.unpack(">I",s.recv(4))[0]; buf=b""
                while len(buf)<n: buf+=s.recv(n-len(buf))
                s.close()
                if buf.startswith(b"OK"): wrote=True
            assert wrote, "failover produce failed"
        finally:
            for p in procs:
                try: stop(p)
                except Exception: pass
    check("raft 3-node failover after leader stop",raft_failover)
    failed=[n for n,ok in results if not ok]
    print(f"\n{len(results)-len(failed)}/{len(results)} extra checks passed")
    sys.exit(1 if failed else 0)
if __name__=="__main__": main()
