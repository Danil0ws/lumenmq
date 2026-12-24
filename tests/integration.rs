#![allow(clippy::field_reassign_with_default)]
use lumenmq::broker::Broker;
use lumenmq::config::{Config, Listener};
use lumenmq::kafka::{decode_record_batch, encode_record_batch, handle_request, Reader, Writer};
use lumenmq::storage::Record;
use std::io::{Read, Write};
use std::net::TcpStream;

fn temp_cfg(name: &str) -> Config {
    let base_port: u16 = match name {
        "native" => 19092,
        "aws" => 19192,
        _ => 19292,
    };
    let dir = std::env::temp_dir().join(format!("lumenmq-test-{}-{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = Config::default();
    cfg.data_dir = dir.to_string_lossy().into_owned();
    cfg.segment_bytes = 16 * 1024;
    cfg.listeners = vec![
        Listener {
            name: "native".into(),
            bind: format!("127.0.0.1:{base_port}"),
            protocol: "lumen".into(),
            ..Default::default()
        },
        Listener {
            name: "aws".into(),
            bind: format!("127.0.0.1:{}", base_port + 1),
            protocol: "aws-http".into(),
            ..Default::default()
        },
        Listener {
            name: "admin".into(),
            bind: format!("127.0.0.1:{}", base_port + 2),
            protocol: "http".into(),
            ..Default::default()
        },
    ];
    cfg
}
fn http(port: u16, body: &str) -> String {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    write!(s, "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{}", body.len(), body).unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    resp
}
fn http_get(port: u16, path: &str) -> String {
    http_get_token(port, path, None)
}
fn http_get_token(port: u16, path: &str, token: Option<&str>) -> String {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    match token {
        Some(t) => write!(
            s,
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nX-Admin-Token: {t}\r\n\r\n"
        )
        .unwrap(),
        None => write!(s, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap(),
    }
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    resp
}
fn native_ping(stream: &mut TcpStream) {
    let header = b"PING\n";
    stream
        .write_all(&(header.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(header).unwrap();
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let n = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; n];
    stream.read_exact(&mut buf).unwrap();
    assert!(String::from_utf8_lossy(&buf).contains("pong"));
}

#[test]
fn storage_append_fetch_recovery() {
    let cfg = temp_cfg("storage");
    let dir = cfg.data_dir.clone();
    {
        let b = Broker::open(cfg.clone()).unwrap();
        b.create_topic("orders", 2).unwrap();
        for i in 0..100 {
            b.produce(
                "orders",
                0,
                format!("k{i}").into_bytes(),
                format!("v{i}").into_bytes(),
                vec![],
            )
            .unwrap();
        }
        let recs = b.fetch("orders", 0, 90, 20, 1 << 20);
        assert_eq!(recs.len(), 10);
        let stored = String::from_utf8_lossy(&recs[0].value);
        assert!(stored.contains("\"specversion\":\"1.0\""), "{stored}");
        assert!(stored.contains("v90"), "{stored}");
        b.commit_offset("g1", "orders", 0, 42);
    }
    // Corrupt tail -> recovery truncates at first invalid record.
    let log = std::path::Path::new(&dir).join("topics/orders/0/00000000000000000000.log");
    {
        let mut f = std::fs::OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(b"garbage-tail").unwrap();
    }
    let b = Broker::open(cfg).unwrap();
    assert_eq!(b.high_watermark("orders", 0), 100);
    assert_eq!(b.committed_offset("g1", "orders", 0), Some(42));
    assert_eq!(b.fetch("orders", 0, 0, 200, 1 << 20).len(), 100);
}

#[test]
fn native_protocol_roundtrip() {
    let broker = lumenmq::serve(temp_cfg("native")).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let mut s = TcpStream::connect("127.0.0.1:19092").unwrap();
    lumenmq::native::write_frame(&mut s, "CREATE events 1", &[]).unwrap();
    let (h, _) = lumenmq::native::read_frame(&mut s).unwrap().unwrap();
    assert!(h.starts_with("OK"), "{h}");
    lumenmq::native::write_frame(&mut s, "PRODUCE events 0 3", b"keyhello").unwrap();
    let (h, _) = lumenmq::native::read_frame(&mut s).unwrap().unwrap();
    assert_eq!(h, "OK 0 0");
    lumenmq::native::write_frame(&mut s, "FETCH events 0 0 10", &[]).unwrap();
    let (h, payload) = lumenmq::native::read_frame(&mut s).unwrap().unwrap();
    assert_eq!(h, "OK 1");
    assert!(payload.windows(5).any(|w| w == b"hello"));
    drop(broker);
}

#[test]
fn kafka_record_batch_roundtrip_1000() {
    let recs: Vec<Record> = (0..1000)
        .map(|i| Record {
            offset: i,
            timestamp: 1000 + i,
            key: format!("k{i}").into_bytes(),
            value: format!("value-{i}").into_bytes(),
            headers: vec![("h".into(), b"x".to_vec())],
        })
        .collect();
    let batch = encode_record_batch(&recs);
    let decoded = decode_record_batch(&batch).unwrap();
    assert_eq!(decoded.len(), 1000);
    assert_eq!(decoded[999].1, b"value-999");
    assert_eq!(decoded[0].2[0].0, "h");
}

#[test]
fn kafka_apis_produce_fetch_group() {
    let broker = Broker::open(temp_cfg("kafka")).unwrap();
    // ApiVersions v3 flexible
    let resp = handle_request(&broker, 18, 3, &[], "127.0.0.1", 9093);
    assert_eq!(i16::from_be_bytes(resp[0..2].try_into().unwrap()), 0);
    // CreateTopics v4
    let mut w = Writer::default();
    w.i32(1);
    w.string("t1");
    w.i32(1);
    w.i16(1);
    w.i32(0);
    w.i32(0);
    w.i32(5000);
    w.i8(0);
    let resp = handle_request(&broker, 19, 4, &w.b, "127.0.0.1", 9093);
    assert!(resp.windows(2).any(|x| x == [0, 0]));
    // Produce v7 with RecordBatch
    let batch = encode_record_batch(&[Record {
        offset: 0,
        timestamp: 1,
        key: b"k".to_vec(),
        value: b"hello-kafka".to_vec(),
        headers: vec![],
    }]);
    let mut w = Writer::default();
    w.string("");
    w.i16(1);
    w.i32(5000);
    w.i32(1);
    w.string("t1");
    w.i32(1);
    w.i32(0);
    w.bytes(&batch);
    // Produce v3+ transactional id is nullable string: -1
    let mut w = Writer::default();
    w.i16(-1);
    w.i16(1);
    w.i32(5000);
    w.i32(1);
    w.string("t1");
    w.i32(1);
    w.i32(0);
    w.bytes(&batch);
    let resp = handle_request(&broker, 0, 7, &w.b, "127.0.0.1", 9093);
    let mut r = Reader::new(&resp);
    assert_eq!(r.i32(), 1);
    // Fetch v11
    let mut w = Writer::default();
    w.i32(-1);
    w.i32(0);
    w.i32(1);
    w.i32(1048576);
    w.i8(0);
    w.i32(0);
    w.i32(-1);
    w.i32(1);
    w.string("t1");
    w.i32(1);
    w.i32(0);
    w.i32(-1);
    w.i64(0);
    w.i64(-1);
    w.i32(1048576);
    let resp = handle_request(&broker, 1, 11, &w.b, "127.0.0.1", 9093);
    assert!(
        resp.windows(11).any(|x| x == b"hello-kafka"),
        "fetch must contain produced value"
    );
    // Metadata v8
    let mut w = Writer::default();
    w.i32(1);
    w.string("t1");
    w.i8(0);
    w.i8(0);
    w.i8(0);
    let resp = handle_request(&broker, 3, 8, &w.b, "127.0.0.1", 9093);
    assert!(resp.windows(2).any(|x| x == b"t1"));
    // JoinGroup + SyncGroup + Heartbeat
    let mut w = Writer::default();
    w.string("g1");
    w.i32(10000);
    w.i32(10000);
    w.string("");
    w.i16(-1);
    w.string("consumer");
    w.i32(1);
    w.string("range");
    w.bytes(b"meta");
    let resp = handle_request(&broker, 11, 5, &w.b, "127.0.0.1", 9093);
    let mut r = Reader::new(&resp);
    let _throttle = r.i32();
    assert_eq!(r.i16(), 0);
    // InitProducerId (transactions subset) returns a producer id
    let mut w = Writer::default();
    w.nullable_string(Some("txn-test"));
    w.i32(10000);
    let resp = handle_request(&broker, 22, 0, &w.b, "127.0.0.1", 9093);
    let mut r = Reader::new(&resp);
    assert_eq!(r.i16(), 0);
    assert!(r.i64() > 0);
    // Truly unsupported API still returns UNSUPPORTED_VERSION (35)
    let resp = handle_request(&broker, 999, 0, &[], "127.0.0.1", 9093);
    assert!(resp.windows(2).any(|x| x == 35i16.to_be_bytes()));
}

#[test]
fn sqs_sns_http_flow() {
    let _broker = lumenmq::serve(temp_cfg("aws")).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let r = http(
        19193,
        "Action=CreateQueue&QueueName=jobs&Version=2012-11-05",
    );
    assert!(r.contains("QueueUrl"), "{r}");
    let r = http(
        19193,
        "Action=SendMessage&QueueUrl=http://x/000000000000/jobs&MessageBody=hello-sqs",
    );
    assert!(r.contains("MessageId"), "{r}");
    let r = http(
        19193,
        "Action=ReceiveMessage&QueueUrl=http://x/000000000000/jobs&MaxNumberOfMessages=1",
    );
    assert!(r.contains("hello-sqs"), "{r}");
    let receipt = r
        .split("<ReceiptHandle>")
        .nth(1)
        .unwrap()
        .split("</ReceiptHandle>")
        .next()
        .unwrap()
        .to_string();
    // Visibility: second receive before delete gets nothing new.
    let r2 = http(
        19193,
        "Action=ReceiveMessage&QueueUrl=http://x/000000000000/jobs",
    );
    assert!(!r2.contains("hello-sqs"), "{r2}");
    let r = http(
        19193,
        &format!(
            "Action=DeleteMessage&QueueUrl=http://x/000000000000/jobs&ReceiptHandle={receipt}"
        ),
    );
    assert!(r.contains("200"), "{r}");
    // SNS -> SQS subscription fanout
    http(19193, "Action=CreateTopic&Name=alerts");
    http(19193, "Action=Subscribe&TopicArn=arn:aws:sns:us-east-1:000000000000:alerts&Protocol=sqs&Endpoint=arn:aws:sqs:us-east-1:000000000000:jobs");
    let r = http(
        19193,
        "Action=Publish&TopicArn=arn:aws:sns:us-east-1:000000000000:alerts&Message=fanout-msg",
    );
    assert!(r.contains("MessageId"), "{r}");
    let r = http(
        19193,
        "Action=ReceiveMessage&QueueUrl=http://x/000000000000/jobs",
    );
    assert!(r.contains("fanout-msg"), "{r}");
    // Admin
    assert!(http_get(19194, "/healthz").contains("ok"));
    assert!(http_get(19194, "/readyz").contains("ready"));
    let m = http_get(19194, "/metrics");
    assert!(m.contains("lumenmq_produce_messages_total"), "{m}");
    assert!(m.contains("lumenmq_topics_total"));
}

fn kafka_frame(api: i16, version: i16, corr: i32, body: &[u8]) -> Vec<u8> {
    let mut w = Writer::default();
    w.i16(api);
    w.i16(version);
    w.i32(corr);
    w.string("itest");
    w.raw(body);
    let mut out = (w.b.len() as i32).to_be_bytes().to_vec();
    out.extend(w.b);
    out
}
fn kafka_rpc(stream: &mut TcpStream, api: i16, version: i16, corr: i32, body: &[u8]) -> Vec<u8> {
    stream
        .write_all(&kafka_frame(api, version, corr, body))
        .unwrap();
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let n = i32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; n];
    stream.read_exact(&mut buf).unwrap();
    buf
}

#[test]
fn kafka_sasl_required_and_empty_users_closed() {
    let mut empty = temp_cfg("sasl-empty");
    empty.listeners = vec![Listener {
        name: "kafka".into(),
        bind: "127.0.0.1:19393".into(),
        protocol: "kafka".into(),
        auth: "sasl".into(),
        ..Default::default()
    }];
    assert!(lumenmq::serve(empty).is_err());

    let mut cfg = temp_cfg("sasl");
    cfg.listeners = vec![
        Listener {
            name: "kafka".into(),
            bind: "127.0.0.1:19395".into(),
            protocol: "kafka".into(),
            auth: "sasl".into(),
            ..Default::default()
        },
        Listener {
            name: "admin".into(),
            bind: "127.0.0.1:19396".into(),
            protocol: "http".into(),
            ..Default::default()
        },
    ];
    cfg.sasl_users.insert("alice".into(), "wonderland".into());
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));

    let mut s = TcpStream::connect("127.0.0.1:19395").unwrap();
    let mut meta = Writer::default();
    meta.i32(0);
    let resp = kafka_rpc(&mut s, 3, 0, 1, &meta.b);
    assert!(
        resp.windows(2).any(|x| x == 58i16.to_be_bytes()),
        "unauthenticated metadata must fail: {resp:?}"
    );

    let mut s = TcpStream::connect("127.0.0.1:19395").unwrap();
    let mut hs = Writer::default();
    hs.string("PLAIN");
    let resp = kafka_rpc(&mut s, 17, 0, 2, &hs.b);
    assert_eq!(i16::from_be_bytes(resp[4..6].try_into().unwrap()), 0);
    let mut auth = Writer::default();
    auth.bytes(b"\0alice\0wrong");
    let resp = kafka_rpc(&mut s, 36, 0, 3, &auth.b);
    assert_eq!(i16::from_be_bytes(resp[4..6].try_into().unwrap()), 58);

    let mut s = TcpStream::connect("127.0.0.1:19395").unwrap();
    let mut hs = Writer::default();
    hs.string("PLAIN");
    let _ = kafka_rpc(&mut s, 17, 0, 4, &hs.b);
    let mut auth = Writer::default();
    auth.bytes(b"\0alice\0wonderland");
    let resp = kafka_rpc(&mut s, 36, 0, 5, &auth.b);
    assert_eq!(i16::from_be_bytes(resp[4..6].try_into().unwrap()), 0);
    let mut meta = Writer::default();
    meta.i32(0);
    let resp = kafka_rpc(&mut s, 3, 0, 6, &meta.b);
    assert!(
        !resp.windows(2).any(|x| x == 58i16.to_be_bytes()),
        "authenticated metadata must succeed: {resp:?}"
    );
}

#[test]
fn kafka_metadata_advertises_configured_host() {
    let mut cfg = temp_cfg("adv");
    cfg.advertised_host = "mq.staging.test".into();
    cfg.listeners = vec![Listener {
        name: "kafka".into(),
        bind: "0.0.0.0:19493".into(),
        protocol: "kafka".into(),
        ..Default::default()
    }];
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let mut s = TcpStream::connect("127.0.0.1:19493").unwrap();
    let mut meta = Writer::default();
    meta.i32(0);
    let resp = kafka_rpc(&mut s, 3, 0, 1, &meta.b);
    let text = String::from_utf8_lossy(&resp);
    assert!(text.contains("mq.staging.test"), "{text}");
    assert!(!text.contains("127.0.0.1"), "{text}");
}

#[test]
fn sqs_md5_and_ready_probe() {
    let mut cfg = temp_cfg("md5");
    cfg.listeners = vec![
        Listener {
            name: "aws".into(),
            bind: "127.0.0.1:19693".into(),
            protocol: "aws-http".into(),
            ..Default::default()
        },
        Listener {
            name: "admin".into(),
            bind: "127.0.0.1:19694".into(),
            protocol: "http".into(),
            ..Default::default()
        },
    ];
    let broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert!(http_get(19694, "/readyz").contains("200"));
    http(
        19693,
        "Action=CreateQueue&QueueName=md5q&Version=2012-11-05",
    );
    let r = http(
        19693,
        "Action=SendMessage&QueueUrl=http://x/000000000000/md5q&MessageBody=hello-sqs",
    );
    assert!(
        r.contains("ed617544a510d7a83f2d551dce6dd03c"),
        "real MD5 required: {r}"
    );
    broker.begin_shutdown();
    let ready = http_get(19694, "/readyz");
    assert!(
        ready.contains("503") || ready.contains("not ready"),
        "{ready}"
    );
}

#[test]
fn queue_url_https_when_tls_flag() {
    // Protocol helper is exercised through handle_aws https=true.
    let cfg = temp_cfg("https-url");
    let broker = Broker::open(cfg).unwrap();
    let req = lumenmq::http_aws::HttpRequest {
        method: "POST".into(),
        path: "/".into(),
        query: String::new(),
        headers: vec![(
            "content-type".into(),
            "application/x-www-form-urlencoded".into(),
        )],
        body: b"Action=CreateQueue&QueueName=secureq".to_vec(),
    };
    let (_st, _ct, body) =
        lumenmq::http_aws::handle_aws(&broker, &req, "none", "mq.staging.test:8443", true);
    assert!(
        body.contains("https://mq.staging.test:8443/000000000000/secureq"),
        "{body}"
    );
}

#[test]
fn kafka_apiversions_allowed_produce_blocked_before_sasl() {
    let mut cfg = temp_cfg("sasl-gate");
    cfg.listeners = vec![Listener {
        name: "kafka".into(),
        bind: "127.0.0.1:19793".into(),
        protocol: "kafka".into(),
        auth: "sasl".into(),
        ..Default::default()
    }];
    cfg.sasl_users.insert("alice".into(), "wonderland".into());
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let mut s = TcpStream::connect("127.0.0.1:19793").unwrap();
    let resp = kafka_rpc(&mut s, 18, 0, 1, &[]);
    assert_eq!(i16::from_be_bytes(resp[4..6].try_into().unwrap()), 0);
    let mut produce = Writer::default();
    produce.i16(-1);
    produce.i16(1);
    produce.i32(1000);
    produce.i32(0);
    let resp = kafka_rpc(&mut s, 0, 7, 2, &produce.b);
    assert!(
        resp.windows(2).any(|x| x == 58i16.to_be_bytes()),
        "produce before SASL must fail: {resp:?}"
    );
}

#[test]
fn sqs_advertises_host_and_receive_md5() {
    let mut cfg = temp_cfg("aws-adv");
    cfg.advertised_host = "mq.staging.test".into();
    cfg.listeners = vec![Listener {
        name: "aws".into(),
        bind: "0.0.0.0:19843".into(),
        protocol: "aws-http".into(),
        ..Default::default()
    }];
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let created = http(
        19843,
        "Action=CreateQueue&QueueName=advq&Version=2012-11-05",
    );
    assert!(
        created.contains("http://mq.staging.test:19843/000000000000/advq"),
        "{created}"
    );
    assert!(!created.contains("0.0.0.0"), "{created}");
    http(
        19843,
        "Action=SendMessage&QueueUrl=http://x/000000000000/advq&MessageBody=hello-sqs",
    );
    let recv = http(
        19843,
        "Action=ReceiveMessage&QueueUrl=http://x/000000000000/advq&MaxNumberOfMessages=1",
    );
    assert!(
        recv.contains("<MD5OfBody>ed617544a510d7a83f2d551dce6dd03c</MD5OfBody>"),
        "{recv}"
    );
}

#[test]
fn empty_sigv4_keys_refuse_start() {
    let mut cfg = temp_cfg("sigv4-empty");
    cfg.listeners = vec![Listener {
        name: "aws".into(),
        bind: "127.0.0.1:19844".into(),
        protocol: "aws-http".into(),
        auth: "sigv4".into(),
        ..Default::default()
    }];
    assert!(lumenmq::serve(cfg).is_err());
}

#[test]
fn healthz_fails_after_shutdown() {
    let mut cfg = temp_cfg("health-down");
    cfg.listeners = vec![Listener {
        name: "admin".into(),
        bind: "127.0.0.1:19890".into(),
        protocol: "http".into(),
        ..Default::default()
    }];
    let broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert!(http_get(19890, "/healthz").contains("200"));
    broker.begin_shutdown();
    let health = http_get(19890, "/healthz");
    assert!(
        health.contains("503") || health.contains("shutting down"),
        "{health}"
    );
}

#[test]
fn durable_txn_hides_uncommitted_after_restart() {
    let mut cfg = temp_cfg("txn-durable");
    cfg.listeners.clear();
    let dir = cfg.data_dir.clone();
    {
        let broker = Broker::open(cfg.clone()).unwrap();
        broker.create_topic("tx", 1).unwrap();
        broker.txns.lock().unwrap().insert(
            "t1".into(),
            lumenmq::broker::Txn {
                id: "t1".into(),
                producer_id: 42,
                epoch: 0,
                state: "ongoing".into(),
                partitions: vec![("tx".into(), 0)],
                groups: vec![],
                pending_offsets: vec![],
            },
        );
        broker
            .produce(
                "tx",
                0,
                b"k".to_vec(),
                b"secret".to_vec(),
                vec![("__lumen_txn_pid".into(), b"42:0".to_vec())],
            )
            .unwrap();
        broker.save_txns();
    }
    let broker = Broker::open(cfg).unwrap();
    let recs = broker.fetch("tx", 0, 0, 10, 1 << 20);
    assert_eq!(recs.len(), 1);
    assert!(!broker.committed_pids.lock().unwrap().contains(&(42, 0)));
    broker.finish_txn("t1", 0, false);
    assert!(broker.aborted_pids.lock().unwrap().contains(&(42, 0)));
    drop(broker);
    let broker = Broker::open(lumenmq::config::Config {
        data_dir: dir,
        ..temp_cfg("txn-durable-reopen")
    })
    .unwrap();
    assert!(broker.aborted_pids.lock().unwrap().contains(&(42, 0)));
}

#[test]
fn acl_enforce_denies_without_allow() {
    let mut cfg = temp_cfg("acl");
    cfg.acl_enforce = true;
    cfg.super_users = vec!["admin".into()];
    cfg.listeners = vec![
        Listener {
            name: "kafka".into(),
            bind: "127.0.0.1:19593".into(),
            protocol: "kafka".into(),
            auth: "sasl".into(),
            ..Default::default()
        },
        Listener {
            name: "admin".into(),
            bind: "127.0.0.1:19594".into(),
            protocol: "http".into(),
            ..Default::default()
        },
    ];
    cfg.sasl_users.insert("admin".into(), "admin-pw".into());
    cfg.sasl_users.insert("bob".into(), "bob-pw".into());
    let broker = lumenmq::serve(cfg).unwrap();
    assert!(broker.live_cfg().acl_enforce);
    broker.acls.lock().unwrap().push(lumenmq::broker::Acl {
        resource_type: 2,
        resource_name: "open-topic".into(),
        pattern_type: 3,
        principal: "User:bob".into(),
        host: "*".into(),
        operation: 2,
        permission: 3,
    });
    std::thread::sleep(std::time::Duration::from_millis(120));

    fn sasl_plain(stream: &mut TcpStream, user: &str, pass: &str) {
        let mut body = Writer::default();
        body.string("PLAIN");
        let _ = kafka_rpc(stream, 17, 0, 1, &body.b);
        let payload = format!("\0{user}\0{pass}");
        let mut auth = Writer::default();
        auth.i32(payload.len() as i32);
        auth.raw(payload.as_bytes());
        let resp = kafka_rpc(stream, 36, 0, 2, &auth.b);
        assert_eq!(i16::from_be_bytes(resp[4..6].try_into().unwrap()), 0);
    }

    let mut admin = TcpStream::connect("127.0.0.1:19593").unwrap();
    sasl_plain(&mut admin, "admin", "admin-pw");
    let mut create = Writer::default();
    create.i32(1);
    create.string("open-topic");
    create.i32(1);
    create.i16(1);
    create.i32(0);
    create.i32(0);
    create.i32(5000);
    let created = kafka_rpc(&mut admin, 19, 0, 3, &create.b);
    assert!(
        created.windows(2).any(|w| w == 0i16.to_be_bytes()),
        "{created:?}"
    );

    let mut bob = TcpStream::connect("127.0.0.1:19593").unwrap();
    sasl_plain(&mut bob, "bob", "bob-pw");
    let mut produce = Writer::default();
    produce.i16(-1);
    produce.i16(1);
    produce.i32(5000);
    produce.i32(1);
    produce.string("secret-topic");
    produce.i32(1);
    produce.i32(0);
    let batch = encode_record_batch(&[Record {
        offset: 0,
        timestamp: 1,
        key: b"k".to_vec(),
        value: b"nope".to_vec(),
        headers: vec![],
    }]);
    produce.bytes(&batch);
    let denied = kafka_rpc(&mut bob, 0, 3, 4, &produce.b);
    assert!(
        !broker.acl_allows("User:bob", 2, "secret-topic", 4),
        "acl_allows should deny bob on secret-topic"
    );
    assert!(
        denied.windows(2).any(|w| w == 29i16.to_be_bytes()),
        "bob must be denied on secret-topic: {denied:?}"
    );

    let mut produce_ok = Writer::default();
    produce_ok.i16(-1);
    produce_ok.i16(1);
    produce_ok.i32(5000);
    produce_ok.i32(1);
    produce_ok.string("open-topic");
    produce_ok.i32(1);
    produce_ok.i32(0);
    produce_ok.bytes(&batch);
    let allowed = kafka_rpc(&mut bob, 0, 3, 5, &produce_ok.b);
    assert!(
        !allowed.windows(2).any(|w| w == 29i16.to_be_bytes()),
        "bob must write open-topic: {allowed:?}"
    );
}

#[test]
fn packaging_files_exist() {
    let root = env!("CARGO_MANIFEST_DIR");
    for rel in [
        "Dockerfile",
        "config.staging.toml",
        "packaging/lumenmq.service",
        "docker-compose.yml",
        "deploy/compose/config.toml",
        "deploy/compose/smoke.py",
        "deploy/dashboard/index.html",
        "deploy/dashboard/server.py",
        ".github/workflows/docker-publish.yml",
    ] {
        let p = std::path::Path::new(root).join(rel);
        assert!(p.is_file(), "missing {rel}");
    }
    let docker = std::fs::read_to_string(std::path::Path::new(root).join("Dockerfile")).unwrap();
    assert!(!docker.contains("COPY config.staging.toml"));
    assert!(docker.contains("/etc/lumenmq/config.toml"));
    assert!(docker.contains("SIGTERM"));
    let unit =
        std::fs::read_to_string(std::path::Path::new(root).join("packaging/lumenmq.service"))
            .unwrap();
    assert!(unit.contains("ExecReload="));
    assert!(unit.contains("KillSignal=SIGTERM"));
}

#[test]
fn start_refuses_change_me_placeholder() {
    let dir = std::env::temp_dir().join(format!("lumenmq-changeme-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let cfg_path = dir.join("config.toml");
    std::fs::write(
        &cfg_path,
        format!(
            "data_dir = \"{}\"\nadmin_token = \"CHANGE_ME_ADMIN\"\n[[listeners]]\nname = \"admin\"\nbind = \"127.0.0.1:19790\"\nprotocol = \"http\"\n",
            dir.join("data").display()
        ),
    )
    .unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_lumenmq"))
        .args(["--config", cfg_path.to_str().unwrap()])
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!out.status.success(), "{text}");
    assert!(text.contains("CHANGE_ME"), "{text}");
}

#[test]
fn admin_metrics_and_debug_require_token() {
    let mut cfg = temp_cfg("admin-token");
    cfg.listeners = vec![Listener {
        name: "admin".into(),
        bind: "127.0.0.1:19791".into(),
        protocol: "http".into(),
        ..Default::default()
    }];
    cfg.admin_token = "hardening-admin".into();
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert!(http_get(19791, "/healthz").contains("ok"));
    for path in ["/metrics", "/debug/threads", "/debug/vars"] {
        let denied = http_get(19791, path);
        assert!(denied.contains("401"), "{path} {denied}");
        let allowed = http_get_token(19791, path, Some("hardening-admin"));
        assert!(allowed.contains("200"), "{path} {allowed}");
    }
}

#[test]
fn ensure_topic_returns_error_without_panic() {
    let cfg = temp_cfg("ensure-fail");
    let dir = cfg.data_dir.clone();
    let broker = Broker::open(cfg).unwrap();
    let topics = std::path::Path::new(&dir).join("topics");
    std::fs::remove_dir_all(&topics).unwrap();
    std::fs::write(&topics, b"not-a-directory").unwrap();
    let err = match broker.ensure_topic("disk-fail") {
        Ok(_) => panic!("ensure_topic should fail when topics path is a file"),
        Err(e) => e,
    };
    assert!(!err.is_empty(), "{err}");
    let produce_err = broker
        .produce("disk-fail", 0, b"k".to_vec(), b"v".to_vec(), vec![])
        .unwrap_err();
    assert!(!produce_err.is_empty(), "{produce_err}");
}

#[test]
fn accept_enforces_max_connections() {
    let mut cfg = temp_cfg("max-conn");
    cfg.max_connections = 1;
    cfg.listeners = vec![Listener {
        name: "native".into(),
        bind: "127.0.0.1:19792".into(),
        protocol: "lumen".into(),
        ..Default::default()
    }];
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let mut held = TcpStream::connect("127.0.0.1:19792").unwrap();
    native_ping(&mut held);
    let mut second = TcpStream::connect("127.0.0.1:19792").unwrap();
    second
        .set_read_timeout(Some(std::time::Duration::from_millis(500)))
        .unwrap();
    let mut buf = [0u8; 8];
    let n = second.read(&mut buf).unwrap_or(0);
    assert_eq!(
        n, 0,
        "second connection should be closed at max_connections"
    );
}

#[cfg(feature = "full")]
#[test]
fn auth_mtls_requires_client_certificate() {
    let dir = std::env::temp_dir().join(format!("lumenmq-mtls-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let d = dir.to_string_lossy().into_owned();
    let run = |args: &[&str]| {
        let out = std::process::Command::new("openssl")
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        &format!("{d}/ca.key"),
        "-out",
        &format!("{d}/ca.crt"),
        "-days",
        "2",
        "-subj",
        "/CN=LumenCA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
    ]);
    std::fs::write(format!("{d}/server.ext"), "subjectAltName=DNS:localhost\n").unwrap();
    std::fs::write(
        format!("{d}/client.ext"),
        "subjectAltName=DNS:client\nextendedKeyUsage=clientAuth\n",
    )
    .unwrap();
    run(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        &format!("{d}/server.key"),
        "-out",
        &format!("{d}/server.csr"),
        "-subj",
        "/CN=localhost",
    ]);
    run(&[
        "x509",
        "-req",
        "-in",
        &format!("{d}/server.csr"),
        "-CA",
        &format!("{d}/ca.crt"),
        "-CAkey",
        &format!("{d}/ca.key"),
        "-CAcreateserial",
        "-out",
        &format!("{d}/server.crt"),
        "-days",
        "2",
        "-extfile",
        &format!("{d}/server.ext"),
    ]);
    run(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        &format!("{d}/client.key"),
        "-out",
        &format!("{d}/client.csr"),
        "-subj",
        "/CN=client",
    ]);
    run(&[
        "x509",
        "-req",
        "-in",
        &format!("{d}/client.csr"),
        "-CA",
        &format!("{d}/ca.crt"),
        "-CAkey",
        &format!("{d}/ca.key"),
        "-CAcreateserial",
        "-out",
        &format!("{d}/client.crt"),
        "-days",
        "2",
        "-extfile",
        &format!("{d}/client.ext"),
    ]);

    let mut missing = temp_cfg("mtls-missing");
    missing.listeners = vec![Listener {
        name: "admin".into(),
        bind: "127.0.0.1:19793".into(),
        protocol: "http".into(),
        tls: "tls".into(),
        auth: "mtls".into(),
        cert: format!("{d}/server.crt"),
        key: format!("{d}/server.key"),
        ..Default::default()
    }];
    assert!(lumenmq::serve(missing).is_err());

    let mut cfg = temp_cfg("mtls-auth");
    cfg.listeners = vec![Listener {
        name: "admin".into(),
        bind: "127.0.0.1:19794".into(),
        protocol: "http".into(),
        tls: "tls".into(),
        auth: "mtls".into(),
        cert: format!("{d}/server.crt"),
        key: format!("{d}/server.key"),
        client_ca: format!("{d}/ca.crt"),
        ..Default::default()
    }];
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(150));

    let no_cert = std::process::Command::new("timeout")
        .args([
            "5",
            "openssl",
            "s_client",
            "-connect",
            "127.0.0.1:19794",
            "-servername",
            "localhost",
            "-CAfile",
            &format!("{d}/ca.crt"),
        ])
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    let no_cert_text = format!(
        "{}{}",
        String::from_utf8_lossy(&no_cert.stdout),
        String::from_utf8_lossy(&no_cert.stderr)
    );
    assert!(
        !no_cert_text.contains("HTTP/1.1 200") && !no_cert_text.contains("\nok\n"),
        "client without cert must not reach admin: {no_cert_text}"
    );

    let mut child = std::process::Command::new("timeout")
        .args([
            "5",
            "openssl",
            "s_client",
            "-connect",
            "127.0.0.1:19794",
            "-servername",
            "localhost",
            "-CAfile",
            &format!("{d}/ca.crt"),
            "-cert",
            &format!("{d}/client.crt"),
            "-key",
            &format!("{d}/client.key"),
            "-quiet",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write;
        let stdin = child.stdin.as_mut().unwrap();
        stdin
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
    }
    let out = child.wait_with_output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(text.contains("ok"), "{text}");
}

#[test]
fn sqs_message_attributes_roundtrip() {
    let mut cfg = temp_cfg("sqs-attrs");
    cfg.listeners[1].bind = "127.0.0.1:19944".into();
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    let created = http(19944, "Action=CreateQueue&QueueName=attr-q");
    assert!(created.contains("attr-q"), "{created}");
    let sent = http(
        19944,
        "Action=SendMessage&QueueName=attr-q&MessageBody=hello-attr&MessageAttribute.1.Name=Color&MessageAttribute.1.Value.DataType=String&MessageAttribute.1.Value.StringValue=blue",
    );
    assert!(sent.contains("MD5OfMessageAttributes"), "{sent}");
    let recv = http(
        19944,
        "Action=ReceiveMessage&QueueName=attr-q&MessageAttributeName.1=All&WaitTimeSeconds=1",
    );
    assert!(recv.contains("hello-attr"), "{recv}");
    assert!(recv.contains("Color"), "{recv}");
    assert!(recv.contains("blue"), "{recv}");
}

#[test]
fn smtp_auth_login_succeeds() {
    let listener = std::net::TcpListener::bind("127.0.0.1:12526").unwrap();
    std::thread::spawn(move || {
        let (s, _) = listener.accept().unwrap();
        let mut reader = std::io::BufReader::new(s.try_clone().unwrap());
        let mut w = s;
        let _ = w.write_all(b"220 fake\r\n");
        let mut login_step = 0u8;
        let mut in_data = false;
        loop {
            let mut line = String::new();
            if std::io::BufRead::read_line(&mut reader, &mut line).unwrap_or(0) == 0 {
                break;
            }
            if in_data {
                if line == ".\r\n" {
                    in_data = false;
                    let _ = w.write_all(b"250 ok\r\n");
                }
                continue;
            }
            if line.starts_with("EHLO") {
                let _ = w.write_all(b"250-fake\r\n250 AUTH LOGIN\r\n");
            } else if line.starts_with("AUTH LOGIN") {
                login_step = 1;
                let _ = w.write_all(b"334 VXNlcm5hbWU6\r\n");
            } else if login_step == 1 {
                login_step = 2;
                let _ = w.write_all(b"334 UGFzc3dvcmQ6\r\n");
            } else if login_step == 2 {
                login_step = 0;
                let _ = w.write_all(b"235 ok\r\n");
            } else if line.starts_with("DATA") {
                in_data = true;
                let _ = w.write_all(b"354 go\r\n");
            } else if line.starts_with("QUIT") {
                let _ = w.write_all(b"221 bye\r\n");
                break;
            } else {
                let _ = w.write_all(b"250 ok\r\n");
            }
        }
    });
    std::thread::sleep(std::time::Duration::from_millis(50));
    lumenmq::http_aws::smtp_send(lumenmq::http_aws::SmtpSend {
        host: "127.0.0.1",
        port: 12526,
        from: "a@test",
        to: "b@test",
        subject: "subj",
        body: "body",
        user: "lumen",
        password: "pw",
        tls_mode: "off",
        insecure: false,
    })
    .unwrap();
}

#[test]
fn raft_leader_replicates_and_follower_rejects_produce() {
    fn node(id: u64, native: u16, peer: u16, dir: &str) -> Config {
        let mut cfg = temp_cfg(dir);
        cfg.raft_id = id;
        cfg.raft_peers = format!("127.0.0.1:{peer}");
        cfg.raft_token = "peer-secret".into();
        cfg.listeners = vec![Listener {
            name: "native".into(),
            bind: format!("127.0.0.1:{native}"),
            protocol: "lumen".into(),
            ..Default::default()
        }];
        cfg
    }
    let _a = lumenmq::serve(node(1, 19992, 19982, "raft-a")).unwrap();
    let _b = lumenmq::serve(node(2, 19982, 19992, "raft-b")).unwrap();
    let mut ok_port = 0u16;
    let mut err_port = 0u16;
    for _ in 0..40 {
        ok_port = 0;
        err_port = 0;
        for port in [19992u16, 19982] {
            let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
            lumenmq::native::write_frame(&mut s, "PRODUCE raft-t 0 1", b"kmsg").unwrap();
            let (h, _) = lumenmq::native::read_frame(&mut s).unwrap().unwrap();
            if h.starts_with("OK") {
                ok_port = port;
            } else {
                assert!(h.contains("not leader"), "{h}");
                err_port = port;
            }
        }
        if ok_port != 0 && err_port != 0 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    assert!(ok_port != 0 && err_port != 0, "one leader and one follower");
    std::thread::sleep(std::time::Duration::from_millis(400));
    for port in [19992u16, 19982] {
        let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        lumenmq::native::write_frame(&mut s, "FETCH raft-t 0 0 10", &[]).unwrap();
        let (h, payload) = lumenmq::native::read_frame(&mut s).unwrap().unwrap();
        assert!(h.starts_with("OK"), "{port} {h}");
        assert!(
            payload.windows(3).any(|w| w == b"msg"),
            "{port} missing replica"
        );
    }
}

#[test]
fn cloudevents_normalize_and_schema_registry() {
    let mut cfg = temp_cfg("cloudevents");
    cfg.listeners.clear();
    let broker = Broker::open(cfg).unwrap();
    broker.create_topic("events", 1).unwrap();
    broker
        .produce("events", 0, b"k".to_vec(), b"{\"n\":1}".to_vec(), vec![])
        .unwrap();
    let recs = broker.fetch("events", 0, 0, 10, 1 << 20);
    let stored = String::from_utf8_lossy(&recs[0].value);
    assert!(stored.contains("\"specversion\":\"1.0\""), "{stored}");
    assert!(stored.contains("\"data\":{\"n\":1}"), "{stored}");

    let schema = r#"{"type":"record","name":"User","fields":[{"name":"id","type":"string"},{"name":"email","type":"string"}]}"#;
    let rec = broker
        .schemas
        .lock()
        .unwrap()
        .register(&broker.data_dir, "user", schema, "backward")
        .unwrap();
    let event = format!(
        "{{\"specversion\":\"1.0\",\"id\":\"1\",\"source\":\"/app\",\"type\":\"user.created\",\"dataschema\":\"lumenmq://schemas/ids/{}\",\"datacontenttype\":\"application/json\",\"data\":{{\"id\":\"u1\",\"email\":\"a@b.c\"}}}}",
        rec.id
    );
    broker
        .produce("events", 0, b"k".to_vec(), event.into_bytes(), vec![])
        .unwrap();
    let bad = format!(
        "{{\"specversion\":\"1.0\",\"id\":\"2\",\"source\":\"/app\",\"type\":\"user.created\",\"dataschema\":\"lumenmq://schemas/ids/{}\",\"datacontenttype\":\"application/json\",\"data\":{{\"id\":\"u1\"}}}}",
        rec.id
    );
    let err = broker
        .produce("events", 0, b"k".to_vec(), bad.into_bytes(), vec![])
        .unwrap_err();
    assert!(err.contains("missing field email"), "{err}");
}

#[test]
fn kafka_cloudevents_keeps_value_and_sets_headers() {
    let broker = Broker::open(temp_cfg("ce-kafka")).unwrap();
    broker.create_topic("t1", 1).unwrap();
    broker
        .produce(
            "t1",
            0,
            b"k".to_vec(),
            b"hello-kafka".to_vec(),
            vec![("__lumen_kafka".into(), b"1".to_vec())],
        )
        .unwrap();
    let recs = broker.fetch("t1", 0, 0, 10, 1 << 20);
    assert_eq!(recs[0].value, b"hello-kafka");
    assert!(recs[0]
        .headers
        .iter()
        .any(|(k, v)| k == "ce-specversion" && v == b"1.0"));
}

#[test]
fn sqs_fifo_and_auto_dlq() {
    let mut cfg = temp_cfg("fifo-dlq");
    cfg.sqs_retry_backoff_ms = 0;
    cfg.listeners[0].bind = "127.0.0.1:19892".into();
    cfg.listeners[1].bind = "127.0.0.1:19893".into();
    cfg.listeners[2].bind = "127.0.0.1:19894".into();
    let broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let created = http(
        19893,
        "Action=CreateQueue&QueueName=jobs.fifo&Attribute.1.Name=FifoQueue&Attribute.1.Value=true",
    );
    assert!(created.contains("jobs.fifo"), "{created}");
    let sent = http(
        19893,
        "Action=SendMessage&QueueName=jobs.fifo&MessageBody=one&MessageGroupId=g1&MessageDeduplicationId=d1",
    );
    assert!(sent.contains("MessageId"), "{sent}");
    let recv = http(
        19893,
        "Action=ReceiveMessage&QueueName=jobs.fifo&VisibilityTimeout=0",
    );
    assert!(recv.contains("one"), "{recv}");

    let cfg_note = http(19893, "Action=CreateQueue&QueueName=work");
    assert!(cfg_note.contains("work"), "{cfg_note}");
    http(
        19893,
        "Action=SendMessage&QueueName=work&MessageBody=poison",
    );
    for _ in 0..6 {
        let _ = http(
            19893,
            "Action=ReceiveMessage&QueueName=work&VisibilityTimeout=0",
        );
    }
    let dlq = http(
        19893,
        "Action=ReceiveMessage&QueueName=work-dlq&VisibilityTimeout=1",
    );
    assert!(dlq.contains("poison"), "{dlq}");
    drop(broker);
}
