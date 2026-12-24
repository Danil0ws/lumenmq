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
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    write!(s, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    resp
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
        assert_eq!(recs[0].value, b"v90");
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
fn packaging_files_exist() {
    let root = env!("CARGO_MANIFEST_DIR");
    for rel in [
        "Dockerfile",
        "config.staging.toml",
        "packaging/lumenmq.service",
    ] {
        let p = std::path::Path::new(root).join(rel);
        assert!(p.is_file(), "missing {rel}");
    }
    let docker = std::fs::read_to_string(std::path::Path::new(root).join("Dockerfile")).unwrap();
    assert!(docker.contains("config.staging.toml"));
    assert!(docker.contains("SIGTERM"));
    let unit =
        std::fs::read_to_string(std::path::Path::new(root).join("packaging/lumenmq.service"))
            .unwrap();
    assert!(unit.contains("ExecReload="));
    assert!(unit.contains("KillSignal=SIGTERM"));
}
