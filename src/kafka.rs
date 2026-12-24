//! Kafka wire-protocol subset. Flexible versions: ApiVersions v3–v4, Metadata v9,
//! Produce v9, Fetch v12, SaslAuthenticate v2. Incoming gzip/snappy/lz4/zstd batches
//! are decompressed. Fetch responses are currently rewritten as
//! uncompressed RecordBatch v2. CreateTopics reads replication_factor and ignores
//! it: this broker is single-replica and Metadata always advertises RF=1.
use crate::broker::{Acl, Broker, ConsumerGroup, GroupMember, Txn};
use crate::storage::Record;
use crate::util::{crc32c, now_ms};
use std::io::{self, Read, Write};
use std::sync::Arc;

pub struct Reader<'a> {
    b: &'a [u8],
    pub i: usize,
}
impl<'a> Reader<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Self { b, i: 0 }
    }
    pub fn i8(&mut self) -> i8 {
        let v = self.b.get(self.i).copied().unwrap_or(0) as i8;
        self.i += 1;
        v
    }
    pub fn i16(&mut self) -> i16 {
        let v = i16::from_be_bytes(
            self.b
                .get(self.i..self.i + 2)
                .unwrap_or(&[0, 0])
                .try_into()
                .unwrap(),
        );
        self.i += 2;
        v
    }
    pub fn i32(&mut self) -> i32 {
        let v = i32::from_be_bytes(
            self.b
                .get(self.i..self.i + 4)
                .unwrap_or(&[0; 4])
                .try_into()
                .unwrap(),
        );
        self.i += 4;
        v
    }
    pub fn i64(&mut self) -> i64 {
        let v = i64::from_be_bytes(
            self.b
                .get(self.i..self.i + 8)
                .unwrap_or(&[0; 8])
                .try_into()
                .unwrap(),
        );
        self.i += 8;
        v
    }
    pub fn bytes(&mut self, n: usize) -> Vec<u8> {
        let v = self.b.get(self.i..self.i + n).unwrap_or(&[]).to_vec();
        self.i += n;
        v
    }
    pub fn string(&mut self) -> Option<String> {
        let n = self.i16();
        if n < 0 {
            None
        } else {
            Some(String::from_utf8_lossy(&self.bytes(n as usize)).into_owned())
        }
    }
    pub fn nullable_bytes(&mut self) -> Option<Vec<u8>> {
        let n = self.i32();
        if n < 0 {
            None
        } else {
            Some(self.bytes(n as usize))
        }
    }
    pub fn varint(&mut self) -> i64 {
        let mut result = 0u64;
        let mut shift = 0;
        loop {
            let b = self.b.get(self.i).copied().unwrap_or(0);
            self.i += 1;
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                break;
            }
        }
        ((result >> 1) as i64) ^ -((result & 1) as i64)
    }
    pub fn uvarint(&mut self) -> u64 {
        let mut r = 0u64;
        let mut sh = 0;
        loop {
            let b = self.b.get(self.i).copied().unwrap_or(0);
            self.i += 1;
            r |= ((b & 0x7f) as u64) << sh;
            if b & 0x80 == 0 || sh > 63 {
                break;
            }
            sh += 7;
        }
        r
    }
    pub fn compact_len(&mut self) -> Option<usize> {
        let n = self.uvarint();
        if n == 0 {
            None
        } else {
            Some((n - 1) as usize)
        }
    }
    pub fn compact_string(&mut self) -> Option<String> {
        let n = self.compact_len()?;
        Some(String::from_utf8_lossy(&self.bytes(n)).into_owned())
    }
    pub fn compact_bytes(&mut self) -> Option<Vec<u8>> {
        let n = self.compact_len()?;
        Some(self.bytes(n))
    }
    pub fn skip_tagged(&mut self) {
        let n = self.uvarint();
        for _ in 0..n {
            let _tag = self.uvarint();
            let sz = self.uvarint() as usize;
            self.i += sz;
        }
    }
    pub fn remaining(&self) -> usize {
        self.b.len().saturating_sub(self.i)
    }
}
#[derive(Default)]
pub struct Writer {
    pub b: Vec<u8>,
}
impl Writer {
    pub fn i8(&mut self, v: i8) {
        self.b.push(v as u8);
    }
    pub fn i16(&mut self, v: i16) {
        self.b.extend(v.to_be_bytes());
    }
    pub fn i32(&mut self, v: i32) {
        self.b.extend(v.to_be_bytes());
    }
    pub fn i64(&mut self, v: i64) {
        self.b.extend(v.to_be_bytes());
    }
    pub fn raw(&mut self, v: &[u8]) {
        self.b.extend(v);
    }
    pub fn string(&mut self, s: &str) {
        self.i16(s.len() as i16);
        self.raw(s.as_bytes());
    }
    pub fn nullable_string(&mut self, s: Option<&str>) {
        match s {
            Some(s) => self.string(s),
            None => self.i16(-1),
        }
    }
    pub fn bytes(&mut self, v: &[u8]) {
        self.i32(v.len() as i32);
        self.raw(v);
    }
    pub fn nullable_bytes(&mut self, v: Option<&[u8]>) {
        match v {
            Some(v) => self.bytes(v),
            None => self.i32(-1),
        }
    }
    pub fn varint(&mut self, v: i64) {
        let mut u = ((v << 1) ^ (v >> 63)) as u64;
        loop {
            let mut byte = (u & 0x7f) as u8;
            u >>= 7;
            if u != 0 {
                byte |= 0x80;
            }
            self.b.push(byte);
            if u == 0 {
                break;
            }
        }
    }
    pub fn uvarint(&mut self, mut u: u64) {
        loop {
            let mut byte = (u & 0x7f) as u8;
            u >>= 7;
            if u != 0 {
                byte |= 0x80;
            }
            self.b.push(byte);
            if u == 0 {
                break;
            }
        }
    }
    pub fn compact_string(&mut self, s: &str) {
        self.uvarint(s.len() as u64 + 1);
        self.raw(s.as_bytes());
    }
    pub fn compact_nullable_string(&mut self, s: Option<&str>) {
        match s {
            Some(s) => self.compact_string(s),
            None => self.uvarint(0),
        }
    }
    pub fn compact_bytes(&mut self, v: &[u8]) {
        self.uvarint(v.len() as u64 + 1);
        self.raw(v);
    }
    pub fn compact_array_len(&mut self, n: usize) {
        self.uvarint(n as u64 + 1);
    }
    pub fn tagged(&mut self) {
        self.uvarint(0);
    }
}

pub const APIS: &[(i16, i16, i16)] = &[
    (0, 0, 9),
    (1, 0, 12),
    (2, 0, 5),
    (3, 0, 9),
    (8, 0, 5),
    (9, 0, 5),
    (10, 0, 2),
    (11, 0, 5),
    (12, 0, 3),
    (13, 0, 3),
    (14, 0, 3),
    (15, 0, 4),
    (16, 0, 2),
    (17, 0, 1),
    (18, 0, 4),
    (19, 0, 4),
    (20, 0, 3),
    (22, 0, 1),
    (24, 0, 2),
    (25, 0, 2),
    (26, 0, 2),
    (28, 0, 2),
    (29, 1, 1),
    (30, 1, 1),
    (31, 1, 1),
    (32, 0, 3),
    (36, 0, 2),
];

pub fn encode_record_batch(records: &[Record]) -> Vec<u8> {
    if records.is_empty() {
        return Vec::new();
    }
    let mut body = Writer::default();
    body.i16(0); // attributes: no compression
    body.i32((records.len() - 1) as i32);
    body.i64(records[0].timestamp);
    body.i64(records.iter().map(|r| r.timestamp).max().unwrap_or(0));
    body.i64(-1);
    body.i16(-1);
    body.i32(-1);
    body.i32(records.len() as i32);
    for (idx, r) in records.iter().enumerate() {
        let mut rec = Writer::default();
        rec.i8(0);
        rec.varint(0);
        rec.varint(idx as i64);
        rec.varint(r.key.len() as i64);
        rec.raw(&r.key);
        rec.varint(r.value.len() as i64);
        rec.raw(&r.value);
        rec.varint(r.headers.len() as i64);
        for (k, v) in &r.headers {
            rec.varint(k.len() as i64);
            rec.raw(k.as_bytes());
            rec.varint(v.len() as i64);
            rec.raw(v);
        }
        body.varint(rec.b.len() as i64);
        body.raw(&rec.b);
    }
    let mut out = Writer::default();
    out.i64(records[0].offset);
    out.i32((4 + 1 + 4 + body.b.len()) as i32); // batchLength
    out.i32(-1);
    out.i8(2);
    out.i32(crc32c(&body.b) as i32);
    out.raw(&body.b);
    out.b
}
fn read_record(r: &mut Reader) -> (Vec<u8>, Vec<u8>, Vec<(String, Vec<u8>)>) {
    let _len = r.varint();
    let _a = r.i8();
    let _ts = r.varint();
    let _off = r.varint();
    let klen = r.varint();
    let key = if klen < 0 {
        Vec::new()
    } else {
        r.bytes(klen as usize)
    };
    let vlen = r.varint();
    let value = if vlen < 0 {
        Vec::new()
    } else {
        r.bytes(vlen as usize)
    };
    let hn = r.varint();
    let mut headers = Vec::new();
    for _ in 0..hn.max(0) {
        let l = r.varint();
        let k = String::from_utf8_lossy(&r.bytes(l.max(0) as usize)).into_owned();
        let l = r.varint();
        let v = if l < 0 {
            Vec::new()
        } else {
            r.bytes(l as usize)
        };
        headers.push((k, v));
    }
    (key, value, headers)
}
pub struct BatchInfo {
    pub records: Vec<(Vec<u8>, Vec<u8>, Vec<(String, Vec<u8>)>)>,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub transactional: bool,
}
pub fn decode_batches(data: &[u8]) -> Result<Vec<BatchInfo>, i16> {
    // Implemented by decode_record_batch_full below.
    decode_record_batch_full(data)
}
pub fn decode_record_batch(
    data: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>, Vec<(String, Vec<u8>)>)>, i16> {
    Ok(decode_batches(data)?
        .into_iter()
        .flat_map(|b| b.records)
        .collect())
}
fn decode_record_batch_full(data: &[u8]) -> Result<Vec<BatchInfo>, i16> {
    let mut r = Reader::new(data);
    let mut out: Vec<BatchInfo> = Vec::new();
    while r.remaining() >= 61 {
        let _base = r.i64();
        let batch_len = r.i32() as usize;
        let batch_start = r.i;
        let _epoch = r.i32();
        let magic = r.i8();
        if magic == 2 {
            let _crc = r.i32();
            let attrs = r.i16();
            let codec = attrs & 0x7;
            let _last_delta = r.i32();
            let _base_ts = r.i64();
            let _max_ts = r.i64();
            let pid = r.i64();
            let pepoch = r.i16();
            let seq = r.i32();
            let count = r.i32();
            if codec != 0 {
                // Compressed records region: rest of batch after header (61-12=49 bytes from batch_start... header consumed)
                let rec_start = r.i;
                let rec_end = (batch_start + batch_len).min(data.len());
                let plain = crate::codec::decompress(codec, &data[rec_start..rec_end])
                    .map_err(|_| 76i16)?;
                let mut rr = Reader::new(&plain);
                let mut recs = Vec::new();
                for _ in 0..count.max(0) {
                    recs.push(read_record(&mut rr));
                }
                out.push(BatchInfo {
                    records: recs,
                    producer_id: pid,
                    producer_epoch: pepoch,
                    base_sequence: seq,
                    transactional: attrs & 0x10 != 0,
                });
                r.i = batch_start + batch_len;
                continue;
            }
            let mut recs = Vec::new();
            for _ in 0..count.max(0) {
                recs.push(read_record(&mut r));
            }
            out.push(BatchInfo {
                records: recs,
                producer_id: pid,
                producer_epoch: pepoch,
                base_sequence: seq,
                transactional: attrs & 0x10 != 0,
            });
        } else {
            // MessageSet v0/v1 legacy decode
            let mut mr = Reader::new(&data[batch_start - 12..]);
            let _off = mr.i64();
            let size = mr.i32() as usize;
            let end = mr.i + size;
            let _crc = mr.i32();
            let m = mr.i8();
            let _attrs = mr.i8();
            if m == 1 {
                let _ts = mr.i64();
            }
            let key = mr.nullable_bytes().unwrap_or_default();
            let value = mr.nullable_bytes().unwrap_or_default();
            out.push(BatchInfo {
                records: vec![(key, value, vec![])],
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                transactional: false,
            });
            r.i = batch_start - 12 + 8 + 4 + size;
            let _ = end;
            continue;
        }
        r.i = batch_start + batch_len;
    }
    Ok(out)
}

thread_local! {
    static PRINCIPAL: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}
fn current_principal() -> String {
    PRINCIPAL.with(|p| p.borrow().clone())
}
fn acl_ok(broker: &Arc<Broker>, resource_type: i8, resource: &str, operation: i8) -> bool {
    broker.acl_allows(&current_principal(), resource_type, resource, operation)
}
fn error_response(api: i16, version: i16, code: i16) -> Vec<u8> {
    let mut w = Writer::default();
    match api {
        18 => {
            w.i16(code);
            w.i32(0);
            if version >= 1 {
                w.i32(0);
            }
        }
        _ => {
            w.i32(0);
            w.i16(code);
        }
    }
    w.b
}

fn metadata_flexible(broker: &Arc<Broker>, body: &[u8], host: &str, port: i32) -> Vec<u8> {
    if !acl_ok(broker, 4, "kafka-cluster", 8) {
        return error_response(3, 9, 31);
    }
    let mut r = Reader::new(body);
    let mut w = Writer::default();
    let n = r.compact_len();
    let mut requested = Vec::new();
    if let Some(n) = n {
        for _ in 0..n {
            if let Some(s) = r.compact_string() {
                requested.push(s);
            }
            r.skip_tagged();
        }
    }
    if requested.is_empty() {
        requested = broker.topic_names();
    }
    for t in &requested {
        if let Err(e) = broker.ensure_topic(t) {
            crate::obs::log("warn", "kafka", &format!("ensure_topic {t}: {e}"), "");
        }
    }
    w.i32(0);
    w.compact_array_len(1);
    w.i32(0);
    w.compact_string(host);
    w.i32(port);
    w.compact_nullable_string(None);
    w.tagged();
    w.compact_nullable_string(Some("lumenmq"));
    w.i32(0);
    w.compact_array_len(requested.len());
    for t in &requested {
        w.i16(0);
        w.compact_string(t);
        w.i8(0);
        let parts = broker.partitions_of(t).max(1);
        w.compact_array_len(parts as usize);
        for p in 0..parts {
            w.i16(0);
            w.i32(p);
            w.i32(0);
            w.i32(0);
            w.compact_array_len(1);
            w.i32(0);
            w.compact_array_len(1);
            w.i32(0);
            w.compact_array_len(0);
            w.tagged();
        }
        w.i32(-2147483648);
        w.tagged();
    }
    w.i32(-2147483648);
    w.tagged();
    w.b
}
fn produce_flexible(broker: &Arc<Broker>, body: &[u8]) -> Vec<u8> {
    let mut r = Reader::new(body);
    let mut w = Writer::default();
    let txn = r.compact_string();
    let _acks = r.i16();
    let _timeout = r.i32();
    let n = r.compact_len().unwrap_or(0);
    let mut results = Vec::new();
    for _ in 0..n {
        let topic = r.compact_string().unwrap_or_default();
        let pn = r.compact_len().unwrap_or(0);
        let mut pres = Vec::new();
        for _ in 0..pn {
            let partition = r.i32();
            let set = r.compact_bytes().unwrap_or_default();
            r.skip_tagged();
            if !acl_ok(broker, 2, &topic, 4) {
                pres.push((partition, 29, -1));
            } else {
                pres.push(produce_set(broker, &topic, partition, &set, txn.as_deref()));
            }
        }
        r.skip_tagged();
        results.push((topic, pres));
    }
    w.compact_array_len(results.len());
    for (topic, pres) in results {
        w.compact_string(&topic);
        w.compact_array_len(pres.len());
        for (p, err, base) in pres {
            w.i32(p);
            w.i16(err);
            w.i64(base);
            w.i64(now_ms());
            w.i64(0);
            w.compact_array_len(0);
            w.compact_nullable_string(None);
            w.tagged();
        }
        w.tagged();
    }
    w.i32(0);
    w.tagged();
    w.b
}
fn produce_set(
    broker: &Arc<Broker>,
    topic: &str,
    partition: i32,
    set: &[u8],
    txn: Option<&str>,
) -> (i32, i16, i64) {
    match decode_batches(set) {
        Ok(batches) => {
            let mut base = -1i64;
            let mut err = 0i16;
            for batch in batches {
                // Idempotent dedup: same pid+base_sequence already stored -> return original base.
                if batch.producer_id >= 0 && batch.base_sequence >= 0 {
                    let key = (batch.producer_id, topic.to_string(), partition);
                    let seen = broker.producer_seq.lock().unwrap();
                    if let Some(&(seq, off)) = seen.get(&key) {
                        if batch.base_sequence <= seq {
                            if base < 0 {
                                base = off;
                            }
                            continue;
                        }
                    }
                    drop(seen);
                }
                let mut first_off = -1i64;
                for (k, v, mut h) in batch.records {
                    if batch.transactional || txn.is_some() {
                        h.push((
                            "__lumen_txn_pid".into(),
                            format!("{}:{}", batch.producer_id, batch.producer_epoch).into_bytes(),
                        ));
                    }
                    h.push(("__lumen_kafka".into(), b"1".to_vec()));
                    if !h
                        .iter()
                        .any(|(name, _)| name.eq_ignore_ascii_case("traceparent"))
                    {
                        let ctx = crate::otel::context("");
                        h.push(("traceparent".into(), ctx.traceparent.into_bytes()));
                    }
                    match broker.produce(topic, partition, k, v, h) {
                        Ok((_, off)) => {
                            if base < 0 {
                                base = off;
                            }
                            if first_off < 0 {
                                first_off = off;
                            }
                        }
                        Err(e) if e.contains("not leader") => err = 6,
                        Err(_) => err = 2,
                    }
                }
                if batch.producer_id >= 0 && batch.base_sequence >= 0 && first_off >= 0 {
                    broker.producer_seq.lock().unwrap().insert(
                        (batch.producer_id, topic.to_string(), partition),
                        (batch.base_sequence, first_off),
                    );
                    broker.save_txns();
                }
            }
            (partition, err, base)
        }
        Err(code) => (partition, code, -1),
    }
}
fn fetch_flexible(broker: &Arc<Broker>, body: &[u8]) -> Vec<u8> {
    let mut r = Reader::new(body);
    let mut w = Writer::default();
    let _replica = r.i32();
    let max_wait = r.i32() as i64;
    let min_bytes = r.i32();
    let _max = r.i32();
    let isolation = r.i8();
    let _sess = r.i32();
    let _epoch = r.i32();
    #[derive(Clone)]
    struct Q {
        topic: String,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    }
    let mut reqs = Vec::new();
    let n = r.compact_len().unwrap_or(0);
    for _ in 0..n {
        let topic = r.compact_string().unwrap_or_default();
        let pn = r.compact_len().unwrap_or(0);
        for _ in 0..pn {
            let partition = r.i32();
            let _le = r.i32();
            let offset = r.i64();
            let _lfe = r.i32();
            let _ls = r.i64();
            let max_bytes = r.i32();
            r.skip_tagged();
            reqs.push(Q {
                topic: topic.clone(),
                partition,
                offset,
                max_bytes,
            });
        }
        r.skip_tagged();
    }
    if reqs.iter().any(|q| !acl_ok(broker, 2, &q.topic, 3)) {
        return error_response(1, 12, 29);
    }
    let deadline = now_ms() + max_wait.clamp(0, 30000);
    let fetch_all = |broker: &Arc<Broker>| {
        reqs.iter()
            .map(|q| {
                (
                    q.clone(),
                    filter_txn(
                        broker,
                        broker.fetch(
                            &q.topic,
                            q.partition,
                            q.offset,
                            10000,
                            q.max_bytes.max(1024) as usize,
                        ),
                        isolation,
                    ),
                )
            })
            .collect::<Vec<_>>()
    };
    let mut results = fetch_all(broker);
    while results
        .iter()
        .map(|(_, x)| x.iter().map(|y| y.value.len()).sum::<usize>())
        .sum::<usize>()
        < min_bytes.max(1) as usize
        && now_ms() < deadline
    {
        std::thread::sleep(std::time::Duration::from_millis(10));
        results = fetch_all(broker);
    }
    w.i32(0);
    w.i16(0);
    w.i32(0);
    let mut topics: Vec<String> = Vec::new();
    for (q, _) in &results {
        if !topics.contains(&q.topic) {
            topics.push(q.topic.clone());
        }
    }
    w.compact_array_len(topics.len());
    for topic in topics {
        w.compact_string(&topic);
        let parts: Vec<_> = results.iter().filter(|(q, _)| q.topic == topic).collect();
        w.compact_array_len(parts.len());
        for (q, recs) in parts {
            w.i32(q.partition);
            w.i16(0);
            w.i64(broker.high_watermark(&q.topic, q.partition));
            w.i64(broker.high_watermark(&q.topic, q.partition));
            w.i64(broker.earliest(&q.topic, q.partition));
            w.uvarint(0); // aborted transactions compact nullable array = null
            w.i32(-1);
            let batch = encode_record_batch(recs);
            w.compact_bytes(&batch);
            w.tagged();
        }
        w.tagged();
    }
    w.tagged();
    w.b
}
fn filter_txn(broker: &Arc<Broker>, recs: Vec<Record>, isolation: i8) -> Vec<Record> {
    recs.into_iter()
        .filter(|r| {
            let pid = r
                .headers
                .iter()
                .find(|(k, _)| k == "__lumen_txn_pid")
                .and_then(|(_, v)| {
                    let s = String::from_utf8_lossy(v);
                    let mut it = s.split(':');
                    Some((
                        it.next()?.parse::<i64>().ok()?,
                        it.next().and_then(|x| x.parse::<i16>().ok()).unwrap_or(0),
                    ))
                });
            if r.headers.iter().any(|(k, _)| k == "__lumen_txn_marker") {
                return false;
            }
            match pid {
                None => true,
                Some(pid) => {
                    if broker.aborted_pids.lock().unwrap().contains(&pid) {
                        return false;
                    }
                    if isolation == 1 && !broker.committed_pids.lock().unwrap().contains(&pid) {
                        return false;
                    }
                    true
                }
            }
        })
        .map(|mut r| {
            r.headers
                .retain(|(k, _)| k != "__lumen_txn_pid" && k != "__lumen_txn_marker");
            r
        })
        .collect()
}
pub fn is_flexible(api: i16, version: i16) -> bool {
    matches!(
        (api, version),
        (18, 3..) | (3, 9..) | (0, 9..) | (1, 12..) | (36, 2..)
    )
}
pub fn handle_request(
    broker: &Arc<Broker>,
    api: i16,
    version: i16,
    body: &[u8],
    host: &str,
    port: i32,
) -> Vec<u8> {
    if api == 3 && version >= 9 {
        return metadata_flexible(broker, body, host, port);
    }
    if api == 0 && version >= 9 {
        return produce_flexible(broker, body);
    }
    if api == 1 && version >= 12 {
        return fetch_flexible(broker, body);
    }
    let mut r = Reader::new(body);
    let mut w = Writer::default();
    match api {
        18 => {
            // ApiVersions
            if version >= 3 {
                w.i16(0);
                w.uvarint(APIS.len() as u64 + 1);
                for &(k, mn, mx) in APIS {
                    w.i16(k);
                    w.i16(mn);
                    w.i16(mx);
                    w.tagged();
                }
                w.i32(0);
                w.tagged();
            } else {
                w.i16(0);
                w.i32(APIS.len() as i32);
                for &(k, mn, mx) in APIS {
                    w.i16(k);
                    w.i16(mn);
                    w.i16(mx);
                }
                if version >= 1 {
                    w.i32(0);
                }
            }
        }
        3 => {
            // Metadata
            if !acl_ok(broker, 4, "kafka-cluster", 8) {
                return error_response(3, version, 31);
            }
            let n = r.i32();
            let mut requested: Vec<String> = Vec::new();
            for _ in 0..n.max(0) {
                if let Some(s) = r.string() {
                    requested.push(s);
                }
            }
            if requested.is_empty() {
                requested = broker.topic_names();
            }
            for t in &requested {
                if let Err(e) = broker.ensure_topic(t) {
                    crate::obs::log("warn", "kafka", &format!("ensure_topic {t}: {e}"), "");
                }
            }
            if version >= 3 {
                w.i32(0);
            }
            w.i32(1);
            w.i32(0);
            w.string(host);
            w.i32(port);
            if version >= 1 {
                w.nullable_string(None);
            }
            if version >= 2 {
                w.nullable_string(Some("lumenmq"));
            }
            if version >= 1 {
                w.i32(0);
            } // controller
            w.i32(requested.len() as i32);
            for t in &requested {
                w.i16(0);
                w.string(t);
                if version >= 1 {
                    w.i8(0);
                }
                let parts = broker.partitions_of(t).max(1);
                w.i32(parts);
                for p in 0..parts {
                    w.i16(0);
                    w.i32(p);
                    w.i32(0);
                    if version >= 7 {
                        w.i32(0);
                    } // leader epoch
                    w.i32(1);
                    w.i32(0);
                    w.i32(1);
                    w.i32(0);
                    if version >= 5 {
                        w.i32(0);
                    } // offline replicas
                }
                if version >= 8 {
                    w.i32(-2147483648);
                } // topic authorized ops
            }
            if version >= 8 {
                w.i32(-2147483648);
            }
        }
        0 => {
            // Produce
            let txn_id = if version >= 3 { r.string() } else { None };
            let _acks = r.i16();
            let _timeout = r.i32();
            let n = r.i32();
            let mut results: Vec<(String, Vec<(i32, i16, i64)>)> = Vec::new();
            for _ in 0..n.max(0) {
                let topic = r.string().unwrap_or_default();
                let pn = r.i32();
                let mut pres = Vec::new();
                for _ in 0..pn.max(0) {
                    let partition = r.i32();
                    let set = r.nullable_bytes().unwrap_or_default();
                    if !acl_ok(broker, 2, &topic, 4) {
                        pres.push((partition, 29, -1));
                    } else {
                        pres.push(produce_set(
                            broker,
                            &topic,
                            partition,
                            &set,
                            txn_id.as_deref(),
                        ));
                    }
                }
                results.push((topic, pres));
            }
            w.i32(results.len() as i32);
            for (topic, pres) in results {
                w.string(&topic);
                w.i32(pres.len() as i32);
                for (p, err, base) in pres {
                    w.i32(p);
                    w.i16(err);
                    w.i64(base);
                    if version >= 2 {
                        w.i64(now_ms());
                    }
                    if version >= 5 {
                        w.i64(0);
                    }
                }
            }
            if version >= 1 {
                w.i32(0);
            }
        }
        1 => {
            // Fetch
            let _replica = r.i32();
            let max_wait = r.i32() as i64;
            let min_bytes = r.i32();
            if version >= 3 {
                let _max_bytes = r.i32();
            }
            let isolation = if version >= 4 { r.i8() } else { 0 };
            if version >= 7 {
                let _session = r.i32();
                let _epoch = r.i32();
            }
            let n = r.i32();
            #[derive(Clone)]
            struct Req {
                topic: String,
                partition: i32,
                offset: i64,
                max_bytes: i32,
            }
            let mut reqs = Vec::new();
            for _ in 0..n.max(0) {
                let topic = r.string().unwrap_or_default();
                let pn = r.i32();
                for _ in 0..pn.max(0) {
                    let partition = r.i32();
                    if version >= 9 {
                        let _leader_epoch = r.i32();
                    }
                    let offset = r.i64();
                    if version >= 5 {
                        let _log_start = r.i64();
                    }
                    let max_bytes = r.i32();
                    reqs.push(Req {
                        topic: topic.clone(),
                        partition,
                        offset,
                        max_bytes,
                    });
                }
            }
            if reqs.iter().any(|q| !acl_ok(broker, 2, &q.topic, 3)) {
                return error_response(1, version, 29);
            }
            // Long-poll until min_bytes or max_wait.
            let deadline = now_ms() + max_wait.clamp(0, 30000);
            let fetch_all = |broker: &Arc<Broker>| -> Vec<(Req, Vec<Record>)> {
                reqs.iter()
                    .map(|q| {
                        (
                            q.clone(),
                            filter_txn(
                                broker,
                                broker.fetch(
                                    &q.topic,
                                    q.partition,
                                    q.offset,
                                    10000,
                                    q.max_bytes.max(1024) as usize,
                                ),
                                isolation,
                            ),
                        )
                    })
                    .collect()
            };
            let mut results = fetch_all(broker);
            while results
                .iter()
                .map(|(_, recs)| recs.iter().map(|x| x.value.len()).sum::<usize>())
                .sum::<usize>()
                < min_bytes.max(1) as usize
                && now_ms() < deadline
            {
                std::thread::sleep(std::time::Duration::from_millis(10));
                results = fetch_all(broker);
            }
            if version >= 1 {
                w.i32(0);
            }
            if version >= 7 {
                w.i16(0);
                w.i32(0);
            }
            // group by topic
            let mut topics: Vec<String> = Vec::new();
            for (q, _) in &results {
                if !topics.contains(&q.topic) {
                    topics.push(q.topic.clone());
                }
            }
            w.i32(topics.len() as i32);
            for topic in topics {
                w.string(&topic);
                let parts: Vec<_> = results.iter().filter(|(q, _)| q.topic == topic).collect();
                w.i32(parts.len() as i32);
                for (q, recs) in parts {
                    w.i32(q.partition);
                    w.i16(0);
                    w.i64(broker.high_watermark(&q.topic, q.partition));
                    if version >= 4 {
                        w.i64(broker.high_watermark(&q.topic, q.partition));
                    }
                    if version >= 5 {
                        w.i64(broker.earliest(&q.topic, q.partition));
                    }
                    if version >= 4 {
                        w.i32(-1);
                    } // aborted transactions
                    if version >= 11 {
                        w.i32(-1);
                    } // preferred read replica
                    let batch = encode_record_batch(recs);
                    w.bytes(&batch);
                }
            }
        }
        2 => {
            // ListOffsets
            let _replica = r.i32();
            if version >= 1 {
                let _isolation = r.i8();
            }
            let n = r.i32();
            let mut out: Vec<(String, Vec<(i32, i64)>)> = Vec::new();
            for _ in 0..n.max(0) {
                let topic = r.string().unwrap_or_default();
                let pn = r.i32();
                let mut pres = Vec::new();
                for _ in 0..pn.max(0) {
                    let partition = r.i32();
                    if version >= 4 {
                        let _leader_epoch = r.i32();
                    }
                    let ts = r.i64();
                    let off = if ts == -2 {
                        broker.earliest(&topic, partition)
                    } else {
                        broker.high_watermark(&topic, partition)
                    };
                    pres.push((partition, off));
                }
                out.push((topic, pres));
            }
            if version >= 2 {
                w.i32(0);
            }
            w.i32(out.len() as i32);
            for (topic, pres) in out {
                w.string(&topic);
                w.i32(pres.len() as i32);
                for (p, off) in pres {
                    w.i32(p);
                    w.i16(0);
                    if version >= 1 {
                        w.i64(-1);
                    }
                    w.i64(off);
                    if version >= 4 {
                        w.i32(0);
                    }
                }
            }
        }
        8 => {
            // OffsetCommit
            let group = r.string().unwrap_or_default();
            if !acl_ok(broker, 3, &group, 3) {
                return error_response(8, version, 30);
            }
            if version >= 1 {
                let _gen = r.i32();
                let _member = r.string();
            }
            if version >= 7 {
                let _instance = r.string();
            }
            let n = r.i32();
            let mut out: Vec<(String, Vec<i32>)> = Vec::new();
            for _ in 0..n.max(0) {
                let topic = r.string().unwrap_or_default();
                let pn = r.i32();
                let mut parts = Vec::new();
                for _ in 0..pn.max(0) {
                    let partition = r.i32();
                    let offset = r.i64();
                    if version >= 6 {
                        let _epoch = r.i32();
                    }
                    let _meta = if version == 1 {
                        r.nullable_bytes()
                    } else {
                        r.string().map(|s| s.into_bytes())
                    };
                    broker.commit_offset(&group, &topic, partition, offset);
                    parts.push(partition);
                }
                out.push((topic, parts));
            }
            if version >= 3 {
                w.i32(0);
            }
            w.i32(out.len() as i32);
            for (topic, parts) in out {
                w.string(&topic);
                w.i32(parts.len() as i32);
                for p in parts {
                    w.i32(p);
                    w.i16(0);
                }
            }
        }
        9 => {
            // OffsetFetch
            let group = r.string().unwrap_or_default();
            let n = r.i32();
            let mut reqs: Vec<(String, Vec<i32>)> = Vec::new();
            if n >= 0 {
                for _ in 0..n {
                    let topic = r.string().unwrap_or_default();
                    let pn = r.i32();
                    let mut parts = Vec::new();
                    for _ in 0..pn.max(0) {
                        parts.push(r.i32());
                    }
                    reqs.push((topic, parts));
                }
            } else {
                for t in broker.topic_names() {
                    reqs.push((t.clone(), (0..broker.partitions_of(&t)).collect()));
                }
            }
            if version >= 3 {
                w.i32(0);
            }
            w.i32(reqs.len() as i32);
            for (topic, parts) in reqs {
                w.string(&topic);
                w.i32(parts.len() as i32);
                for p in parts {
                    w.i32(p);
                    w.i64(broker.committed_offset(&group, &topic, p).unwrap_or(-1));
                    if version >= 5 {
                        w.i32(-1);
                    }
                    w.nullable_string(Some(""));
                    w.i16(0);
                }
            }
            if version >= 2 {
                w.i16(0);
            }
        }
        10 => {
            // FindCoordinator
            let _key = r.string();
            if version >= 1 {
                let _ktype = r.i8();
            }
            if version >= 1 {
                w.i32(0);
            }
            w.i16(0);
            if version >= 1 {
                w.nullable_string(None);
            }
            w.i32(0);
            w.string(host);
            w.i32(port);
        }
        11 => {
            // JoinGroup ACL checked after group id is parsed below if needed.

            // JoinGroup
            let group = r.string().unwrap_or_default();
            if !acl_ok(broker, 3, &group, 3) {
                return error_response(11, version, 30);
            }
            let _session = r.i32();
            if version >= 1 {
                let _rebalance = r.i32();
            }
            let member_id = r.string().unwrap_or_default();
            if version >= 5 {
                let _instance = r.string();
            }
            let _ptype = r.string();
            let pn = r.i32();
            let mut protocols = Vec::new();
            for _ in 0..pn.max(0) {
                let name = r.string().unwrap_or_default();
                let meta = r.nullable_bytes().unwrap_or_default();
                protocols.push((name, meta));
            }
            let mut groups = broker.groups.lock().unwrap();
            let g = groups
                .entry(group.clone())
                .or_insert_with(|| ConsumerGroup {
                    generation: 0,
                    leader: String::new(),
                    protocol: "range".into(),
                    members: Default::default(),
                    state: "stable".into(),
                });
            let mid = if member_id.is_empty() {
                broker.next_id("member")
            } else {
                member_id
            };
            let is_new = !g.members.contains_key(&mid);
            g.members.insert(
                mid.clone(),
                GroupMember {
                    member_id: mid.clone(),
                    metadata: protocols.first().map(|p| p.1.clone()).unwrap_or_default(),
                    assignment: vec![],
                    last_seen: now_ms(),
                    protocols: protocols.clone(),
                },
            );
            if is_new {
                g.generation += 1;
            }
            if g.leader.is_empty() || !g.members.contains_key(&g.leader) {
                g.leader = mid.clone();
            }
            g.protocol = protocols
                .first()
                .map(|p| p.0.clone())
                .unwrap_or_else(|| "range".into());
            let (gen, leader, protocol) = (g.generation, g.leader.clone(), g.protocol.clone());
            let members: Vec<(String, Vec<u8>)> = if mid == leader {
                g.members
                    .values()
                    .map(|m| (m.member_id.clone(), m.metadata.clone()))
                    .collect()
            } else {
                vec![]
            };
            drop(groups);
            if version >= 2 {
                w.i32(0);
            }
            w.i16(0);
            w.i32(gen);
            w.string(&protocol);
            w.string(&leader);
            w.string(&mid);
            w.i32(members.len() as i32);
            for (id, meta) in members {
                w.string(&id);
                if version >= 5 {
                    w.nullable_string(None);
                }
                w.bytes(&meta);
            }
        }
        14 => {
            // SyncGroup
            let group = r.string().unwrap_or_default();
            let _gen = r.i32();
            let member_id = r.string().unwrap_or_default();
            if version >= 3 {
                let _instance = r.string();
            }
            let n = r.i32();
            let mut assignments: Vec<(String, Vec<u8>)> = Vec::new();
            for _ in 0..n.max(0) {
                let id = r.string().unwrap_or_default();
                let a = r.nullable_bytes().unwrap_or_default();
                assignments.push((id, a));
            }
            let mut groups = broker.groups.lock().unwrap();
            let mut my_assignment = Vec::new();
            if let Some(g) = groups.get_mut(&group) {
                for (id, a) in assignments {
                    if let Some(m) = g.members.get_mut(&id) {
                        m.assignment = a;
                    }
                }
                if let Some(m) = g.members.get(&member_id) {
                    my_assignment = m.assignment.clone();
                }
            }
            drop(groups);
            if version >= 1 {
                w.i32(0);
            }
            w.i16(0);
            w.bytes(&my_assignment);
        }
        12 => {
            // Heartbeat
            let group = r.string().unwrap_or_default();
            let _gen = r.i32();
            let member = r.string().unwrap_or_default();
            if version >= 3 {
                let _instance = r.string();
            }
            let mut groups = broker.groups.lock().unwrap();
            let mut err = 0i16;
            if let Some(g) = groups.get_mut(&group) {
                if let Some(m) = g.members.get_mut(&member) {
                    m.last_seen = now_ms();
                } else {
                    err = 25;
                }
            } else {
                err = 25;
            }
            if version >= 1 {
                w.i32(0);
            }
            w.i16(err);
        }
        13 => {
            // LeaveGroup
            let group = r.string().unwrap_or_default();
            if version >= 3 {
                let n = r.i32();
                let mut ids = Vec::new();
                for _ in 0..n.max(0) {
                    ids.push(r.string().unwrap_or_default());
                    let _inst = r.string();
                }
                if let Some(g) = broker.groups.lock().unwrap().get_mut(&group) {
                    for id in ids {
                        g.members.remove(&id);
                    }
                    g.generation += 1;
                }
                w.i32(0);
                w.i16(0);
                w.i32(0);
            } else {
                let member = r.string().unwrap_or_default();
                if let Some(g) = broker.groups.lock().unwrap().get_mut(&group) {
                    g.members.remove(&member);
                    g.generation += 1;
                    if g.leader == member {
                        g.leader = g.members.keys().next().cloned().unwrap_or_default();
                    }
                }
                if version >= 1 {
                    w.i32(0);
                }
                w.i16(0);
            }
        }
        19 => {
            // CreateTopics
            let n = r.i32();
            let mut out = Vec::new();
            for _ in 0..n.max(0) {
                let name = r.string().unwrap_or_default();
                let parts = r.i32();
                // Single-replica broker: replication_factor is accepted and ignored.
                let _repl = r.i16();
                let an = r.i32();
                for _ in 0..an.max(0) {
                    let _p = r.i32();
                    let rn = r.i32();
                    for _ in 0..rn.max(0) {
                        let _ = r.i32();
                    }
                }
                let cn = r.i32();
                for _ in 0..cn.max(0) {
                    let _ = r.string();
                    let _ = r.string();
                }
                let existed = broker.topic(&name).is_some();
                let err = if !acl_ok(broker, 2, &name, 5) && !acl_ok(broker, 4, "kafka-cluster", 5)
                {
                    29
                } else if existed {
                    36
                } else {
                    match broker.create_topic(&name, if parts > 0 { parts } else { 1 }) {
                        Ok(_) => 0,
                        Err(_) => 2,
                    }
                };
                out.push((name, err));
            }
            let _timeout = r.i32();
            if version >= 1 {
                let _validate = r.i8();
            }
            w.i32(0);
            w.i32(out.len() as i32);
            for (name, err) in out {
                w.string(&name);
                w.i16(err);
                if version >= 1 {
                    w.nullable_string(None);
                }
            }
        }
        20 => {
            // DeleteTopics
            let n = r.i32();
            let mut out = Vec::new();
            for _ in 0..n.max(0) {
                let name = r.string().unwrap_or_default();
                out.push((name.clone(), if broker.delete_topic(&name) { 0 } else { 3 }));
            }
            let _timeout = r.i32();
            w.i32(0);
            w.i32(out.len() as i32);
            for (name, err) in out {
                w.string(&name);
                w.i16(err);
            }
        }
        32 => {
            // DescribeConfigs
            let n = r.i32();
            let mut out: Vec<(i8, String)> = Vec::new();
            for _ in 0..n.max(0) {
                let rt = r.i8();
                let name = r.string().unwrap_or_default();
                let cn = r.i32();
                for _ in 0..cn.max(0) {
                    let _ = r.string();
                }
                out.push((rt, name));
            }
            if version >= 1 {
                let _syn = r.i8();
            }
            w.i32(0);
            w.i32(out.len() as i32);
            for (rt, name) in out {
                w.i16(0);
                w.nullable_string(None);
                w.i8(rt);
                w.string(&name);
                let configs = [
                    ("cleanup.policy", "delete"),
                    ("retention.ms", "604800000"),
                    ("segment.bytes", "67108864"),
                ];
                w.i32(configs.len() as i32);
                for (k, v) in configs {
                    w.string(k);
                    w.nullable_string(Some(v));
                    w.i8(1);
                    if version >= 1 {
                        w.i8(1);
                        w.i8(5);
                    }
                    w.i8(0);
                }
            }
        }
        17 => {
            let _mech = r.string();
            w.i16(0);
            #[cfg(feature = "full")]
            {
                w.i32(2);
                w.string("PLAIN");
                w.string("SCRAM-SHA-256");
            }
            #[cfg(not(feature = "full"))]
            {
                w.i32(1);
                w.string("PLAIN");
            }
        }
        36 => {
            // SaslAuthenticate: accept PLAIN payload (auth delegated to listener mTLS when configured)
            let _auth = r.nullable_bytes();
            w.i16(0);
            w.nullable_string(None);
            w.nullable_bytes(Some(&[]));
            if version >= 1 {
                w.i64(0);
            }
        }
        22 => {
            // InitProducerId v0-1
            let txn_id = r.string();
            let _timeout = r.i32();
            let (pid, epoch) = {
                let mut txns = broker.txns.lock().unwrap();
                if let Some(id) = &txn_id {
                    if let Some(t) = txns.get_mut(id) {
                        t.epoch += 1;
                        t.state = "ongoing".into();
                        let r = (t.producer_id, t.epoch);
                        broker.txn_by_pid.lock().unwrap().insert(r.0, id.clone());
                        r
                    } else {
                        let pid = 1000 + txns.len() as i64;
                        txns.insert(
                            id.clone(),
                            Txn {
                                id: id.clone(),
                                producer_id: pid,
                                epoch: 0,
                                state: "ongoing".into(),
                                partitions: vec![],
                                groups: vec![],
                                pending_offsets: vec![],
                            },
                        );
                        broker.txn_by_pid.lock().unwrap().insert(pid, id.clone());
                        (pid, 0)
                    }
                } else {
                    (100000 + (now_ms() % 100000), 0)
                }
            };
            broker.save_txns();
            if version >= 1 {
                w.i32(0);
            }
            w.i16(0);
            w.i64(pid);
            w.i16(epoch);
        }
        24 => {
            // AddPartitionsToTxn v0-2
            let txn_id = r.string().unwrap_or_default();
            let _pid = r.i64();
            let _epoch = r.i16();
            let n = r.i32();
            let mut out = Vec::new();
            for _ in 0..n.max(0) {
                let topic = r.string().unwrap_or_default();
                let pn = r.i32();
                let mut parts = Vec::new();
                for _ in 0..pn.max(0) {
                    let part = r.i32();
                    parts.push(part);
                    if let Some(t) = broker.txns.lock().unwrap().get_mut(&txn_id) {
                        if !t.partitions.iter().any(|(n, p)| n == &topic && *p == part) {
                            t.partitions.push((topic.clone(), part));
                        }
                    }
                }
                out.push((topic, parts));
            }
            broker.save_txns();
            if version >= 2 {
                w.i32(0);
            }
            w.i32(out.len() as i32);
            for (topic, parts) in out {
                w.string(&topic);
                w.i32(parts.len() as i32);
                for p in parts {
                    w.i32(p);
                    w.i16(0);
                }
            }
        }
        25 => {
            // AddOffsetsToTxn: record the consumer group on the open transaction.
            let txn_id = r.string().unwrap_or_default();
            let _pid = r.i64();
            let _epoch = r.i16();
            let group = r.string().unwrap_or_default();
            if let Some(t) = broker.txns.lock().unwrap().get_mut(&txn_id) {
                if !group.is_empty() && !t.groups.iter().any(|g| g == &group) {
                    t.groups.push(group);
                }
            }
            broker.save_txns();
            if version >= 2 {
                w.i32(0);
            }
            w.i16(0);
        }
        26 => {
            // EndTxn
            let txn_id = r.string().unwrap_or_default();
            let _pid = r.i64();
            let epoch = r.i16();
            let commit = r.i8() != 0;
            broker.finish_txn(&txn_id, epoch, commit);
            if version >= 2 {
                w.i32(0);
            }
            w.i16(0);
        }
        28 => {
            // TxnOffsetCommit v0-2
            let _txn = r.string();
            let group = r.string().unwrap_or_default();
            let _pid = r.i64();
            let _epoch = r.i16();
            let n = r.i32();
            let mut out = Vec::new();
            for _ in 0..n.max(0) {
                let topic = r.string().unwrap_or_default();
                let pn = r.i32();
                let mut parts = Vec::new();
                for _ in 0..pn.max(0) {
                    let part = r.i32();
                    let off = r.i64();
                    let _meta = r.string();
                    let mut stored = false;
                    if let Some(txn) = _txn.as_deref() {
                        if let Some(t) = broker.txns.lock().unwrap().get_mut(txn) {
                            if t.state == "ongoing" {
                                t.pending_offsets
                                    .push((group.clone(), topic.clone(), part, off));
                                stored = true;
                            }
                        }
                    }
                    if !stored {
                        broker.commit_offset(&group, &topic, part, off);
                    }
                    parts.push(part);
                }
                out.push((topic, parts));
            }
            broker.save_txns();
            if version >= 2 {
                w.i32(0);
            }
            w.i32(out.len() as i32);
            for (topic, parts) in out {
                w.string(&topic);
                w.i32(parts.len() as i32);
                for p in parts {
                    w.i32(p);
                    w.i16(0);
                }
            }
        }
        15 => {
            // DescribeGroups v0-4
            let n = r.i32();
            let mut names = Vec::new();
            for _ in 0..n.max(0) {
                names.push(r.string().unwrap_or_default());
            }
            if version >= 1 {
                w.i32(0);
            }
            w.i32(names.len() as i32);
            for name in names {
                let groups = broker.groups.lock().unwrap();
                let g = groups.get(&name);
                w.i16(if g.is_some() { 0 } else { 69 });
                w.string(&name);
                w.string(g.map(|x| x.state.as_str()).unwrap_or("Dead"));
                w.string("consumer");
                w.string(g.map(|x| x.protocol.as_str()).unwrap_or(""));
                let members: Vec<_> = g
                    .map(|x| {
                        x.members
                            .values()
                            .map(|m| {
                                (
                                    m.member_id.clone(),
                                    m.metadata.clone(),
                                    m.assignment.clone(),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                w.i32(members.len() as i32);
                for (id, meta, assign) in members {
                    w.string(&id);
                    if version >= 4 {
                        w.nullable_string(None);
                    }
                    w.string("");
                    w.bytes(&meta);
                    w.bytes(&assign);
                }
                if version >= 3 {
                    w.i32(-2147483648);
                }
            }
        }
        16 => {
            // ListGroups v0-2
            if version >= 2 {
                let _states = r.i32();
            }
            if version >= 1 {
                w.i32(0);
            }
            w.i16(0);
            let groups = broker.groups.lock().unwrap();
            w.i32(groups.len() as i32);
            for name in groups.keys() {
                w.string(name);
                w.string("consumer");
                if version >= 2 {
                    w.string("Stable");
                }
            }
        }
        30 => {
            // CreateAcls v1
            if !acl_ok(broker, 4, "kafka-cluster", 7) {
                return error_response(30, version, 31);
            }
            let n = r.i32();
            let mut count = 0;
            for _ in 0..n.max(0) {
                let rt = r.i8();
                let rn = r.string().unwrap_or_default();
                let pt = r.i8();
                let principal = r.string().unwrap_or_default();
                let host = r.string().unwrap_or_default();
                let op = r.i8();
                let perm = r.i8();
                broker.acls.lock().unwrap().push(Acl {
                    resource_type: rt,
                    resource_name: rn,
                    pattern_type: pt,
                    principal,
                    host,
                    operation: op,
                    permission: perm,
                });
                count += 1;
            }
            broker.save_acls();
            w.i32(0);
            w.i32(count);
            for _ in 0..count {
                w.i16(0);
                w.nullable_string(None);
            }
        }
        29 => {
            // DescribeAcls v1 (filter fields; return all matching loosely)
            if !acl_ok(broker, 4, "kafka-cluster", 8) {
                return error_response(29, version, 31);
            }
            let _rt = r.i8();
            let _rn = r.string();
            let _pt = r.i8();
            let _principal = r.string();
            let _host = r.string();
            let _op = r.i8();
            let _perm = r.i8();
            w.i32(0);
            w.i16(0);
            w.nullable_string(None);
            let acls = broker.acls.lock().unwrap().clone();
            w.i32(acls.len() as i32);
            for a in acls {
                w.i8(a.resource_type);
                w.string(&a.resource_name);
                w.i8(a.pattern_type);
                w.i32(1);
                w.string(&a.principal);
                w.string(&a.host);
                w.i8(a.operation);
                w.i8(a.permission);
            }
        }
        31 => {
            // DeleteAcls v1 (delete matching filter, return deleted)
            if !acl_ok(broker, 4, "kafka-cluster", 7) {
                return error_response(31, version, 31);
            }
            let rt = r.i8();
            let rn = r.string();
            let pt = r.i8();
            let principal = r.string();
            let host = r.string();
            let op = r.i8();
            let perm = r.i8();
            let mut acls = broker.acls.lock().unwrap();
            let deleted: Vec<Acl> = acls
                .iter()
                .filter(|a| {
                    (rt < 0 || a.resource_type == rt)
                        && (rn.is_none() || Some(&a.resource_name) == rn.as_ref())
                        && (pt < 0 || a.pattern_type == pt)
                        && (principal.is_none() || Some(&a.principal) == principal.as_ref())
                        && (host.is_none() || Some(&a.host) == host.as_ref())
                        && (op < 0 || a.operation == op)
                        && (perm < 0 || a.permission == perm)
                })
                .cloned()
                .collect();
            acls.retain(|a| !deleted.contains(a));
            drop(acls);
            broker.save_acls();
            w.i32(0);
            w.i32(deleted.len() as i32);
            for a in deleted {
                w.i16(0);
                w.nullable_string(None);
                w.i32(1);
                w.i8(a.resource_type);
                w.string(&a.resource_name);
                w.i8(a.pattern_type);
                w.string(&a.principal);
                w.string(&a.host);
                w.i8(a.operation);
                w.i8(a.permission);
            }
        }
        _ => return error_response(api, version, 35), // UNSUPPORTED_VERSION
    }
    w.b
}

fn sasl_auth_response(version: i16, code: i16, out: &[u8]) -> Vec<u8> {
    let mut w = Writer::default();
    w.i16(code);
    if version >= 2 {
        w.compact_nullable_string(if code == 0 {
            None
        } else {
            Some("authentication failed")
        });
        w.compact_bytes(out);
        w.i64(0);
        w.tagged();
    } else {
        w.nullable_string(if code == 0 {
            None
        } else {
            Some("authentication failed")
        });
        w.nullable_bytes(Some(out));
        if version >= 1 {
            w.i64(0);
        }
    }
    w.b
}

pub fn handle_conn<S: Read + Write>(
    broker: &Arc<Broker>,
    stream: &mut S,
    host: &str,
    port: i32,
    require_sasl: bool,
    mtls_principal: &str,
) -> io::Result<()> {
    let mut sasl = crate::scram::SaslState::default();
    PRINCIPAL.with(|p| *p.borrow_mut() = mtls_principal.to_string());
    loop {
        let mut len_buf = [0u8; 4];
        match stream.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        }
        let len = i32::from_be_bytes(len_buf) as usize;
        if len > 100 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "kafka frame too large",
            ));
        }
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf)?;
        let mut r = Reader::new(&buf);
        let api = r.i16();
        let version = r.i16();
        let correlation = r.i32();
        let _client = r.string();
        if is_flexible(api, version) {
            r.skip_tagged();
        }
        let body = &buf[r.i.min(buf.len())..];
        let authed = !sasl.authenticated.is_empty();
        let resp_body = if api == 17 {
            let mut rr = Reader::new(body);
            sasl.mechanism = rr.string().unwrap_or_default();
            handle_request(broker, api, version, body, host, port)
        } else if api == 36 {
            let mut rr = Reader::new(body);
            let payload = if version >= 2 {
                rr.compact_bytes().unwrap_or_default()
            } else {
                rr.nullable_bytes().unwrap_or_default()
            };
            let users = broker.live_cfg().sasl_users;
            let (code, out) = crate::scram::authenticate(&mut sasl, &payload, &users);
            if code == 0 && !sasl.authenticated.is_empty() {
                PRINCIPAL.with(|p| {
                    *p.borrow_mut() = format!("User:{}", sasl.authenticated);
                });
            }
            if code != 0 {
                let resp_body = sasl_auth_response(version, code, &out);
                let mut framed = Writer::default();
                framed.i32(correlation);
                if is_flexible(api, version) {
                    framed.tagged();
                }
                framed.raw(&resp_body);
                stream.write_all(&(framed.b.len() as i32).to_be_bytes())?;
                stream.write_all(&framed.b)?;
                stream.flush()?;
                return Ok(());
            }
            sasl_auth_response(version, code, &out)
        } else if require_sasl && !authed && api != 18 {
            // After handshake, SASL listeners must authenticate before any other API.
            error_response(api, version, 58)
        } else {
            handle_request(broker, api, version, body, host, port)
        };
        let mut out = Writer::default();
        out.i32(correlation);
        // ApiVersions response header is always v0 (no tagged fields), even flexible.
        if api != 18 && is_flexible(api, version) {
            out.tagged();
        }
        out.raw(&resp_body);
        stream.write_all(&(out.b.len() as i32).to_be_bytes())?;
        stream.write_all(&out.b)?;
        stream.flush()?;
        if require_sasl && sasl.authenticated.is_empty() && api != 17 && api != 18 && api != 36 {
            return Ok(());
        }
    }
}
