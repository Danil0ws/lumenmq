//! Kafka wire-protocol subset (non-flexible versions + ApiVersions v3 flexible).
//! Announced max versions are deliberately the last non-flexible ones so real
//! clients negotiate down. Compression != NONE is rejected (documented).
use crate::broker::{Broker, ConsumerGroup, GroupMember};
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
    pub fn tagged(&mut self) {
        self.uvarint(0);
    }
}

pub const APIS: &[(i16, i16, i16)] = &[
    (0, 0, 7),  // Produce
    (1, 0, 11), // Fetch
    (2, 0, 5),  // ListOffsets
    (3, 0, 8),  // Metadata
    (8, 0, 5),  // OffsetCommit
    (9, 0, 5),  // OffsetFetch
    (10, 0, 3), // FindCoordinator
    (11, 0, 5), // JoinGroup
    (12, 0, 3), // Heartbeat
    (13, 0, 3), // LeaveGroup
    (14, 0, 3), // SyncGroup
    (17, 0, 1), // SaslHandshake
    (18, 0, 3), // ApiVersions
    (19, 0, 4), // CreateTopics
    (20, 0, 3), // DeleteTopics
    (32, 0, 1), // DescribeConfigs
    (36, 0, 2), // SaslAuthenticate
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
pub fn decode_record_batch(
    data: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>, Vec<(String, Vec<u8>)>)>, i16> {
    let mut r = Reader::new(data);
    let mut out = Vec::new();
    while r.remaining() >= 61 {
        let _base = r.i64();
        let batch_len = r.i32() as usize;
        let batch_start = r.i;
        let _epoch = r.i32();
        let magic = r.i8();
        if magic == 2 {
            let _crc = r.i32();
            let attrs = r.i16();
            if attrs & 0x7 != 0 {
                return Err(76);
            } // UNSUPPORTED_COMPRESSION_TYPE
            let _last_delta = r.i32();
            let _base_ts = r.i64();
            let _max_ts = r.i64();
            let _pid = r.i64();
            let _pepoch = r.i16();
            let _seq = r.i32();
            let count = r.i32();
            for _ in 0..count.max(0) {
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
                out.push((key, value, headers));
            }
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
            out.push((key, value, vec![]));
            r.i = batch_start - 12 + 8 + 4 + size;
            let _ = end;
            continue;
        }
        r.i = batch_start + batch_len;
    }
    Ok(out)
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

pub fn handle_request(
    broker: &Arc<Broker>,
    api: i16,
    version: i16,
    body: &[u8],
    host: &str,
    port: i32,
) -> Vec<u8> {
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
                let _ = broker.ensure_topic(t);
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
            if version >= 3 {
                let _txn = r.string();
            }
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
                    match decode_record_batch(&set) {
                        Ok(recs) => {
                            let mut base = -1i64;
                            let mut err = 0i16;
                            for (k, v, h) in recs {
                                match broker.produce(&topic, partition, k, v, h) {
                                    Ok((_, off)) => {
                                        if base < 0 {
                                            base = off;
                                        }
                                    }
                                    Err(_) => err = 2,
                                }
                            }
                            pres.push((partition, err, base));
                        }
                        Err(code) => pres.push((partition, code, -1)),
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
            if version >= 4 {
                let _isolation = r.i8();
            }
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
            // Long-poll until min_bytes or max_wait.
            let deadline = now_ms() + max_wait.clamp(0, 30000);
            let fetch_all = |broker: &Arc<Broker>| -> Vec<(Req, Vec<Record>)> {
                reqs.iter()
                    .map(|q| {
                        (
                            q.clone(),
                            broker.fetch(
                                &q.topic,
                                q.partition,
                                q.offset,
                                10000,
                                q.max_bytes.max(1024) as usize,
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
                    let ts = r.i64();
                    if version >= 4 {
                        let _leader_epoch = r.i32();
                    }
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
            // JoinGroup
            let group = r.string().unwrap_or_default();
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
                let err = if existed {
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
            // SaslHandshake: PLAIN only (SCRAM documented as not implemented)
            let _mech = r.string();
            w.i16(0);
            w.i32(1);
            w.string("PLAIN");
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
        _ => return error_response(api, version, 35), // UNSUPPORTED_VERSION
    }
    w.b
}

pub fn handle_conn<S: Read + Write>(
    broker: &Arc<Broker>,
    stream: &mut S,
    host: &str,
    port: i32,
) -> io::Result<()> {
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
        // Flexible header (ApiVersions v3+): tagged fields after client id.
        if api == 18 && version >= 3 {
            let _ = r.varint();
        }
        let body = &buf[r.i.min(buf.len())..];
        let resp_body = handle_request(broker, api, version, body, host, port);
        let mut out = Writer::default();
        out.i32(correlation);
        if api == 18 && version >= 3 {
            out.tagged();
        }
        out.raw(&resp_body);
        stream.write_all(&(out.b.len() as i32).to_be_bytes())?;
        stream.write_all(&out.b)?;
        stream.flush()?;
    }
}
