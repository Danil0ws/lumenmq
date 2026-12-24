use crate::config::Config;
use crate::obs::{log, Metrics};
use crate::storage::{PartitionLog, Record};
use crate::util::{fnv1a, now_ms};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

pub struct Topic {
    pub name: String,
    pub partitions: Vec<Mutex<PartitionLog>>,
}
#[derive(Clone, Debug)]
pub struct SqsAttr {
    pub name: String,
    pub data_type: String,
    pub value: String,
}
#[derive(Clone)]
pub struct SqsMessage {
    pub id: String,
    pub body: String,
    pub receipt: String,
    pub visible_at: i64,
    pub receive_count: u32,
    pub group: String,
    pub attrs: Vec<SqsAttr>,
}
pub struct SqsQueue {
    pub name: String,
    pub fifo: bool,
    pub visibility_secs: i64,
    pub delay_secs: i64,
    pub dlq: String,
    pub max_receive: u32,
    pub messages: VecDeque<SqsMessage>,
    pub dedup: HashMap<String, i64>,
    pub attrs: HashMap<String, String>,
}
#[derive(Clone)]
pub struct SnsSub {
    pub arn: String,
    pub topic: String,
    pub protocol: String,
    pub endpoint: String,
    pub confirmed: bool,
}
pub struct GroupMember {
    pub member_id: String,
    pub metadata: Vec<u8>,
    pub assignment: Vec<u8>,
    pub last_seen: i64,
    pub protocols: Vec<(String, Vec<u8>)>,
}
pub struct ConsumerGroup {
    pub generation: i32,
    pub leader: String,
    pub protocol: String,
    pub members: HashMap<String, GroupMember>,
    pub state: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Acl {
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission: i8,
}
#[derive(Clone, Debug)]
pub struct Txn {
    pub id: String,
    pub producer_id: i64,
    pub epoch: i16,
    pub state: String,
    pub partitions: Vec<(String, i32)>,
    pub groups: Vec<String>,
    pub pending_offsets: Vec<(String, String, i32, i64)>,
}
#[derive(Clone, Debug)]
pub struct RaftEntry {
    pub index: u64,
    pub term: u64,
    pub topic: String,
    pub partition: i32,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}
#[derive(Clone, Debug)]
pub struct RaftState {
    pub term: u64,
    pub voted_for: i64,
    pub leader: i64,
    pub commit_index: u64,
    pub applied: u64,
    pub last_heartbeat_ms: i64,
    pub log_len: u64,
    pub log: Vec<RaftEntry>,
    pub next_index: std::collections::HashMap<String, u64>,
}
impl Default for RaftState {
    fn default() -> Self {
        Self {
            term: 0,
            voted_for: -1,
            leader: -1,
            commit_index: 0,
            applied: 0,
            last_heartbeat_ms: 0,
            log_len: 0,
            log: Vec::new(),
            next_index: std::collections::HashMap::new(),
        }
    }
}
pub struct Broker {
    pub cfg: Config,
    pub live: RwLock<Config>,
    pub ready: AtomicBool,
    pub shutting_down: AtomicBool,
    pub data_dir: PathBuf,
    pub topics: Mutex<HashMap<String, Arc<Topic>>>,
    pub offsets: Mutex<HashMap<(String, String, i32), i64>>,
    pub groups: Mutex<HashMap<String, ConsumerGroup>>,
    pub queues: Mutex<HashMap<String, SqsQueue>>,
    pub subs: Mutex<Vec<SnsSub>>,
    pub metrics: Metrics,
    pub acls: Mutex<Vec<Acl>>,
    pub txns: Mutex<HashMap<String, Txn>>,
    pub txn_by_pid: Mutex<HashMap<i64, String>>,
    pub aborted_pids: Mutex<HashSet<(i64, i16)>>,
    pub committed_pids: Mutex<HashSet<(i64, i16)>>,
    pub producer_seq: Mutex<HashMap<(i64, String, i32), (i32, i64)>>,
    pub spans: Mutex<Vec<String>>,
    pub raft: Mutex<RaftState>,
    pub schemas: Mutex<crate::schema::Registry>,
    seq: Mutex<u64>,
}
impl Broker {
    pub fn open(cfg: Config) -> std::io::Result<Arc<Self>> {
        let data_dir = PathBuf::from(&cfg.data_dir);
        fs::create_dir_all(data_dir.join("topics"))?;
        fs::create_dir_all(data_dir.join("offsets"))?;
        let b = Arc::new(Self {
            live: RwLock::new(cfg.clone()),
            cfg,
            ready: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            data_dir: data_dir.clone(),
            topics: Mutex::new(HashMap::new()),
            offsets: Mutex::new(HashMap::new()),
            groups: Mutex::new(HashMap::new()),
            queues: Mutex::new(HashMap::new()),
            subs: Mutex::new(Vec::new()),
            metrics: Metrics::new(),
            acls: Mutex::new(Vec::new()),
            txns: Mutex::new(HashMap::new()),
            txn_by_pid: Mutex::new(HashMap::new()),
            aborted_pids: Mutex::new(HashSet::new()),
            committed_pids: Mutex::new(HashSet::new()),
            producer_seq: Mutex::new(HashMap::new()),
            spans: Mutex::new(Vec::new()),
            raft: Mutex::new(RaftState::default()),
            schemas: Mutex::new(crate::schema::Registry::load(&data_dir)),
            seq: Mutex::new(0),
        });
        b.load_meta();
        b.load_offsets();
        b.load_sns();
        b.load_sqs();
        b.load_acls();
        b.load_txns();
        b.load_raft();
        Ok(b)
    }
    fn meta_path(&self) -> PathBuf {
        self.data_dir.join("meta.dat")
    }
    fn load_meta(&self) {
        // TLV-ish lines: TOPIC\tname\tpartitions (CRC in storage layer per record; meta is append-only)
        if let Ok(text) = fs::read_to_string(self.meta_path()) {
            let mut seen = HashSet::new();
            for line in text.lines() {
                let p: Vec<&str> = line.split('\t').collect();
                if p.len() == 3 && p[0] == "TOPIC" && seen.insert(p[1].to_string()) {
                    let _ = self.create_topic_inner(p[1], p[2].parse().unwrap_or(1), false);
                }
            }
        }
        // Also discover topic dirs not in meta (crash between dir create and meta append).
        if let Ok(rd) = fs::read_dir(self.data_dir.join("topics")) {
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                if !self.topics.lock().unwrap().contains_key(&name) {
                    let parts = fs::read_dir(e.path())
                        .map(|r| r.count())
                        .unwrap_or(1)
                        .max(1);
                    let _ = self.create_topic_inner(&name, parts as i32, false);
                }
            }
        }
    }
    fn append_meta(&self, line: &str) {
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.meta_path())
        {
            let _ = writeln!(f, "{line}");
            let _ = f.sync_data();
        }
        // Compaction if > 1 MiB: rewrite unique topics via atomic rename (C6).
        if fs::metadata(self.meta_path())
            .map(|m| m.len() > 1024 * 1024)
            .unwrap_or(false)
        {
            let tmp = self.data_dir.join("meta.dat.tmp");
            let mut s = String::new();
            for t in self.topics.lock().unwrap().values() {
                s += &format!("TOPIC\t{}\t{}\n", t.name, t.partitions.len());
            }
            if fs::write(&tmp, s).is_ok() {
                let _ = fs::rename(&tmp, self.meta_path());
            }
        }
    }
    pub fn create_topic(&self, name: &str, partitions: i32) -> Result<Arc<Topic>, String> {
        self.create_topic_inner(name, partitions, true)
    }
    fn create_topic_inner(
        &self,
        name: &str,
        partitions: i32,
        record_meta: bool,
    ) -> Result<Arc<Topic>, String> {
        if name.is_empty() || name.contains('/') || name.contains("..") {
            return Err("invalid topic name".into());
        }
        if let Some(t) = self.topics.lock().unwrap().get(name) {
            return Ok(t.clone());
        }
        let n = partitions.clamp(1, 256);
        let mut parts = Vec::new();
        for i in 0..n {
            let dir = self.data_dir.join("topics").join(name).join(i.to_string());
            let mut log =
                PartitionLog::open(dir, self.cfg.segment_bytes).map_err(|e| e.to_string())?;
            log.fsync_on_produce = self.cfg.fsync_on_produce;
            parts.push(Mutex::new(log));
        }
        // C4: fsync parent dir
        if let Ok(d) = fs::File::open(self.data_dir.join("topics")) {
            let _ = d.sync_all();
        }
        let topic = Arc::new(Topic {
            name: name.to_string(),
            partitions: parts,
        });
        self.topics
            .lock()
            .unwrap()
            .insert(name.to_string(), topic.clone());
        if record_meta {
            self.append_meta(&format!("TOPIC\t{name}\t{n}"));
        }
        log(
            "info",
            "broker",
            &format!("topic created {name} partitions={n}"),
            "",
        );
        Ok(topic)
    }
    pub fn delete_topic(&self, name: &str) -> bool {
        if self.topics.lock().unwrap().remove(name).is_some() {
            let _ = fs::remove_dir_all(self.data_dir.join("topics").join(name));
            true
        } else {
            false
        }
    }
    pub fn topic(&self, name: &str) -> Option<Arc<Topic>> {
        self.topics.lock().unwrap().get(name).cloned()
    }
    pub fn topic_names(&self) -> Vec<String> {
        let mut v: Vec<_> = self.topics.lock().unwrap().keys().cloned().collect();
        v.sort();
        v
    }
    pub fn ensure_topic(&self, name: &str) -> Result<Arc<Topic>, String> {
        let clean = name.replace('/', "_");
        if let Some(t) = self.topic(&clean) {
            return Ok(t);
        }
        self.create_topic(&clean, 1)
    }

    pub fn produce(
        &self,
        topic: &str,
        partition: i32,
        key: Vec<u8>,
        value: Vec<u8>,
        headers: Vec<(String, Vec<u8>)>,
    ) -> Result<(i32, i64), String> {
        let internal = headers
            .iter()
            .any(|(k, _)| k == "raft" || k == "__lumen_txn_marker");
        let (value, headers) = if internal {
            (value, headers)
        } else {
            crate::cloudevents::admit(self, topic, value, headers)?
        };
        let t = self.ensure_topic(topic)?;
        let p = if partition >= 0 {
            partition as usize % t.partitions.len()
        } else if !key.is_empty() {
            (fnv1a(&key) as usize) % t.partitions.len()
        } else {
            (now_ms() as usize) % t.partitions.len()
        };
        let bytes = (key.len() + value.len()) as u64;
        let raft_apply = headers.iter().any(|(k, _)| k == "raft");
        if !self.cfg.raft_peers.is_empty() && !raft_apply {
            return crate::raft::client_produce(self, topic, p as i32, key, value);
        }
        let started = now_ms();
        let trace = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("traceparent") || k == "ce-traceparent")
            .and_then(|(_, v)| String::from_utf8(v.clone()).ok())
            .unwrap_or_default();
        let mut log = t.partitions[p].lock().unwrap();
        if log.pending_bytes.load(Ordering::Relaxed) + bytes > self.cfg.max_pending_bytes {
            self.metrics.produce_errors.fetch_add(1, Ordering::Relaxed);
            return Err("backpressure: max_pending_bytes".into());
        }
        log.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
        let r = log.append(key, value, headers);
        log.pending_bytes.fetch_sub(bytes, Ordering::Relaxed);
        let produced = match r {
            Ok(off) => {
                self.metrics
                    .produce_messages
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .produce_bytes
                    .fetch_add(bytes, Ordering::Relaxed);
                Metrics::observe(
                    &self.metrics.produce_lat_buckets,
                    (now_ms() - started).max(0) as u64,
                );
                self.trace(
                    "produce",
                    &trace,
                    &[
                        ("messaging.system", "lumenmq"),
                        ("messaging.destination", topic),
                        ("messaging.operation", "publish"),
                    ],
                );
                Ok((p as i32, off))
            }
            Err(e) => {
                self.metrics.produce_errors.fetch_add(1, Ordering::Relaxed);
                Err(e.to_string())
            }
        };
        drop(log);
        if produced.is_ok() {
            let flush_bytes = self.live_cfg().flush_bytes;
            if flush_bytes > 0 {
                t.partitions[p]
                    .lock()
                    .unwrap()
                    .maybe_flush_bytes(flush_bytes);
            }
        }
        produced
    }
    pub fn fetch(
        &self,
        topic: &str,
        partition: i32,
        from: i64,
        max_records: usize,
        max_bytes: usize,
    ) -> Vec<Record> {
        let started = now_ms();
        let Some(t) = self.topic(topic) else {
            return Vec::new();
        };
        let p = (partition.max(0) as usize) % t.partitions.len();
        let recs = t.partitions[p]
            .lock()
            .unwrap()
            .fetch(from, max_records, max_bytes)
            .unwrap_or_default();
        self.metrics
            .fetch_messages
            .fetch_add(recs.len() as u64, Ordering::Relaxed);
        self.metrics.fetch_bytes.fetch_add(
            recs.iter()
                .map(|r| (r.key.len() + r.value.len()) as u64)
                .sum(),
            Ordering::Relaxed,
        );
        Metrics::observe(
            &self.metrics.fetch_lat_buckets,
            (now_ms() - started).max(0) as u64,
        );
        self.trace(
            "fetch",
            "",
            &[
                ("messaging.system", "lumenmq"),
                ("messaging.destination", topic),
                ("messaging.operation", "receive"),
            ],
        );
        recs
    }
    pub fn raw_range(
        &self,
        topic: &str,
        partition: i32,
        from: i64,
        max_bytes: usize,
    ) -> Option<(std::fs::File, u64, usize)> {
        let t = self.topic(topic)?;
        let p = (partition.max(0) as usize) % t.partitions.len();
        let r = t.partitions[p].lock().unwrap().raw_range(from, max_bytes);
        r
    }
    pub fn high_watermark(&self, topic: &str, partition: i32) -> i64 {
        self.topic(topic)
            .map(|t| {
                t.partitions[(partition.max(0) as usize) % t.partitions.len()]
                    .lock()
                    .unwrap()
                    .high_watermark()
            })
            .unwrap_or(0)
    }
    pub fn earliest(&self, topic: &str, partition: i32) -> i64 {
        self.topic(topic)
            .map(|t| {
                t.partitions[(partition.max(0) as usize) % t.partitions.len()]
                    .lock()
                    .unwrap()
                    .earliest()
            })
            .unwrap_or(0)
    }
    pub fn partitions_of(&self, topic: &str) -> i32 {
        self.topic(topic)
            .map(|t| t.partitions.len() as i32)
            .unwrap_or(0)
    }

    fn offset_file(&self, group: &str, topic: &str, partition: i32) -> PathBuf {
        self.data_dir.join("offsets").join(format!(
            "{}__{}__{}.off",
            group.replace('/', "_"),
            topic.replace('/', "_"),
            partition
        ))
    }
    fn load_offsets(&self) {
        if let Ok(rd) = fs::read_dir(self.data_dir.join("offsets")) {
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                if let Some(stem) = name.strip_suffix(".off") {
                    let p: Vec<&str> = stem.rsplitn(3, "__").collect();
                    if p.len() == 3 {
                        if let Ok(bytes) = fs::read(e.path()) {
                            if bytes.len() >= 8 {
                                self.offsets.lock().unwrap().insert(
                                    (p[2].into(), p[1].into(), p[0].parse().unwrap_or(0)),
                                    i64::from_be_bytes(bytes[0..8].try_into().unwrap()),
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    pub fn commit_offset(&self, group: &str, topic: &str, partition: i32, offset: i64) {
        self.offsets
            .lock()
            .unwrap()
            .insert((group.into(), topic.into(), partition), offset);
        // 16-byte write-through file + sync (C3). mmap view is used for the sparse index; offsets stay tiny.
        let path = self.offset_file(group, topic, partition);
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
        {
            let mut buf = [0u8; 16];
            buf[0..8].copy_from_slice(&offset.to_be_bytes());
            buf[8..16].copy_from_slice(&now_ms().to_be_bytes());
            let _ = f.write_all(&buf);
            let _ = f.sync_data();
        }
    }
    pub fn committed_offset(&self, group: &str, topic: &str, partition: i32) -> Option<i64> {
        self.offsets
            .lock()
            .unwrap()
            .get(&(group.into(), topic.into(), partition))
            .copied()
    }
    pub fn next_id(&self, prefix: &str) -> String {
        let mut s = self.seq.lock().unwrap();
        *s += 1;
        format!("{prefix}-{}-{}", now_ms(), *s)
    }
    pub fn disk_used(&self) -> u64 {
        self.topics
            .lock()
            .unwrap()
            .values()
            .flat_map(|t| t.partitions.iter())
            .map(|p| p.lock().unwrap().disk_bytes())
            .sum()
    }
    pub fn flush_all(&self) {
        for t in self.topics.lock().unwrap().values() {
            for p in &t.partitions {
                p.lock().unwrap().sync();
            }
        }
    }
    pub fn flush_durable(&self) {
        self.flush_all();
        self.save_sqs();
        self.save_sns();
        self.save_acls();
    }
    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::SeqCst);
    }
    pub fn begin_shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::SeqCst) {
            return;
        }
        self.ready.store(false, Ordering::SeqCst);
        crate::obs::log("info", "broker", "flushing durable state", "");
        self.flush_durable();
    }
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst) && !self.shutting_down.load(Ordering::SeqCst)
    }
    pub fn live_cfg(&self) -> Config {
        self.live.read().unwrap().clone()
    }
    pub fn listener_named(&self, name: &str) -> Option<crate::config::Listener> {
        self.live
            .read()
            .unwrap()
            .listeners
            .iter()
            .find(|l| l.name == name)
            .cloned()
    }
    pub fn reload_from_disk(&self) -> Result<Vec<String>, String> {
        let path = {
            let live = self.live.read().unwrap();
            if live.config_path.is_empty() {
                self.cfg.config_path.clone()
            } else {
                live.config_path.clone()
            }
        };
        if path.is_empty() {
            return Err("no config path".into());
        }
        let text = std::fs::read_to_string(&path).map_err(|e| e.to_string())?;
        let mut incoming = crate::config::parse(&text);
        incoming.config_path = path;
        crate::config::validate(&incoming)?;
        let mut live = self.live.write().unwrap();
        let notes = crate::config::apply_reload(&mut live, &incoming);
        if !live.log_level.is_empty() {
            crate::obs::set_log_level(&live.log_level);
        }
        Ok(notes)
    }
    pub fn gc_all(&self) {
        for t in self.topics.lock().unwrap().values() {
            for p in &t.partitions {
                p.lock()
                    .unwrap()
                    .gc(self.cfg.retention_bytes, self.cfg.retention_ms);
            }
        }
        self.redrive_dlq();
    }
    pub fn redrive_dlq(&self) {
        let now = now_ms();
        let mut moves: Vec<(String, crate::broker::SqsMessage)> = Vec::new();
        {
            let mut queues = self.queues.lock().unwrap();
            let names: Vec<String> = queues.keys().cloned().collect();
            for name in names {
                let Some(q) = queues.get_mut(&name) else {
                    continue;
                };
                if q.max_receive == 0 || q.dlq.is_empty() {
                    continue;
                }
                let dlq = q.dlq.clone();
                let max = q.max_receive;
                q.messages.retain(|m| {
                    if m.receive_count >= max && m.visible_at <= now {
                        moves.push((dlq.clone(), m.clone()));
                        false
                    } else {
                        true
                    }
                });
            }
        }
        for (dlq, m) in moves {
            self.metrics.dlq_messages.fetch_add(1, Ordering::Relaxed);
            self.enqueue_sqs(&dlq, m.body, m.group, m.attrs);
            self.trace(
                "sqs.dlq",
                "",
                &[
                    ("messaging.system", "aws.sqs"),
                    ("messaging.destination", &dlq),
                    ("messaging.operation", "dlq"),
                ],
            );
        }
    }
    pub fn enqueue_sqs(&self, queue: &str, body: String, group: String, attrs: Vec<SqsAttr>) {
        let id = self.next_id("sqs");
        let _ = self.produce(
            &format!("sqs-{queue}"),
            if group.is_empty() {
                -1
            } else {
                (fnv1a(group.as_bytes()) % 4) as i32
            },
            group.clone().into_bytes(),
            body.clone().into_bytes(),
            vec![],
        );
        let mut queues = self.queues.lock().unwrap();
        let fifo = queue.ends_with(".fifo") || self.live_cfg().fifo;
        let q = queues.entry(queue.to_string()).or_insert_with(|| SqsQueue {
            name: queue.into(),
            fifo: queue.ends_with(".fifo"),
            visibility_secs: 30,
            delay_secs: 0,
            dlq: String::new(),
            max_receive: 0,
            messages: VecDeque::new(),
            dedup: HashMap::new(),
            attrs: HashMap::new(),
        });
        if fifo {
            q.fifo = true;
        }
        q.messages.push_back(SqsMessage {
            id,
            body,
            receipt: String::new(),
            visible_at: now_ms(),
            receive_count: 0,
            group,
            attrs,
        });
    }
    pub fn lag(&self) -> Vec<(String, String, i64)> {
        self.offsets
            .lock()
            .unwrap()
            .iter()
            .map(|((g, t, p), off)| {
                (
                    g.clone(),
                    t.clone(),
                    (self.high_watermark(t, *p) - off).max(0),
                )
            })
            .collect()
    }
    fn load_sns(&self) {
        if let Ok(text) = fs::read_to_string(self.data_dir.join("sns.tsv")) {
            let mut subs = self.subs.lock().unwrap();
            for line in text.lines() {
                let p: Vec<&str> = line.split('\t').collect();
                if p.len() == 5 {
                    subs.push(SnsSub {
                        arn: p[0].into(),
                        topic: p[1].into(),
                        protocol: p[2].into(),
                        endpoint: p[3].into(),
                        confirmed: p[4] == "1",
                    });
                }
            }
        }
    }
    pub fn save_sns(&self) {
        let subs = self.subs.lock().unwrap();
        let mut s = String::new();
        for x in subs.iter() {
            s += &format!(
                "{}\t{}\t{}\t{}\t{}\n",
                x.arn,
                x.topic,
                x.protocol,
                x.endpoint,
                if x.confirmed { 1 } else { 0 }
            );
        }
        let tmp = self.data_dir.join("sns.tsv.tmp");
        if fs::write(&tmp, s).is_ok() {
            let _ = fs::rename(&tmp, self.data_dir.join("sns.tsv"));
        }
    }

    pub fn save_acls(&self) {
        let mut s = String::new();
        for a in self.acls.lock().unwrap().iter() {
            s += &format!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                a.resource_type,
                a.resource_name,
                a.pattern_type,
                a.principal,
                a.host,
                a.operation,
                a.permission
            );
        }
        let tmp = self.data_dir.join("acls.tsv.tmp");
        if fs::write(&tmp, s).is_ok() {
            let _ = fs::rename(&tmp, self.data_dir.join("acls.tsv"));
        }
    }
    pub fn acl_allows(
        &self,
        principal: &str,
        resource_type: i8,
        resource: &str,
        operation: i8,
    ) -> bool {
        let cfg = self.live_cfg();
        if !cfg.acl_enforce {
            return true;
        }
        let user = principal.strip_prefix("User:").unwrap_or(principal);
        if user.is_empty() {
            return false;
        }
        if cfg
            .super_users
            .iter()
            .any(|s| s == principal || s == user || s.strip_prefix("User:") == Some(user))
        {
            return true;
        }
        let want = if principal.starts_with("User:") {
            principal.to_string()
        } else {
            format!("User:{principal}")
        };
        let acls = self.acls.lock().unwrap();
        let matches = |a: &Acl| {
            (a.principal == want || a.principal == "User:*" || a.principal == "*")
                && (a.resource_type == resource_type || a.resource_type == 1)
                && (a.resource_name == resource || a.resource_name == "*")
                && (a.operation == operation || a.operation == 2)
                && (a.host == "*" || a.host.is_empty())
        };
        if acls.iter().any(|a| a.permission == 2 && matches(a)) {
            return false;
        }
        acls.iter().any(|a| a.permission == 3 && matches(a))
    }
    pub fn save_txns(&self) {
        let mut s = String::new();
        for t in self.txns.lock().unwrap().values() {
            s += &format!(
                "TXN\t{}\t{}\t{}\t{}\n",
                t.id, t.producer_id, t.epoch, t.state
            );
            for (topic, part) in &t.partitions {
                s += &format!("PART\t{}\t{}\t{}\n", t.id, topic, part);
            }
            for g in &t.groups {
                s += &format!("GROUP\t{}\t{}\n", t.id, g);
            }
            for (g, topic, part, off) in &t.pending_offsets {
                s += &format!("OFF\t{}\t{}\t{}\t{}\t{}\n", t.id, g, topic, part, off);
            }
        }
        for (pid, epoch) in self.committed_pids.lock().unwrap().iter() {
            s += &format!("COMMIT\t{pid}\t{epoch}\n");
        }
        for (pid, epoch) in self.aborted_pids.lock().unwrap().iter() {
            s += &format!("ABORT\t{pid}\t{epoch}\n");
        }
        for ((pid, topic, part), (seq, off)) in self.producer_seq.lock().unwrap().iter() {
            s += &format!("SEQ\t{pid}\t{topic}\t{part}\t{seq}\t{off}\n");
        }
        let tmp = self.data_dir.join("txns.tsv.tmp");
        if fs::write(&tmp, s).is_ok() {
            let _ = fs::rename(&tmp, self.data_dir.join("txns.tsv"));
        }
    }
    fn load_txns(&self) {
        let Ok(text) = fs::read_to_string(self.data_dir.join("txns.tsv")) else {
            return;
        };
        for line in text.lines() {
            let p: Vec<&str> = line.split('\t').collect();
            match p.first().copied().unwrap_or("") {
                "TXN" if p.len() == 5 => {
                    let id = p[1].to_string();
                    let pid = p[2].parse().unwrap_or(0);
                    self.txn_by_pid.lock().unwrap().insert(pid, id.clone());
                    self.txns.lock().unwrap().insert(
                        id.clone(),
                        Txn {
                            id,
                            producer_id: pid,
                            epoch: p[3].parse().unwrap_or(0),
                            state: p[4].into(),
                            partitions: vec![],
                            groups: vec![],
                            pending_offsets: vec![],
                        },
                    );
                }
                "PART" if p.len() == 4 => {
                    if let Some(t) = self.txns.lock().unwrap().get_mut(p[1]) {
                        t.partitions.push((p[2].into(), p[3].parse().unwrap_or(0)));
                    }
                }
                "GROUP" if p.len() == 3 => {
                    if let Some(t) = self.txns.lock().unwrap().get_mut(p[1]) {
                        t.groups.push(p[2].into());
                    }
                }
                "OFF" if p.len() == 6 => {
                    if let Some(t) = self.txns.lock().unwrap().get_mut(p[1]) {
                        t.pending_offsets.push((
                            p[2].into(),
                            p[3].into(),
                            p[4].parse().unwrap_or(0),
                            p[5].parse().unwrap_or(0),
                        ));
                    }
                }
                "COMMIT" if p.len() == 3 => {
                    self.committed_pids
                        .lock()
                        .unwrap()
                        .insert((p[1].parse().unwrap_or(0), p[2].parse().unwrap_or(0)));
                }
                "ABORT" if p.len() == 3 => {
                    self.aborted_pids
                        .lock()
                        .unwrap()
                        .insert((p[1].parse().unwrap_or(0), p[2].parse().unwrap_or(0)));
                }
                "SEQ" if p.len() == 6 => {
                    self.producer_seq.lock().unwrap().insert(
                        (
                            p[1].parse().unwrap_or(0),
                            p[2].into(),
                            p[3].parse().unwrap_or(0),
                        ),
                        (p[4].parse().unwrap_or(0), p[5].parse().unwrap_or(0)),
                    );
                }
                _ => {}
            }
        }
    }
    pub fn finish_txn(&self, txn_id: &str, epoch: i16, commit: bool) {
        let snapshot = self.txns.lock().unwrap().get(txn_id).cloned();
        let Some(txn) = snapshot else {
            return;
        };
        let marker = if commit { "commit" } else { "abort" };
        for (topic, part) in &txn.partitions {
            let _ = self.produce(
                topic,
                *part,
                Vec::new(),
                Vec::new(),
                vec![
                    (
                        "__lumen_txn_pid".into(),
                        format!("{}:{}", txn.producer_id, epoch).into_bytes(),
                    ),
                    ("__lumen_txn_marker".into(), marker.as_bytes().to_vec()),
                ],
            );
        }
        if commit {
            self.committed_pids
                .lock()
                .unwrap()
                .insert((txn.producer_id, epoch));
            for (group, topic, part, off) in &txn.pending_offsets {
                self.commit_offset(group, topic, *part, *off);
            }
        } else {
            self.aborted_pids
                .lock()
                .unwrap()
                .insert((txn.producer_id, epoch));
        }
        if let Some(t) = self.txns.lock().unwrap().get_mut(txn_id) {
            t.state = if commit {
                "committed".into()
            } else {
                "aborted".into()
            };
            t.pending_offsets.clear();
        }
        self.save_txns();
    }
    fn load_acls(&self) {
        if let Ok(text) = fs::read_to_string(self.data_dir.join("acls.tsv")) {
            for line in text.lines() {
                let p: Vec<&str> = line.split('\t').collect();
                if p.len() == 7 {
                    self.acls.lock().unwrap().push(Acl {
                        resource_type: p[0].parse().unwrap_or(0),
                        resource_name: p[1].into(),
                        pattern_type: p[2].parse().unwrap_or(0),
                        principal: p[3].into(),
                        host: p[4].into(),
                        operation: p[5].parse().unwrap_or(0),
                        permission: p[6].parse().unwrap_or(0),
                    });
                }
            }
        }
    }
    pub fn save_sqs(&self) {
        fn enc(s: &str) -> String {
            crate::util::hex(s.as_bytes())
        }
        let mut out = String::new();
        for q in self.queues.lock().unwrap().values() {
            out += &format!(
                "Q\t{}\t{}\t{}\t{}\t{}\t{}\n",
                enc(&q.name),
                q.fifo as u8,
                q.visibility_secs,
                q.delay_secs,
                enc(&q.dlq),
                q.max_receive
            );
            for (k, v) in &q.dedup {
                out += &format!("D\t{}\t{}\t{}\n", enc(&q.name), enc(k), v);
            }
            for m in &q.messages {
                out += &format!(
                    "M\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                    enc(&q.name),
                    enc(&m.id),
                    enc(&m.body),
                    enc(&m.receipt),
                    m.visible_at,
                    m.receive_count,
                    enc(&m.group)
                );
                for a in &m.attrs {
                    out += &format!(
                        "A\t{}\t{}\t{}\t{}\t{}\n",
                        enc(&q.name),
                        enc(&m.id),
                        enc(&a.name),
                        enc(&a.data_type),
                        enc(&a.value)
                    );
                }
            }
        }
        let tmp = self.data_dir.join("sqs.tsv.tmp");
        if fs::write(&tmp, out).is_ok() {
            let _ = fs::rename(&tmp, self.data_dir.join("sqs.tsv"));
        }
    }
    fn load_sqs(&self) {
        fn dec(s: &str) -> String {
            let b: Vec<u8> = (0..s.len())
                .step_by(2)
                .filter_map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
                .collect();
            String::from_utf8_lossy(&b).into_owned()
        }
        if let Ok(text) = fs::read_to_string(self.data_dir.join("sqs.tsv")) {
            let mut queues = self.queues.lock().unwrap();
            for line in text.lines() {
                let p: Vec<&str> = line.split('\t').collect();
                match p.first().copied() {
                    Some("Q") if p.len() == 7 => {
                        let name = dec(p[1]);
                        queues.insert(
                            name.clone(),
                            SqsQueue {
                                name,
                                fifo: p[2] == "1",
                                visibility_secs: p[3].parse().unwrap_or(30),
                                delay_secs: p[4].parse().unwrap_or(0),
                                dlq: dec(p[5]),
                                max_receive: p[6].parse().unwrap_or(0),
                                messages: VecDeque::new(),
                                dedup: HashMap::new(),
                                attrs: HashMap::new(),
                            },
                        );
                    }
                    Some("D") if p.len() == 4 => {
                        if let Some(q) = queues.get_mut(&dec(p[1])) {
                            q.dedup.insert(dec(p[2]), p[3].parse().unwrap_or(0));
                        }
                    }
                    Some("M") if p.len() == 8 => {
                        if let Some(q) = queues.get_mut(&dec(p[1])) {
                            q.messages.push_back(SqsMessage {
                                id: dec(p[2]),
                                body: dec(p[3]),
                                receipt: dec(p[4]),
                                visible_at: p[5].parse().unwrap_or(0),
                                receive_count: p[6].parse().unwrap_or(0),
                                group: dec(p[7]),
                                attrs: vec![],
                            });
                        }
                    }
                    Some("A") if p.len() == 6 => {
                        let qn = dec(p[1]);
                        let id = dec(p[2]);
                        if let Some(q) = queues.get_mut(&qn) {
                            if let Some(m) = q.messages.iter_mut().rev().find(|m| m.id == id) {
                                m.attrs.push(SqsAttr {
                                    name: dec(p[3]),
                                    data_type: dec(p[4]),
                                    value: dec(p[5]),
                                });
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    pub fn save_raft(&self) {
        let r = self.raft.lock().unwrap();
        let state = format!(
            "{}\t{}\t{}\t{}\n",
            r.term, r.voted_for, r.commit_index, r.applied
        );
        let mut log = String::new();
        for e in &r.log {
            log += &format!(
                "{}\t{}\t{}\t{}\t{}\t{}\n",
                e.index,
                e.term,
                e.topic,
                e.partition,
                crate::util::hex(&e.key),
                crate::util::hex(&e.value)
            );
        }
        drop(r);
        let _ = fs::write(self.data_dir.join("raft.state"), state);
        let tmp = self.data_dir.join("raft.log.tmp");
        if fs::write(&tmp, log).is_ok() {
            let _ = fs::rename(&tmp, self.data_dir.join("raft.log"));
        }
    }
    fn load_raft(&self) {
        fn unhex(s: &str) -> Vec<u8> {
            (0..s.len())
                .step_by(2)
                .filter_map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
                .collect()
        }
        let mut r = self.raft.lock().unwrap();
        if let Ok(text) = fs::read_to_string(self.data_dir.join("raft.state")) {
            let p: Vec<&str> = text.trim().split('\t').collect();
            if p.len() == 4 {
                r.term = p[0].parse().unwrap_or(0);
                r.voted_for = p[1].parse().unwrap_or(-1);
                r.commit_index = p[2].parse().unwrap_or(0);
                r.applied = p[3].parse().unwrap_or(0);
            }
        }
        if let Ok(text) = fs::read_to_string(self.data_dir.join("raft.log")) {
            for line in text.lines() {
                let p: Vec<&str> = line.split('\t').collect();
                if p.len() == 6 {
                    r.log.push(RaftEntry {
                        index: p[0].parse().unwrap_or(0),
                        term: p[1].parse().unwrap_or(0),
                        topic: p[2].into(),
                        partition: p[3].parse().unwrap_or(0),
                        key: unhex(p[4]),
                        value: unhex(p[5]),
                    });
                }
            }
            r.log_len = r.log.last().map(|e| e.index).unwrap_or(0);
        }
    }
    pub fn add_span(&self, name: &str, trace_id: &str) {
        self.trace(name, trace_id, &[]);
    }
    pub fn trace(&self, name: &str, parent: &str, attrs: &[(&str, &str)]) {
        if self.live_cfg().otlp_endpoint.is_empty() {
            return;
        }
        let span = crate::otel::start(name, parent, attrs);
        let mut spans = self.spans.lock().unwrap();
        if spans.len() >= 10000 {
            spans.remove(0);
        }
        spans.push(span);
    }
}
