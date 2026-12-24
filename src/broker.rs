use crate::config::Config;
use crate::obs::{log, Metrics};
use crate::storage::{PartitionLog, Record};
use crate::util::{fnv1a, now_ms};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

pub struct Topic {
    pub name: String,
    pub partitions: Vec<Mutex<PartitionLog>>,
}
#[derive(Clone)]
pub struct SqsMessage {
    pub id: String,
    pub body: String,
    pub receipt: String,
    pub visible_at: i64,
    pub receive_count: u32,
    pub group: String,
    pub attrs: Vec<(String, String)>,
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

pub struct Broker {
    pub cfg: Config,
    pub data_dir: PathBuf,
    pub topics: Mutex<HashMap<String, Arc<Topic>>>,
    pub offsets: Mutex<HashMap<(String, String, i32), i64>>,
    pub groups: Mutex<HashMap<String, ConsumerGroup>>,
    pub queues: Mutex<HashMap<String, SqsQueue>>,
    pub subs: Mutex<Vec<SnsSub>>,
    pub metrics: Metrics,
    seq: Mutex<u64>,
}
impl Broker {
    pub fn open(cfg: Config) -> std::io::Result<Arc<Self>> {
        let data_dir = PathBuf::from(&cfg.data_dir);
        fs::create_dir_all(data_dir.join("topics"))?;
        fs::create_dir_all(data_dir.join("offsets"))?;
        let b = Arc::new(Self {
            cfg,
            data_dir,
            topics: Mutex::new(HashMap::new()),
            offsets: Mutex::new(HashMap::new()),
            groups: Mutex::new(HashMap::new()),
            queues: Mutex::new(HashMap::new()),
            subs: Mutex::new(Vec::new()),
            metrics: Metrics::new(),
            seq: Mutex::new(0),
        });
        b.load_meta();
        b.load_offsets();
        b.load_sns();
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
    pub fn ensure_topic(&self, name: &str) -> Arc<Topic> {
        self.topic(name)
            .unwrap_or_else(|| self.create_topic(name, 1).expect("create topic"))
    }

    pub fn produce(
        &self,
        topic: &str,
        partition: i32,
        key: Vec<u8>,
        value: Vec<u8>,
        headers: Vec<(String, Vec<u8>)>,
    ) -> Result<(i32, i64), String> {
        let t = self.ensure_topic(topic);
        let p = if partition >= 0 {
            partition as usize % t.partitions.len()
        } else if !key.is_empty() {
            (fnv1a(&key) as usize) % t.partitions.len()
        } else {
            (now_ms() as usize) % t.partitions.len()
        };
        let bytes = (key.len() + value.len()) as u64;
        let started = now_ms();
        let mut log = t.partitions[p].lock().unwrap();
        if log.pending_bytes.load(Ordering::Relaxed) + bytes > self.cfg.max_pending_bytes {
            self.metrics.produce_errors.fetch_add(1, Ordering::Relaxed);
            return Err("backpressure: max_pending_bytes".into());
        }
        log.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
        let r = log.append(key, value, headers);
        log.pending_bytes.fetch_sub(bytes, Ordering::Relaxed);
        match r {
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
                Ok((p as i32, off))
            }
            Err(e) => {
                self.metrics.produce_errors.fetch_add(1, Ordering::Relaxed);
                Err(e.to_string())
            }
        }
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
        recs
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
    pub fn gc_all(&self) {
        for t in self.topics.lock().unwrap().values() {
            for p in &t.partitions {
                p.lock()
                    .unwrap()
                    .gc(self.cfg.retention_bytes, self.cfg.retention_ms);
            }
        }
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
}
