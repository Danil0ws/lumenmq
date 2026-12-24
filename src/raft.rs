//! Raft mínimo seguro: eleição com restrição de log, log matching
//! (prevIndex/prevTerm), commit por maioria e recusa de escrita em seguidor.
//! Sem membership dinâmica e sem snapshot. O log Raft é a fonte da replicação;
//! o storage da partição só recebe entradas já commitadas.
use crate::broker::{Broker, RaftEntry};
use crate::native::{read_frame, write_frame};
use crate::util::now_ms;
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

pub fn peers(broker: &Broker) -> Vec<String> {
    broker
        .cfg
        .raft_peers
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}
fn majority(broker: &Broker) -> usize {
    let cluster = peers(broker).len() + 1;
    cluster / 2 + 1
}
fn rpc(peer: &str, header: &str, payload: &[u8]) -> Option<String> {
    let mut s = TcpStream::connect(peer).ok()?;
    s.set_read_timeout(Some(Duration::from_millis(500))).ok()?;
    write_frame(&mut s, header, payload).ok()?;
    let (h, _) = read_frame(&mut s).ok()??;
    Some(h)
}
fn last_index_term(broker: &Broker) -> (u64, u64) {
    let r = broker.raft.lock().unwrap();
    match r.log.last() {
        Some(e) => (e.index, e.term),
        None => (0, 0),
    }
}
fn term_at(broker: &Broker, index: u64) -> Option<u64> {
    if index == 0 {
        return Some(0);
    }
    broker
        .raft
        .lock()
        .unwrap()
        .log
        .iter()
        .find(|e| e.index == index)
        .map(|e| e.term)
}
pub fn is_leader(broker: &Broker) -> bool {
    if broker.cfg.raft_peers.is_empty() {
        return true;
    }
    broker.raft.lock().unwrap().leader == broker.cfg.raft_id as i64
}
fn apply_committed(broker: &Broker) {
    loop {
        let entry = {
            let r = broker.raft.lock().unwrap();
            if r.applied >= r.commit_index {
                return;
            }
            r.log.iter().find(|e| e.index == r.applied + 1).cloned()
        };
        let Some(e) = entry else {
            return;
        };
        if !e.topic.is_empty() {
            let _ = broker.produce(
                &e.topic,
                e.partition,
                e.key.clone(),
                e.value.clone(),
                vec![("raft".into(), e.index.to_string().into_bytes())],
            );
        }
        {
            let mut r = broker.raft.lock().unwrap();
            if r.applied + 1 == e.index {
                r.applied = e.index;
            }
        }
        broker.save_raft();
    }
}
pub fn client_produce(
    broker: &Broker,
    topic: &str,
    partition: i32,
    key: Vec<u8>,
    value: Vec<u8>,
) -> Result<(i32, i64), String> {
    if !is_leader(broker) {
        return Err("not leader".into());
    }
    let (index, term) = {
        let mut r = broker.raft.lock().unwrap();
        let index = r.log.last().map(|e| e.index).unwrap_or(0) + 1;
        let term = r.term;
        r.log.push(RaftEntry {
            index,
            term,
            topic: topic.to_string(),
            partition,
            key: key.clone(),
            value: value.clone(),
        });
        r.log_len = index;
        (index, term)
    };
    broker.save_raft();
    let token = broker.cfg.raft_token.as_bytes().to_vec();
    let mut acks = 1usize;
    for peer in peers(broker) {
        if replicate_one(broker, &peer, &token) {
            acks += 1;
        }
    }
    if acks < majority(broker) {
        return Err("raft: quorum unavailable".into());
    }
    {
        let mut r = broker.raft.lock().unwrap();
        if r.leader == broker.cfg.raft_id as i64 && term == r.term {
            r.commit_index = r.commit_index.max(index);
        }
    }
    broker.save_raft();
    apply_committed(broker);
    let hw = broker.high_watermark(topic, partition);
    Ok((partition, hw.saturating_sub(1)))
}
fn replicate_one(broker: &Broker, peer: &str, token: &[u8]) -> bool {
    for _ in 0..8 {
        let (term, leader, commit, next) = {
            let r = broker.raft.lock().unwrap();
            let next = *r.next_index.get(peer).unwrap_or(&(r.log_len.max(1)));
            (r.term, r.leader, r.commit_index, next.max(1))
        };
        let prev_index = next.saturating_sub(1);
        let prev_term = term_at(broker, prev_index).unwrap_or(0);
        let entry = broker
            .raft
            .lock()
            .unwrap()
            .log
            .iter()
            .find(|e| e.index == next)
            .cloned();
        let (entry_index, entry_term, topic, partition, mut payload) = match entry {
            Some(e) => {
                let mut p = e.key.clone();
                p.extend(&e.value);
                (e.index, e.term, e.topic.clone(), e.partition, p)
            }
            None => (0, 0, "-".into(), 0, Vec::new()),
        };
        let keylen = broker
            .raft
            .lock()
            .unwrap()
            .log
            .iter()
            .find(|e| e.index == entry_index)
            .map(|e| e.key.len())
            .unwrap_or(0);
        payload.extend(token);
        let header = format!(
            "RAFT_APPEND {term} {leader} {prev_index} {prev_term} {entry_index} {entry_term} {commit} {topic} {partition} {keylen} {}",
            token.len()
        );
        match rpc(peer, &header, &payload) {
            Some(h) if h.starts_with("OK") => {
                let mut r = broker.raft.lock().unwrap();
                if entry_index > 0 {
                    r.next_index.insert(peer.to_string(), entry_index + 1);
                }
                return true;
            }
            Some(h) if h.starts_with("ERR match") => {
                let hint = h
                    .split_whitespace()
                    .nth(2)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(1u64)
                    .max(1);
                broker
                    .raft
                    .lock()
                    .unwrap()
                    .next_index
                    .insert(peer.to_string(), hint);
            }
            _ => return false,
        }
    }
    false
}
pub fn replicate_broker(broker: &Broker, topic: &str, partition: i32, key: &[u8], value: &[u8]) {
    let _ = client_produce(broker, topic, partition, key.to_vec(), value.to_vec());
}
pub struct AppendReq {
    pub term: u64,
    pub leader: i64,
    pub prev_index: u64,
    pub prev_term: u64,
    pub entry_index: u64,
    pub entry_term: u64,
    pub leader_commit: u64,
    pub topic: String,
    pub partition: i32,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}
pub fn handle_append(broker: &Broker, req: AppendReq) -> String {
    {
        let mut r = broker.raft.lock().unwrap();
        if req.term < r.term {
            return format!("ERR term {}", r.term);
        }
        if req.term > r.term {
            r.term = req.term;
            r.voted_for = -1;
        }
        r.leader = req.leader;
        r.last_heartbeat_ms = now_ms();
        if req.prev_index > 0 {
            match r.log.iter().find(|e| e.index == req.prev_index) {
                Some(e) if e.term == req.prev_term => {}
                _ => {
                    let last = r.log.last().map(|e| e.index).unwrap_or(0);
                    return format!("ERR match {}", last + 1);
                }
            }
        }
        if req.entry_index > 0 && req.topic != "-" {
            if let Some(pos) = r.log.iter().position(|e| e.index == req.entry_index) {
                if r.log[pos].term != req.entry_term {
                    r.log.truncate(pos);
                }
            }
            if !r.log.iter().any(|e| e.index == req.entry_index) {
                if r.log.last().map(|e| e.index).unwrap_or(0) + 1 != req.entry_index
                    && req.entry_index != 1
                {
                    let last = r.log.last().map(|e| e.index).unwrap_or(0);
                    return format!("ERR match {}", last + 1);
                }
                r.log.push(RaftEntry {
                    index: req.entry_index,
                    term: req.entry_term,
                    topic: req.topic.clone(),
                    partition: req.partition,
                    key: req.key.clone(),
                    value: req.value.clone(),
                });
                r.log_len = req.entry_index;
            }
        }
        let last = r.log.last().map(|e| e.index).unwrap_or(0);
        if req.leader_commit > r.commit_index {
            r.commit_index = req.leader_commit.min(last);
        }
    }
    broker.save_raft();
    apply_committed(broker);
    "OK append".into()
}
pub fn handle_vote(
    broker: &Broker,
    term: u64,
    cand: i64,
    last_index: u64,
    last_term: u64,
) -> String {
    let (my_index, my_term) = last_index_term(broker);
    let up_to_date = last_term > my_term || (last_term == my_term && last_index >= my_index);
    let mut raft = broker.raft.lock().unwrap();
    if term > raft.term {
        raft.term = term;
        raft.voted_for = -1;
        raft.leader = -1;
    }
    let grant = up_to_date && term >= raft.term && (raft.voted_for == -1 || raft.voted_for == cand);
    if grant {
        raft.term = term;
        raft.voted_for = cand;
        raft.last_heartbeat_ms = now_ms();
    }
    let out = format!("OK {} {}", grant as u8, raft.term);
    drop(raft);
    broker.save_raft();
    out
}
fn election_timeout_ms(id: i64, term: u64) -> i64 {
    // Stagger by node id and add a term-dependent jitter so a split vote
    // does not retry in lockstep. last_heartbeat_ms starts at 0, so the
    // caller must seed it before the first timeout check.
    let jitter =
        ((id.unsigned_abs().wrapping_mul(1103515245) ^ term.wrapping_mul(12345)) % 200) as i64;
    800 + id * 250 + jitter
}
pub fn run(broker: Arc<Broker>) {
    let id = broker.cfg.raft_id as i64;
    let peers = peers(&broker);
    let need = majority(&broker);
    let token = broker.cfg.raft_token.as_bytes().to_vec();
    {
        let mut r = broker.raft.lock().unwrap();
        if r.last_heartbeat_ms == 0 {
            r.last_heartbeat_ms = now_ms();
        }
    }
    loop {
        std::thread::sleep(Duration::from_millis(150));
        apply_committed(&broker);
        let (leader, last_hb, term_now) = {
            let r = broker.raft.lock().unwrap();
            (r.leader, r.last_heartbeat_ms, r.term)
        };
        if leader == id {
            let term = broker.raft.lock().unwrap().term;
            let (last_index, last_term) = last_index_term(&broker);
            let commit = broker.raft.lock().unwrap().commit_index;
            for peer in &peers {
                let _ = replicate_one(&broker, peer, &token);
                let header = format!(
                    "RAFT_APPEND {term} {id} {last_index} {last_term} 0 0 {commit} - 0 0 {}",
                    token.len()
                );
                let _ = rpc(peer, &header, &token);
            }
            broker.raft.lock().unwrap().last_heartbeat_ms = now_ms();
            continue;
        }
        if now_ms() - last_hb > election_timeout_ms(id, term_now) {
            let (last_index, last_term) = last_index_term(&broker);
            let term = {
                let mut r = broker.raft.lock().unwrap();
                r.term += 1;
                r.voted_for = id;
                r.leader = -1;
                r.last_heartbeat_ms = now_ms();
                r.term
            };
            broker.save_raft();
            let mut votes = 1usize;
            for peer in &peers {
                let header = format!(
                    "RAFT_VOTE {term} {id} {last_index} {last_term} {}",
                    token.len()
                );
                if let Some(h) = rpc(peer, &header, &token) {
                    if h.starts_with("OK 1") {
                        votes += 1;
                    }
                }
            }
            if votes >= need {
                let mut r = broker.raft.lock().unwrap();
                if r.term == term {
                    r.leader = id;
                    r.last_heartbeat_ms = now_ms();
                    let next = r.log_len + 1;
                    for peer in &peers {
                        r.next_index.insert(peer.clone(), next.max(1));
                    }
                    drop(r);
                    broker.save_raft();
                    crate::obs::log(
                        "info",
                        "raft",
                        &format!("elected leader term={term} votes={votes}"),
                        "",
                    );
                }
            }
        }
    }
}
