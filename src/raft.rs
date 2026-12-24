//! Raft subset: leader election (terms/votes) + heartbeat + produce replication
//! over the native protocol. NOT full Raft: no log-matching/conflict truncation,
//! no membership changes, no snapshots. Single-writer leader assumption.
use crate::broker::Broker;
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
fn rpc(peer: &str, header: &str, payload: &[u8]) -> Option<String> {
    let mut s = TcpStream::connect(peer).ok()?;
    s.set_read_timeout(Some(Duration::from_millis(500))).ok()?;
    write_frame(&mut s, header, payload).ok()?;
    let (h, _) = read_frame(&mut s).ok()??;
    Some(h)
}
pub fn replicate_broker(broker: &Broker, topic: &str, partition: i32, key: &[u8], value: &[u8]) {
    let (term, leader) = {
        let r = broker.raft.lock().unwrap();
        (r.term, r.leader)
    };
    if leader != broker.cfg.raft_id as i64 {
        return;
    }
    let mut payload = key.to_vec();
    payload.extend(value);
    for peer in peers(broker) {
        let _ = rpc(
            &peer,
            &format!(
                "RAFT_APPEND {term} {leader} {topic} {partition} {}",
                key.len()
            ),
            &payload,
        );
    }
    broker.raft.lock().unwrap().commit_index += 1;
}
pub fn run(broker: Arc<Broker>) {
    let id = broker.cfg.raft_id as i64;
    let peers = peers(&broker);
    let majority = (peers.len() + 1).div_ceil(2);
    loop {
        std::thread::sleep(Duration::from_millis(200));
        let (leader, last_hb) = {
            let r = broker.raft.lock().unwrap();
            (r.leader, r.last_heartbeat_ms)
        };
        if leader == id {
            let term = broker.raft.lock().unwrap().term;
            for peer in &peers {
                let _ = rpc(peer, &format!("RAFT_APPEND {term} {id} - 0 0"), &[]);
            }
            broker.raft.lock().unwrap().last_heartbeat_ms = now_ms();
            continue;
        }
        // Election timeout staggered by id to avoid split votes.
        if now_ms() - last_hb > 800 + id * 300 {
            let term = {
                let mut r = broker.raft.lock().unwrap();
                r.term += 1;
                r.voted_for = id;
                r.term
            };
            let mut votes = 1usize;
            for peer in &peers {
                if let Some(h) = rpc(peer, &format!("RAFT_VOTE {term} {id}"), &[]) {
                    if h.starts_with("OK 1") {
                        votes += 1;
                    }
                }
            }
            if votes >= majority {
                let mut r = broker.raft.lock().unwrap();
                r.leader = id;
                r.last_heartbeat_ms = now_ms();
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
