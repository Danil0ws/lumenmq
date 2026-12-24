//! Native LumenMQ protocol: length-prefixed frames, text header + binary payload.
//! Request frame:  [u32 len][header line \n][payload]
//!   CREATE topic partitions
//!   PRODUCE topic partition key_b64?  -> header: PRODUCE topic partition keylen ; payload=key||value
//!   FETCH topic partition offset max
//!   COMMIT group topic partition offset
//!   OFFSET group topic partition
//!   TOPICS | PING
//! Response frame: [u32 len][OK ...\n][payload]  or [ERR message\n]
use crate::broker::Broker;
use std::io::{self, Read, Write};
use std::sync::Arc;

pub fn write_frame<W: Write>(w: &mut W, header: &str, payload: &[u8]) -> io::Result<()> {
    let total = header.len() + 1 + payload.len();
    w.write_all(&(total as u32).to_be_bytes())?;
    w.write_all(header.as_bytes())?;
    w.write_all(b"\n")?;
    w.write_all(payload)?;
    w.flush()
}
pub fn read_frame<R: Read>(r: &mut R) -> io::Result<Option<(String, Vec<u8>)>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > 64 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    let nl = buf.iter().position(|&b| b == b'\n').unwrap_or(buf.len());
    Ok(Some((
        String::from_utf8_lossy(&buf[..nl]).into_owned(),
        buf[nl + 1.min(buf.len() - nl)..].to_vec(),
    )))
}
fn raft_token_ok(broker: &Broker, token: &[u8], token_len: usize) -> bool {
    let expected = broker.cfg.raft_token.as_bytes();
    if expected.is_empty() {
        return token_len == 0 || token.is_empty();
    }
    token.len() == expected.len() && token == expected && token_len == expected.len()
}
pub fn handle_conn<S: Read + Write>(broker: &Arc<Broker>, stream: &mut S) -> io::Result<()> {
    handle_conn_fd(broker, stream, None)
}
pub fn handle_conn_fd<S: Read + Write>(
    broker: &Arc<Broker>,
    stream: &mut S,
    raw_fd: Option<i32>,
) -> io::Result<()> {
    while let Some((header, payload)) = read_frame(stream)? {
        let parts: Vec<&str> = header.split_whitespace().collect();
        match parts.first().copied().unwrap_or("") {
            "PING" => write_frame(stream, "OK pong", &[])?,
            "CREATE" => {
                let topic = parts.get(1).copied().unwrap_or("");
                let n: i32 = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(1);
                match broker.create_topic(topic, n) {
                    Ok(_) => write_frame(stream, "OK created", &[])?,
                    Err(e) => write_frame(stream, &format!("ERR {e}"), &[])?,
                }
            }
            "PRODUCE" => {
                let topic = parts.get(1).copied().unwrap_or("");
                let part: i32 = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(-1);
                let keylen: usize = parts
                    .get(3)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0)
                    .min(payload.len());
                match broker.produce(
                    topic,
                    part,
                    payload[..keylen].to_vec(),
                    payload[keylen..].to_vec(),
                    vec![],
                ) {
                    Ok((p, off)) => write_frame(stream, &format!("OK {p} {off}"), &[])?,
                    Err(e) => write_frame(stream, &format!("ERR {e}"), &[])?,
                }
            }
            "FETCH" => {
                let topic = parts.get(1).copied().unwrap_or("");
                let part: i32 = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(0);
                let from: i64 = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
                let max: usize = parts
                    .get(4)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(100)
                    .clamp(1, 10000);
                let recs = broker.fetch(topic, part, from, max, 16 * 1024 * 1024);
                let mut payload = Vec::new();
                for r in &recs {
                    payload.extend(r.offset.to_be_bytes());
                    payload.extend((r.key.len() as u32).to_be_bytes());
                    payload.extend(&r.key);
                    payload.extend((r.value.len() as u32).to_be_bytes());
                    payload.extend(&r.value);
                }
                write_frame(stream, &format!("OK {}", recs.len()), &payload)?;
            }
            "COMMIT" => {
                broker.commit_offset(
                    parts.get(1).copied().unwrap_or(""),
                    parts.get(2).copied().unwrap_or(""),
                    parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(0),
                    parts.get(4).and_then(|s| s.parse().ok()).unwrap_or(0),
                );
                write_frame(stream, "OK committed", &[])?;
            }
            "OFFSET" => {
                let off = broker
                    .committed_offset(
                        parts.get(1).copied().unwrap_or(""),
                        parts.get(2).copied().unwrap_or(""),
                        parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(0),
                    )
                    .unwrap_or(-1);
                write_frame(stream, &format!("OK {off}"), &[])?;
            }
            "FETCH_SENDFILE" => {
                let topic = parts.get(1).copied().unwrap_or("");
                let part: i32 = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(0);
                let from: i64 = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
                match (
                    raw_fd,
                    broker.raw_range(topic, part, from, 16 * 1024 * 1024),
                ) {
                    (Some(fd), Some((file, pos, len))) => {
                        write_frame(stream, &format!("OK sendfile {len}"), &[])?;
                        stream.flush()?;
                        let mut sent = 0usize;
                        let mut off = pos as i64;
                        while sent < len {
                            let n = crate::storage::sendfile_to(fd, &file, off, len - sent)?;
                            if n == 0 {
                                break;
                            }
                            sent += n;
                            off += n as i64;
                        }
                    }
                    _ => {
                        let recs = broker.fetch(topic, part, from, 10000, 16 * 1024 * 1024);
                        write_frame(stream, &format!("OK fallback {}", recs.len()), &[])?;
                    }
                }
            }
            "RAFT_VOTE" => {
                let term: u64 = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(0);
                let cand: i64 = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(-1);
                let last_index: u64 = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
                let last_term: u64 = parts.get(4).and_then(|s| s.parse().ok()).unwrap_or(0);
                let token_len: usize = parts.get(5).and_then(|s| s.parse().ok()).unwrap_or(0);
                if !raft_token_ok(broker, &payload, token_len) {
                    write_frame(stream, "ERR unauthorized", &[])?;
                    continue;
                }
                let resp = crate::raft::handle_vote(broker, term, cand, last_index, last_term);
                write_frame(stream, &resp, &[])?;
            }
            "RAFT_APPEND" => {
                let term: u64 = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(0);
                let leader: i64 = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(-1);
                let prev_index: u64 = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
                let prev_term: u64 = parts.get(4).and_then(|s| s.parse().ok()).unwrap_or(0);
                let entry_index: u64 = parts.get(5).and_then(|s| s.parse().ok()).unwrap_or(0);
                let entry_term: u64 = parts.get(6).and_then(|s| s.parse().ok()).unwrap_or(0);
                let leader_commit: u64 = parts.get(7).and_then(|s| s.parse().ok()).unwrap_or(0);
                let topic = parts.get(8).copied().unwrap_or("-");
                let part: i32 = parts.get(9).and_then(|s| s.parse().ok()).unwrap_or(0);
                let keylen: usize = parts.get(10).and_then(|s| s.parse().ok()).unwrap_or(0);
                let token_len: usize = parts.get(11).and_then(|s| s.parse().ok()).unwrap_or(0);
                if payload.len() < keylen + token_len
                    || !raft_token_ok(
                        broker,
                        &payload[payload.len().saturating_sub(token_len)..],
                        token_len,
                    )
                {
                    write_frame(stream, "ERR unauthorized", &[])?;
                    continue;
                }
                let body = &payload[..payload.len() - token_len];
                let keylen = keylen.min(body.len());
                let resp = crate::raft::handle_append(
                    broker,
                    crate::raft::AppendReq {
                        term,
                        leader,
                        prev_index,
                        prev_term,
                        entry_index,
                        entry_term,
                        leader_commit,
                        topic: topic.to_string(),
                        partition: part,
                        key: body[..keylen].to_vec(),
                        value: body[keylen..].to_vec(),
                    },
                );
                write_frame(stream, &resp, &[])?;
            }
            "TOPICS" => write_frame(
                stream,
                &format!("OK {}", broker.topic_names().join(",")),
                &[],
            )?,
            _ => write_frame(stream, "ERR unknown command", &[])?,
        }
    }
    Ok(())
}
