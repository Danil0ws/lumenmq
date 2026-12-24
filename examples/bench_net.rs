//! Network produce/fetch benchmark over the native protocol.
#![allow(clippy::field_reassign_with_default)]
use lumenmq::config::{Config, Listener};
use lumenmq::native::{read_frame, write_frame};
use std::net::TcpStream;

fn main() {
    let dir = std::env::temp_dir().join(format!("lumenmq-bench-net-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = Config::default();
    cfg.data_dir = dir.to_string_lossy().into_owned();
    cfg.listeners = vec![Listener {
        name: "native".into(),
        bind: "127.0.0.1:19082".into(),
        protocol: "lumen".into(),
        ..Default::default()
    }];
    let _broker = lumenmq::serve(cfg).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(150));
    let n = 5_000usize;
    let payload = {
        let mut p = b"k".to_vec();
        p.extend(vec![b'x'; 256]);
        p
    };
    let mut s = TcpStream::connect("127.0.0.1:19082").unwrap();
    s.set_nodelay(true).unwrap();
    write_frame(&mut s, "CREATE bench 1", &[]).unwrap();
    read_frame(&mut s).unwrap().unwrap();
    let t = std::time::Instant::now();
    for _ in 0..n {
        write_frame(&mut s, "PRODUCE bench 0 1", &payload).unwrap();
        read_frame(&mut s).unwrap().unwrap();
    }
    let produce_secs = t.elapsed().as_secs_f64();
    let t = std::time::Instant::now();
    let mut fetched = 0usize;
    let mut offset = 0i64;
    while fetched < n {
        write_frame(&mut s, &format!("FETCH bench 0 {offset} 100"), &[]).unwrap();
        let (header, _) = read_frame(&mut s).unwrap().unwrap();
        let count = header
            .split_whitespace()
            .nth(1)
            .and_then(|x| x.parse::<usize>().ok())
            .unwrap_or(0);
        if count == 0 {
            break;
        }
        fetched += count;
        offset += count as i64;
    }
    let fetch_secs = t.elapsed().as_secs_f64();
    println!(
        "net produce: {n} msgs (256B) in {produce_secs:.3}s = {:.0} msgs/s",
        n as f64 / produce_secs
    );
    println!(
        "net fetch:   {fetched} msgs in {fetch_secs:.3}s = {:.0} msgs/s",
        fetched as f64 / fetch_secs
    );
}
