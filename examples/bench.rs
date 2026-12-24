#![allow(clippy::field_reassign_with_default)]
use lumenmq::broker::Broker;
use lumenmq::config::Config;
fn main() {
    let dir = std::env::temp_dir().join(format!("lumenmq-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = Config::default();
    cfg.data_dir = dir.to_string_lossy().into_owned();
    cfg.listeners.clear();
    let broker = Broker::open(cfg).unwrap();
    broker.create_topic("bench", 1).unwrap();
    let n = 50_000;
    let payload = vec![b'x'; 256];
    let t = std::time::Instant::now();
    for i in 0..n {
        broker
            .produce(
                "bench",
                0,
                format!("k{i}").into_bytes(),
                payload.clone(),
                vec![],
            )
            .unwrap();
    }
    let produce_secs = t.elapsed().as_secs_f64();
    broker.flush_all();
    let t = std::time::Instant::now();
    let mut fetched = 0usize;
    let mut offset = 0i64;
    while fetched < n {
        let recs = broker.fetch("bench", 0, offset, 100, 1 << 20);
        if recs.is_empty() {
            break;
        }
        offset = recs.last().unwrap().offset + 1;
        fetched += recs.len();
    }
    let fetch_secs = t.elapsed().as_secs_f64();
    println!(
        "produce: {n} msgs (256B) in {produce_secs:.3}s = {:.0} msgs/s",
        n as f64 / produce_secs
    );
    println!(
        "fetch:   {fetched} msgs in {fetch_secs:.3}s = {:.0} msgs/s",
        fetched as f64 / fetch_secs
    );
    println!("disk: {} bytes", broker.disk_used());
}
