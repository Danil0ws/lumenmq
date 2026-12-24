fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut config_path = "config.toml".to_string();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--config" | "-c" => {
                i += 1;
                if let Some(p) = args.get(i) {
                    config_path = p.clone();
                }
            }
            "--help" | "-h" => {
                println!("lumenmq {}\nUsage: lumenmq [--config config.toml]\nListeners (native/kafka/aws-http/admin) are configured in config.toml [[listeners]].", env!("CARGO_PKG_VERSION"));
                return;
            }
            "--version" | "-V" => {
                println!("lumenmq {}", env!("CARGO_PKG_VERSION"));
                return;
            }
            other => eprintln!("unknown argument: {other}"),
        }
        i += 1;
    }
    let cfg = match lumenmq::config::load(&config_path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("fatal: {e}");
            std::process::exit(1);
        }
    };
    match lumenmq::serve(cfg) {
        Ok(broker) => {
            eprintln!(
                "{{\"level\":\"info\",\"component\":\"broker\",\"msg\":\"lumenmq running\"}}"
            );
            lumenmq::wait_for_shutdown(&broker);
            eprintln!(
                "{{\"level\":\"info\",\"component\":\"broker\",\"msg\":\"lumenmq stopped\"}}"
            );
        }
        Err(e) => {
            eprintln!("fatal: {e}");
            std::process::exit(1);
        }
    }
}
