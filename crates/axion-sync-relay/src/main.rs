use axion_sync_relay::{serve_relay, RelayConfig};

fn main() {
    let mut listen_addr = "127.0.0.1:8788".to_string();
    let mut upstream_addr = "127.0.0.1:8787".to_string();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                i += 1;
                listen_addr = args.get(i).cloned().unwrap_or_else(|| {
                    eprintln!("missing --addr value");
                    std::process::exit(2);
                });
            }
            "--upstream" => {
                i += 1;
                upstream_addr = args.get(i).cloned().unwrap_or_else(|| {
                    eprintln!("missing --upstream value");
                    std::process::exit(2);
                });
            }
            "--help" | "-h" => {
                println!("axion-sync-relay [--addr <host:port>] [--upstream <host:port>]");
                return;
            }
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }
    if let Err(err) = serve_relay(&RelayConfig::new(listen_addr, upstream_addr)) {
        eprintln!("relay error: {err}");
        std::process::exit(1);
    }
}
