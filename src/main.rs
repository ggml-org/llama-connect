use llama_server_connect::{peer, protocol, signaling, run_host, Config};

const USAGE: &str = "\
llama-connect - expose a local llama-server remotely via WebRTC (P2P, no port forwarding)

Usage: llama-connect [OPTIONS]

Options:
  --port <PORT>      Port of the local llama-server (default: 8080)
  --host <HOST>      Host of the local llama-server (default: 127.0.0.1)
  --code <CODE>      Reuse an existing 40-char share code instead of generating one
  --tracker <URL>    WebTorrent tracker to announce on (repeatable; replaces defaults)
  -h, --help         Show this help
  --version          Show version

The printed share code goes into the webui: Settings -> Remote Access -> join.
";

struct Args {
    port: u16,
    host: String,
    code: Option<String>,
    trackers: Vec<String>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        port: 8080,
        host: "127.0.0.1".to_string(),
        code: None,
        trackers: vec![],
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut value = |name: &str| it.next().ok_or(format!("{name} requires a value"));
        match arg.as_str() {
            "--port" => {
                args.port = value("--port")?
                    .parse()
                    .map_err(|e| format!("invalid --port: {e}"))?;
            }
            "--host" => args.host = value("--host")?,
            "--code" => args.code = Some(value("--code")?),
            "--tracker" => args.trackers.push(value("--tracker")?),
            "-h" | "--help" => {
                print!("{USAGE}");
                std::process::exit(0);
            }
            "--version" => {
                println!("llama-connect {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}\n\n{USAGE}")),
        }
    }
    if args.trackers.is_empty() {
        args.trackers = signaling::DEFAULT_TRACKERS.iter().map(|s| s.to_string()).collect();
    }
    Ok(args)
}

async fn check_upstream(upstream: &str) {
    let url = format!("{upstream}/health");
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .build()
        .unwrap();
    match client.get(&url).send().await {
        Ok(res) if res.status().is_success() => {
            println!("  upstream   : {upstream} (llama-server is up)")
        }
        Ok(res) => println!("  upstream   : {upstream} (WARNING: /health returned {})", res.status()),
        Err(_) => println!(
            "  upstream   : {upstream} (WARNING: not reachable - start llama-server first)"
        ),
    }
}

fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .format(|buf, record| {
            use std::io::Write;
            writeln!(buf, "[{}] {}", record.level(), record.args())
        })
        .init();

    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    };

    let share_code = match &args.code {
        Some(code) => match protocol::ShareCode::parse(code) {
            Ok(sc) => sc,
            Err(e) => {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        },
        None => protocol::ShareCode::generate(),
    };

    let cfg = Config {
        upstream: format!("http://{}:{}", args.host, args.port),
        room_code: share_code.room_code.clone(),
        pass_code: share_code.pass_code.clone(),
        trackers: args.trackers.clone(),
        stun_servers: peer::DEFAULT_STUN.iter().map(|s| s.to_string()).collect(),
    };

    let rt = tokio::runtime::Runtime::new().expect("failed to create tokio runtime");
    rt.block_on(async {
        println!();
        println!("llama-connect {}", env!("CARGO_PKG_VERSION"));
        check_upstream(&cfg.upstream).await;
        println!("  trackers   : {}", cfg.trackers.join(", "));
        println!();
        println!("  Share code (enter in webui under Settings -> Remote Access):");
        println!();
        println!("      {}", share_code.display_blocks());
        println!();

        run_host(cfg).await;
    });
}
