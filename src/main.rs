use llama_server_connect::{peer, protocol, signaling, run_host, Config};

const USAGE: &str = "\
llama-connect - expose a local llama-server remotely via WebRTC (P2P, no port forwarding)

Usage: llama-connect [OPTIONS]

Options:
  --port <PORT>      Port of the local llama-server (default: 8080)
  --host <HOST>      Host of the local llama-server (default: 127.0.0.1)
  --code <CODE>      Reuse an existing 40-char share code instead of generating one
  --tracker <URL>    WebTorrent tracker to announce on (repeatable; replaces defaults)
  --exit-on-stdin-eof
                     Exit as soon as stdin reaches EOF. Meant for a parent process
                     (ex: llama-server --connect) that spawns us with a stdin pipe:
                     the OS closes that pipe even when the parent is SIGKILLed, so
                     this is what keeps us from outliving a hard crash.
  -h, --help         Show this help
  --version          Show version

The printed share code goes into the webui: Settings -> Remote Access -> join.
";

struct Args {
    port: u16,
    host: String,
    code: Option<String>,
    trackers: Vec<String>,
    exit_on_stdin_eof: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        port: 8080,
        host: "127.0.0.1".to_string(),
        code: None,
        trackers: vec![],
        exit_on_stdin_eof: false,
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
            "--exit-on-stdin-eof" => args.exit_on_stdin_eof = true,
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

/// Exit when the parent process goes away.
///
/// The parent spawns us with a pipe on our stdin and holds the only write end. Whatever kills
/// the parent - clean exit, SIGKILL, segfault, power of the machine being pulled out from under
/// it - the kernel closes that end, and the read below returns 0. This is the only teardown
/// signal that survives a parent that never gets to run cleanup code, and unlike PR_SET_PDEATHSIG
/// (Linux-only) or job objects (Windows-only) it works the same way on all three platforms.
fn exit_on_stdin_eof() {
    std::thread::spawn(|| {
        use std::io::BufRead;
        let stdin = std::io::stdin();
        let mut lock = stdin.lock();
        loop {
            let mut line = String::new();
            match lock.read_line(&mut line) {
                Ok(0) => break,                  // EOF: parent is gone
                Ok(_) => {}                      // parent is alive; nothing is sent on this pipe yet
                Err(e) => {
                    log::warn!("stdin read failed, assuming the parent is gone: {e}");
                    break;
                }
            }
        }
        log::info!("stdin closed, parent process is gone - exiting");
        std::process::exit(1);
    });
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

    if args.exit_on_stdin_eof {
        exit_on_stdin_eof();
    }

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
