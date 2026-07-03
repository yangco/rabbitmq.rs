//! rabbit-ctl: CLI for administering a rabbitmq.rs cluster.
//!
//! 对位: deps/rabbit/src/rabbit_ctl.erl. Thin wrapper over the management
//! HTTP API. Currently supports `join-cluster`.

use std::process::ExitCode;

const USAGE: &str = "\
rabbit-ctl — administer a rabbitmq.rs cluster

USAGE:
    rabbit-ctl join-cluster --target <host:port> --node-id <u64> --self-addr <host:port>
    rabbit-ctl cluster-status --target <host:port>
    rabbit-ctl list-queues --target <host:port>
    rabbit-ctl list-exchanges --target <host:port>
    rabbit-ctl encode <value>

  join-cluster      Ask a running broker to add this node to its Raft metadata group.
  cluster-status    Show the cluster's Raft state, leader, and voters.
  list-queues       List all queues with live message counts.
  list-exchanges    List all exchanges.
  encode            Encrypt a value with the master key (RABBITMQ_RS_MASTER_KEY_FILE)
                    and print `encrypted,<base64>` for pasting into rabbitmq.conf.
                    对位: `rabbitmqctl encode`.

OPTIONS:
  --target <host:port>   Management API address (default 15672).
  --node-id <u64>        This node's id (join-cluster only).
  --self-addr <host:port> This node's cluster bind address (join-cluster only).
";

struct JoinArgs {
    target: String,
    node_id: u64,
    self_addr: String,
}

fn parse_join(args: &[String]) -> Result<JoinArgs, String> {
    let mut target = None;
    let mut node_id = None;
    let mut self_addr = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--target" => {
                i += 1;
                target = Some(args.get(i).ok_or("--target needs a value")?.clone());
            }
            "--node-id" => {
                i += 1;
                let v = args.get(i).ok_or("--node-id needs a value")?;
                node_id = Some(v.parse().map_err(|_| format!("invalid --node-id: {v}"))?);
            }
            "--self-addr" => {
                i += 1;
                self_addr = Some(args.get(i).ok_or("--self-addr needs a value")?.clone());
            }
            "--help" | "-h" => return Err(USAGE.to_string()),
            other => return Err(format!("unknown argument: {other}\n\n{USAGE}")),
        }
        i += 1;
    }
    Ok(JoinArgs {
        target: target.ok_or_else(|| format!("--target is required\n\n{USAGE}"))?,
        node_id: node_id.ok_or_else(|| format!("--node-id is required\n\n{USAGE}"))?,
        self_addr: self_addr.ok_or_else(|| format!("--self-addr is required\n\n{USAGE}"))?,
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        eprint!("{USAGE}");
        return ExitCode::from(2);
    }
    let result = match args[0].as_str() {
        "join-cluster" => match parse_join(&args[1..]) {
            Ok(j) => rabbit_ctl::join_cluster(&j.target, j.node_id, &j.self_addr).await,
            Err(e) => Err(e),
        },
        "cluster-status" | "list-queues" | "list-exchanges" => {
            let target = args.iter().skip(1).find_map(|a| {
                if a == "--target" { None } else if a.starts_with("--target=") {
                    Some(a.trim_start_matches("--target=").to_string())
                } else { None }
            }).unwrap_or_else(|| {
                // Scan for --target <value> pair.
                let mut t = "127.0.0.1:15672".to_string();
                let mut i = 1;
                while i < args.len() {
                    if args[i] == "--target" && i + 1 < args.len() {
                        t = args[i + 1].clone();
                        break;
                    }
                    i += 1;
                }
                t
            });
            let path = match args[0].as_str() {
                "cluster-status" => "/api/cluster/status",
                "list-queues" => "/api/queues",
                "list-exchanges" => "/api/exchanges",
                _ => unreachable!(),
            };
            match rabbit_ctl::http_get_json(&target, path).await {
                Ok(body) => { println!("{body}"); Ok(()) }
                Err(e) => Err(e),
            }
        },
        "--help" | "-h" | "help" => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        "encode" => {
            let value = args.get(1).cloned().unwrap_or_default();
            if value.is_empty() {
                Err(format!("encode needs a value\n\n{USAGE}"))
            } else {
                match rabbit_ctl::encode_value(&value) {
                    Ok(s) => { println!("{s}"); Ok(()) }
                    Err(e) => Err(e),
                }
            }
        }
        other => Err(format!("unknown command: {other}\n\n{USAGE}")),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
