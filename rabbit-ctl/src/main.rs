//! rabbit-ctl: CLI for administering a rabbitmq.rs cluster.
//!
//! 对位: deps/rabbit/src/rabbit_ctl.erl. Thin wrapper over the management
//! HTTP API. Currently supports `join-cluster`.

use std::process::ExitCode;

const USAGE: &str = "\
rabbit-ctl — administer a rabbitmq.rs cluster

USAGE:
    rabbit-ctl join-cluster --target <host:port> --node-id <u64> --self-addr <host:port>

  join-cluster   Ask a running broker (--target, its management port, default 15672)
                 to add this node (--node-id, advertised at cluster address
                 --self-addr) to its Raft metadata group as a voter.

ENVIRONMENT:
    Equivalently, a broker started with RABBITMQ_RS_NODE_ID and
    RABBITMQ_RS_JOIN_TARGET=<target> boots as a joining node automatically.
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
        "--help" | "-h" | "help" => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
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
