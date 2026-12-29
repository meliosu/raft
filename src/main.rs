use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use log::{error, info};
use raft::{api, config::Config, node::Node, transport};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(version, about = "Raft replicated log node")]
struct Args {
    #[arg(long, env = "RAFT_CONFIG_PATH", default_value = "config.yaml")]
    config: PathBuf,
    #[arg(long, env = "RAFT_NODE_ID")]
    node_id: Option<u64>,
    #[arg(long, env = "RAFT_DATA_DIR")]
    data_dir: Option<PathBuf>,
    /// Keep Raft state only in memory; unsafe to restart an existing member.
    #[arg(long)]
    in_memory: bool,
    /// Batch client entries until the next heartbeat; clients still wait for commit.
    #[arg(long)]
    asynchronous_commit: bool,
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .format_timestamp_millis()
        .init();
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            error!("node stopped: {error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let args = Args::parse();
    let mut config = Config::load(&args.config)?;
    if let Some(id) = args.node_id {
        config.node_id = Some(id);
    }
    if let Some(dir) = args.data_dir {
        config.data_dir = dir;
    }
    config.asynchronous_commit = args.asynchronous_commit;
    config.validate()?;
    let listener = TcpListener::bind(config.http_bind)
        .await
        .context("binding HTTP listener")?;
    // Advertise the actual HTTP port even when the OS selected it.
    config.http_bind = listener.local_addr()?;
    let (node, sender, status) = if args.in_memory {
        Node::new_in_memory(config.clone()).await?
    } else {
        Node::new(config.clone()).await?
    };
    let shutdown = CancellationToken::new();
    let mut tasks = JoinSet::new();
    let token = shutdown.clone();
    tasks.spawn(async move { node.run(token).await });
    let app = api::router(status, sender.clone())
        .merge(transport::router(sender, config.rpc_timeout()));
    tasks.spawn(transport::serve(listener, app, shutdown.clone()));
    info!(
        "node={} listening http={} members={} data={}",
        config.id(),
        config.http_bind,
        config.nodes.len(),
        if args.in_memory {
            "<in-memory>".to_owned()
        } else {
            config.data_dir.display().to_string()
        }
    );
    let first = tokio::select! {
        signal = shutdown_signal() => signal,
        result = tasks.join_next() => result.context("no server tasks")?.context("server task panicked")?,
    };
    shutdown.cancel();
    // Bound draining so a client holding a connection cannot stall SIGTERM forever.
    let drain = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while let Some(result) = tasks.join_next().await {
            result.context("server task panicked")??;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await;
    tasks.abort_all();
    first?;
    if let Ok(result) = drain {
        result?;
    }
    Ok(())
}

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = term.recv() => {},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    info!("shutdown requested");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_persistence_is_the_default() {
        assert!(!Args::try_parse_from(["raft"]).unwrap().in_memory);
    }

    #[test]
    fn synchronous_commit_is_the_default() {
        assert!(!Args::try_parse_from(["raft"]).unwrap().asynchronous_commit);
        assert!(
            Args::try_parse_from(["raft", "--asynchronous-commit"])
                .unwrap()
                .asynchronous_commit
        );
    }

    #[test]
    fn in_memory_flag_preserves_config_and_other_overrides() {
        let args = Args::try_parse_from([
            "raft",
            "--in-memory",
            "--config",
            "custom.yaml",
            "--node-id",
            "2",
            "--data-dir",
            "ignored",
        ])
        .unwrap();
        assert!(args.in_memory);
        assert_eq!(args.config, PathBuf::from("custom.yaml"));
        assert_eq!(args.node_id, Some(2));
        assert_eq!(args.data_dir, Some(PathBuf::from("ignored")));
    }
}
